"""Routage et enrichissement des événements Jetstream (fonctions pures, testables).

Format Jetstream v1 vérifié par échantillonnage (30/11/2026) :
    {"did", "time_us", "cursor", "kind": "commit"|"identity"|"account",
     "commit": {"rev", "operation": "create"|"update"|"delete",
                "collection", "rkey", "record"?, "cid"?}}
Une suppression ne porte ni ``record`` ni ``cid``.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass

COLLECTION_TOPICS: dict[str, str] = {
    "app.bsky.feed.post": "bsky.posts",
    "app.bsky.feed.like": "bsky.likes",
    "app.bsky.feed.repost": "bsky.reposts",
    "app.bsky.graph.follow": "bsky.follows",
}
DELETES_TOPIC = "bsky.deletes"
DLQ_TOPIC = "bsky.dlq"
ALL_TOPICS = sorted({*COLLECTION_TOPICS.values(), DELETES_TOPIC, DLQ_TOPIC})

# Résultats possibles du routage
ROUTED, SKIPPED, INVALID = "routed", "skipped", "invalid"


@dataclass(frozen=True)
class Decision:
    status: str                 # ROUTED | SKIPPED | INVALID
    topic: str | None = None    # topic cible (ROUTED) ou DLQ (INVALID)
    reason: str | None = None   # motif (SKIPPED / INVALID)
    event: dict | None = None   # événement décodé (si JSON valide)
    is_reply: bool = False


def is_reply(event: dict) -> bool:
    """Un post est une réponse s'il porte record.reply.parent.uri."""
    rec = (event.get("commit") or {}).get("record") or {}
    reply = rec.get("reply")
    return isinstance(reply, dict) and isinstance((reply.get("parent") or {}).get("uri"), str)


def did_bucket(did: str) -> int:
    """Seau 0-9999 stable, tiré du SHA-256 du DID : même échantillon sur tous les PC,
    sans dépendre de la clé de pseudonymisation."""
    return int.from_bytes(hashlib.sha256(did.encode("utf-8")).digest()[:8], "big") % 10_000


def in_sample(did: str, pct: float) -> bool:
    return pct >= 100 or did_bucket(did) < round(pct * 100)


def _uri_did(uri) -> str | None:
    """at://did:plc:xxx/app.bsky.feed.post/rkey -> did:plc:xxx"""
    if isinstance(uri, str) and uri.startswith("at://did:"):
        return uri[5:].split("/", 1)[0]
    return None


def sampling_dids(topic: str, evt: dict) -> list[str] | None:
    """DID qui décident de l'échantillonnage (l'événement est gardé si l'un d'eux est dans
    l'échantillon), choisis pour que TOUS les posts gardés aient leurs likes et reposts
    complets :
    - post : son auteur (une réponse ou une citation suit donc SON auteur : les réponses
      et citations reçues par un post retenu ne sont qu'un échantillon) ;
    - like / repost : auteur du post visé ; follow : compte suivi.
    None = toujours gardé : suppressions (peu volumineuses ; leur cible est souvent
    inconnue) et sujet illisible (laissé à la quarantaine Silver)."""
    if topic == DELETES_TOPIC:
        return None
    record = evt["commit"]["record"]
    if topic == "bsky.posts":
        return [evt["did"]]
    subject = record.get("subject")
    if topic in ("bsky.likes", "bsky.reposts"):
        did = _uri_did(subject.get("uri")) if isinstance(subject, dict) else None
        return [did] if did else None
    if topic == "bsky.follows":
        return [subject] if isinstance(subject, str) and subject.startswith("did:") else None
    return None


def route(raw: str | bytes, lang_filter: frozenset[str] | None = None,
          sample_pct: float = 100.0) -> Decision:
    """Décide du devenir d'un message brut Jetstream.

    - ``identity`` / ``account`` / ``sync`` : ignorés (SKIPPED), comptés en métrique.
    - commit sans champ obligatoire, opération ou collection inconnue : INVALID → DLQ.
    - ``lang_filter`` (optionnel) ne s'applique qu'aux créations/mises à jour de posts.
    - ``sample_pct`` < 100 : ne garde que ce pourcentage des comptes (voir ``sampling_dids``),
      les autres sont SKIPPED avec le motif ``not_sampled``.
    """
    try:
        evt = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return Decision(INVALID, DLQ_TOPIC, "json_decode_error")
    if not isinstance(evt, dict):
        return Decision(INVALID, DLQ_TOPIC, "not_an_object")

    kind = evt.get("kind")
    if kind != "commit":
        if kind in ("identity", "account", "sync"):
            return Decision(SKIPPED, reason=f"kind_{kind}", event=evt)
        return Decision(INVALID, DLQ_TOPIC, "unknown_kind", evt)

    commit = evt.get("commit")
    if not isinstance(commit, dict):
        return Decision(INVALID, DLQ_TOPIC, "missing_commit", evt)
    if not isinstance(evt.get("did"), str) or not evt["did"].startswith("did:"):
        return Decision(INVALID, DLQ_TOPIC, "missing_did", evt)
    if not isinstance(evt.get("time_us"), int):
        return Decision(INVALID, DLQ_TOPIC, "missing_time_us", evt)
    if not commit.get("rkey") or not commit.get("collection"):
        return Decision(INVALID, DLQ_TOPIC, "missing_rkey_or_collection", evt)

    op = commit.get("operation")
    if op == "delete":
        if commit["collection"] not in COLLECTION_TOPICS:
            return Decision(INVALID, DLQ_TOPIC, "unknown_collection", evt)
        return _sampled(Decision(ROUTED, DELETES_TOPIC, event=evt), sample_pct)
    if op not in ("create", "update"):
        return Decision(INVALID, DLQ_TOPIC, "unknown_operation", evt)

    topic = COLLECTION_TOPICS.get(commit["collection"])
    if topic is None:
        return Decision(INVALID, DLQ_TOPIC, "unknown_collection", evt)
    if not isinstance(commit.get("record"), dict):
        return Decision(INVALID, DLQ_TOPIC, "missing_record", evt)

    reply = False
    if topic == "bsky.posts":
        reply = is_reply(evt)
        if lang_filter:
            langs = commit["record"].get("langs") or []
            if not any(l in lang_filter for l in langs if isinstance(l, str)):
                return Decision(SKIPPED, reason="lang_filtered", event=evt)
    return _sampled(Decision(ROUTED, topic, event=evt, is_reply=reply), sample_pct)


def _sampled(d: Decision, pct: float) -> Decision:
    if pct >= 100:
        return d
    dids = sampling_dids(d.topic, d.event)
    if dids is None or any(in_sample(x, pct) for x in dids):
        return d
    return Decision(SKIPPED, reason="not_sampled", event=d.event)


def enrich(raw: str, ingest_ts: float, source: str) -> str:
    """Ajoute ``_ingest_ts`` et ``_source`` SANS ré-sérialiser le JSON reçu.

    Le texte d'origine est conservé octet pour octet (Bronze = brut intact) :
    on insère simplement deux champs avant l'accolade fermante finale.
    """
    body = raw.rstrip()
    if not body.endswith("}"):
        raise ValueError("not a JSON object")
    sep = "" if body[:-1].rstrip().endswith("{") else ", "
    return f'{body[:-1]}{sep}"_ingest_ts": {ingest_ts!r}, "_source": {json.dumps(source)}}}'


def dlq_envelope(raw: str | bytes, reason: str, ingest_ts: float, source: str) -> str:
    """Message DLQ : le brut est conservé tel quel dans ``raw`` (chaîne)."""
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    return json.dumps({"reason": reason, "raw": raw, "_ingest_ts": ingest_ts, "_source": source})
