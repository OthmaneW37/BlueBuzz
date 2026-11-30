"""Pseudonymisation des DID (HMAC-SHA256 à clé secrète).

- ``pseudo_did("did:plc:abc")`` -> 64 caractères hexadécimaux, déterministe pour une
  clé donnée : les jointures (like -> post, follow -> compte) restent possibles.
- ``pseudo_uri("at://did:plc:abc/app.bsky.feed.post/3k...")``
  -> ``at://<hmac>/app.bsky.feed.post/3k...`` : seule l'autorité (le DID) est
  remplacée, la collection et la rkey sont conservées.

La clé vient de la variable d'environnement ``PSEUDO_HMAC_KEY`` (fichier .env,
injectée dans les conteneurs Spark). Elle n'est jamais écrite dans la conf Spark
ni dans les plans de requête : les UDF la lisent dans l'environnement de
l'exécuteur. Sans la clé, on ne peut pas recalculer le DID d'origine
(irréversible) ; avec la clé, on peut retrouver les lignes d'un DID connu
(utile pour l'effacement sur demande, volet 3).
"""
from __future__ import annotations

import hashlib
import hmac
import os
import re
from functools import lru_cache

_URI_RE = re.compile(r"^at://([^/]+)(/.*)?$")
ENV_KEY = "PSEUDO_HMAC_KEY"


@lru_cache(maxsize=1)
def _key() -> bytes:
    k = os.environ.get(ENV_KEY, "")
    if not k or k == "change-me":
        raise RuntimeError(f"{ENV_KEY} absente ou non configurée (voir .env)")
    return k.encode("utf-8")


@lru_cache(maxsize=200_000)
def pseudo_did(did: str | None) -> str | None:
    if did is None:
        return None
    return hmac.new(_key(), did.encode("utf-8"), hashlib.sha256).hexdigest()


def pseudo_uri(uri: str | None) -> str | None:
    """Remplace le DID d'autorité d'une URI at://. Renvoie None si ce n'est pas une URI at://."""
    if uri is None:
        return None
    m = _URI_RE.match(uri)
    if not m:
        return None
    # L'autorité est normalement un DID ; un handle (rare) est pseudonymisé de la même façon.
    authority, rest = m.group(1), m.group(2) or ""
    return f"at://{pseudo_did(authority)}{rest}"


def uri_authority(uri: str | None) -> str | None:
    if uri is None:
        return None
    m = _URI_RE.match(uri)
    return m.group(1) if m else None


# ---- UDF Spark (créées à la demande pour ne pas importer pyspark dans les tests purs)
def spark_udfs():
    """Renvoie (pseudo_did_udf, pseudo_uri_udf)."""
    from pyspark.sql.functions import udf
    from pyspark.sql.types import StringType
    return udf(pseudo_did, StringType()), udf(pseudo_uri, StringType())
