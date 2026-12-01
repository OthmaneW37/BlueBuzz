"""Intégrité de l'échantillon data/sample (si présent) et du lecteur de replay_sample.py."""
import hashlib
import importlib.util
import json
import os

import pytest

SAMPLE = os.path.join(os.path.dirname(__file__), "..", "data", "sample")
MANIFEST = os.path.join(SAMPLE, "manifest.json")
pytestmark = pytest.mark.skipif(not os.path.exists(MANIFEST), reason="échantillon absent")


def _manifest():
    with open(MANIFEST, encoding="utf-8") as f:
        return json.load(f)


def _replay_module():
    p = os.path.join(os.path.dirname(__file__), "..", "scripts", "replay_sample.py")
    spec = importlib.util.spec_from_file_location("replay_sample", p)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_manifest_totals_and_hashes():
    m = _manifest()
    assert m["total_messages"] == sum(t["messages"] for t in m["topics"])
    for t in m["topics"]:
        if "expected_from_offsets" in t:                                  # export Kafka (export_sample.py)
            assert t["messages"] == t["expected_from_offsets"], t["topic"]   # export complet
        else:                                                             # recapture Jetstream (capture_sample.py)
            assert m.get("complete") is True, "capture interrompue avant la fin de la fenêtre"
        assert t["messages"] == sum(p["messages"] for p in t["parts"])
        for p in t["parts"]:
            path = os.path.join(SAMPLE, p["file"])
            assert os.path.getsize(path) == p["bytes"] < 100_000_000       # limite GitHub
            h = hashlib.sha256(open(path, "rb").read()).hexdigest()
            assert h == p["sha256"], p["file"]


@pytest.mark.parametrize("topic", ["bsky.deletes", "bsky.follows"])
def test_reader_reads_every_message(topic):
    """Relit intégralement les petits topics (plusieurs frames zstd par fichier)."""
    read_file = _replay_module().read_file
    t = next(x for x in _manifest()["topics"] if x["topic"] == topic)
    n = 0
    for p in t["parts"]:
        for rec in read_file(os.path.join(SAMPLE, p["file"])):
            assert rec["topic"] == topic and json.loads(rec["value"])["did"].startswith("did:")
            n += 1
    assert n == t["messages"]
