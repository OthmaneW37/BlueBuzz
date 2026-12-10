"""Refus des manifestes invalides avant tout acces au catalogue Spark."""
import io
import json
import tarfile

import pytest

from bluebuzz.verify_dataset import read_manifest


def archive(tmp_path, manifest):
    path = tmp_path / "jeu.tar.gz"
    with tarfile.open(path, "w:gz") as tf:
        if manifest is not None:
            payload = json.dumps(manifest).encode("utf-8")
            member = tarfile.TarInfo("jeu/manifest.json")
            member.size = len(payload)
            tf.addfile(member, io.BytesIO(payload))
    return str(path)


def test_read_manifest_without_extracting_files(tmp_path):
    manifest = {"format": "bluebuzz-dataset/1", "name": "jeu",
                "tables": [{"table": "silver.posts", "rows": 0}]}
    assert read_manifest(archive(tmp_path, manifest)) == manifest
    assert sorted(p.name for p in tmp_path.iterdir()) == ["jeu.tar.gz"]


def test_missing_manifest(tmp_path):
    with pytest.raises(ValueError, match="manifest.json absent"):
        read_manifest(archive(tmp_path, None))


def test_unknown_format(tmp_path):
    with pytest.raises(ValueError, match="Format de jeu non reconnu"):
        read_manifest(archive(tmp_path, {"format": "unknown"}))


@pytest.mark.parametrize("table", ["silver.posts; DROP TABLE silver.likes",
                                   "silver.posts --", "silver.posts.extra", "silver.`posts`"])
def test_unsafe_table_names(tmp_path, table):
    manifest = {"format": "bluebuzz-dataset/1", "tables": [{"table": table}]}
    with pytest.raises(ValueError, match="Nom de table invalide"):
        read_manifest(archive(tmp_path, manifest))
