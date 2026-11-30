"""Curseur de reprise « sans trou ».

On ne persiste que le ``time_us`` d'un événement dont TOUS les événements
précédents ont été acquittés par Kafka (callback de livraison). Ainsi, après un
crash, la reprise ``?cursor=<time_us>`` ne saute aucun événement non livré.

Jetstream v1 : le curseur est inclusif (vérifié le 30/11/2026), la reprise
renvoie donc au moins un doublon ; Silver dédoublonne sur (did, collection, rkey).
"""
from __future__ import annotations

import json
import os
import tempfile
from collections import deque


class DeliveryTracker:
    """Suit les messages en vol et calcule le dernier time_us « sûr »."""

    def __init__(self) -> None:
        self._seq = 0
        self._inflight: deque[list] = deque()  # [seq, time_us, delivered]
        self._by_seq: dict[int, list] = {}
        self.safe_time_us: int | None = None
        self.failed = False

    def register(self, time_us: int) -> int:
        self._seq += 1
        entry = [self._seq, time_us, False]
        self._inflight.append(entry)
        self._by_seq[self._seq] = entry
        return self._seq

    def ack(self, seq: int, ok: bool) -> None:
        entry = self._by_seq.pop(seq, None)
        if entry is None:
            return
        if not ok:
            # Échec définitif : on fige le curseur avant ce message.
            self.failed = True
            return
        entry[2] = True
        if self.failed:
            return
        while self._inflight and self._inflight[0][2]:
            self.safe_time_us = self._inflight.popleft()[1]

    @property
    def inflight(self) -> int:
        return len(self._by_seq)

    def reset(self) -> None:
        """Après une reconnexion depuis le curseur sûr."""
        self._inflight.clear()
        self._by_seq.clear()
        self.failed = False


class CursorStore:
    """Persistance atomique du curseur dans un petit fichier JSON."""

    def __init__(self, path: str) -> None:
        self.path = path

    def load(self) -> int | None:
        try:
            with open(self.path, encoding="utf-8") as f:
                return int(json.load(f)["time_us"])
        except (FileNotFoundError, KeyError, ValueError, json.JSONDecodeError):
            return None

    def save(self, time_us: int) -> None:
        d = os.path.dirname(self.path) or "."
        os.makedirs(d, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=d, prefix=".cursor")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"time_us": time_us}, f)
        os.replace(tmp, self.path)
