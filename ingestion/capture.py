"""Capture bornée (CAPTURE_HOURS) : le producteur s'arrête d'ingérer après N heures
d'événements, en heure d'événement (time_us), puis reste au repos.

La fin de fenêtre est enregistrée dans un petit fichier JSON (à côté du curseur) : un
redémarrage du conteneur reprend la MÊME fenêtre au lieu d'en ouvrir une nouvelle.
Changer CAPTURE_HOURS ouvre une nouvelle fenêtre à partir du point de reprise.
"""
from __future__ import annotations

import json
import os
import tempfile

HOUR_US = 3_600_000_000


class CaptureWindow:
    def __init__(self, path: str, hours: float | None) -> None:
        self.path = path
        self.hours = hours
        self.end_us: int | None = None

    def init(self, start_us: int) -> int | None:
        """Fin de fenêtre (time_us) ; None si la capture n'est pas bornée."""
        if not self.hours:
            return None
        try:
            with open(self.path, encoding="utf-8") as f:
                d = json.load(f)
            if float(d["hours"]) == float(self.hours):
                self.end_us = int(d["end_us"])
                return self.end_us
        except (FileNotFoundError, KeyError, ValueError, json.JSONDecodeError):
            pass
        self.end_us = start_us + int(float(self.hours) * HOUR_US)
        d = os.path.dirname(self.path) or "."
        os.makedirs(d, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=d, prefix=".capture")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump({"hours": float(self.hours), "start_us": start_us, "end_us": self.end_us}, f)
        os.replace(tmp, self.path)
        return self.end_us

    def reached(self, time_us: int) -> bool:
        return self.end_us is not None and time_us >= self.end_us
