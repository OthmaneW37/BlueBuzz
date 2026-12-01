"""Prépare .env sur un nouveau PC (secrets générés, jamais d'écrasement).

    python scripts/init_env.py                       # crée .env depuis .env.example
    python scripts/init_env.py --hmac-key <hex>      # réutilise la clé partagée de l'équipe

- Si ``.env`` n'existe pas, il est copié depuis ``.env.example``.
- Chaque secret qui vaut encore ``change-me`` (ou est vide) est remplacé :
  ``PSEUDO_HMAC_KEY`` par la clé fournie (``--hmac-key`` ou variable d'environnement
  ``PSEUDO_HMAC_KEY``), sinon par une clé neuve (``secrets.token_hex(32)``) ;
  ``METASTORE_DB_PASSWORD`` par un mot de passe neuf.
- Un secret déjà défini n'est jamais modifié (relancer le script est sans effet).

Pourquoi une clé neuve suffit sur un nouveau PC : Kafka, Bronze et l'échantillon
``data/sample`` contiennent les DID en clair ; Silver est recalculé localement avec la
clé du PC. Les pseudonymes ne doivent être identiques que si l'on compare ou déplace des
tables Silver/Gold entre machines : dans ce cas, toute l'équipe utilise la même clé,
transmise hors de Git (voir docs/volet1/pseudonymisation.md, « Gestion de la clé »).
"""
from __future__ import annotations

import argparse
import os
import re
import secrets
import shutil
import sys

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
PLACEHOLDERS = {"", "change-me"}
HEX64 = re.compile(r"^[0-9a-f]{64}$")


def set_secret(lines: list[str], name: str, value: str) -> tuple[list[str], bool]:
    """Remplace ``name=<placeholder>`` par ``name=value`` ; renvoie (lignes, modifié)."""
    out, changed = [], False
    for line in lines:
        m = re.match(rf"^{name}=(.*?)\s*$", line)
        if m and m.group(1).split("#")[0].strip() in PLACEHOLDERS:
            line, changed = f"{name}={value}\n", True
        out.append(line)
    return out, changed


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", default=os.path.join(ROOT, ".env"))
    ap.add_argument("--example", default=os.path.join(ROOT, ".env.example"))
    ap.add_argument("--hmac-key", default=os.environ.get("PSEUDO_HMAC_KEY"),
                    help="clé partagée de l'équipe (64 caractères hexadécimaux)")
    args = ap.parse_args()

    if args.hmac_key and not HEX64.match(args.hmac_key):
        sys.exit("--hmac-key : 64 caractères hexadécimaux attendus (secrets.token_hex(32))")
    if not os.path.exists(args.env):
        shutil.copyfile(args.example, args.env)
        print(f"{args.env} créé depuis {os.path.basename(args.example)}")

    with open(args.env, encoding="utf-8") as f:
        lines = f.readlines()
    key = args.hmac_key or secrets.token_hex(32)
    lines, key_set = set_secret(lines, "PSEUDO_HMAC_KEY", key)
    lines, pwd_set = set_secret(lines, "METASTORE_DB_PASSWORD", secrets.token_urlsafe(24))
    with open(args.env, "w", encoding="utf-8", newline="\n") as f:
        f.writelines(lines)

    if key_set:
        origin = "fournie" if args.hmac_key else "NEUVE (générée)"
        print(f"PSEUDO_HMAC_KEY : clé {origin} écrite dans .env.")
        if not args.hmac_key:
            print("  Pour partager cette clé avec l'équipe : la lire dans .env et la transmettre "
                  "hors de Git (gestionnaire de mots de passe). Les autres PC : "
                  "python scripts/init_env.py --hmac-key <clé>")
    else:
        print("PSEUDO_HMAC_KEY : déjà définie, inchangée.")
    print("METASTORE_DB_PASSWORD : " + ("généré." if pwd_set else "déjà défini, inchangé."))


if __name__ == "__main__":
    main()
