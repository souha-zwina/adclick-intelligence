#!/usr/bin/env python3
"""Extrait les N premieres lignes de train.txt (Criteo Display Advertising Challenge)
directement depuis l'archive dac.tar.gz, SANS la decompresser sur le disque
(train.txt decompresse pese plusieurs Go).

Usage (depuis la racine du projet) :
    python scripts/extract_sample.py                       # 2 000 000 lignes
    python scripts/extract_sample.py 100000                # autre nombre de lignes
    python scripts/extract_sample.py 2000000 --archive data/raw/dac.tar.gz --out data/sample.tsv

Sortie : data/sample.tsv (TSV : label, I1..I13, C1..C26 ; separateur tabulation, fins de ligne \\n).
"""
import argparse
import sys
import tarfile
from pathlib import Path


def main() -> int:
    p = argparse.ArgumentParser(description="Extrait les N premieres lignes de train.txt depuis dac.tar.gz")
    p.add_argument("n", nargs="?", type=int, default=2_000_000, help="nombre de lignes (defaut : 2000000)")
    p.add_argument("--archive", default="data/raw/dac.tar.gz", help="chemin de l'archive dac.tar.gz")
    p.add_argument("--out", default="data/sample.tsv", help="fichier de sortie")
    p.add_argument("--member", default="train.txt", help="nom du fichier dans l'archive")
    args = p.parse_args()

    archive, out = Path(args.archive), Path(args.out)
    if not archive.exists():
        print(f"Archive introuvable : {archive}\n"
              "Telechargez-la d'abord (voir README, section donnees).", file=sys.stderr)
        return 1
    out.parent.mkdir(parents=True, exist_ok=True)

    written = 0
    # mode "r|gz" = lecture en flux : on s'arrete apres N lignes, sans lire tout l'archive
    with tarfile.open(archive, "r|gz") as tar, open(out, "wb") as dst:
        for member in tar:
            if member.isfile() and Path(member.name).name == args.member:
                src = tar.extractfile(member)
                for line in src:
                    dst.write(line.rstrip(b"\r\n") + b"\n")
                    written += 1
                    if written % 500_000 == 0:
                        print(f"  {written:,} lignes...".replace(",", " "), flush=True)
                    if written >= args.n:
                        break
                break
        else:
            print(f"{args.member} introuvable dans l'archive.", file=sys.stderr)
            return 1

    print(f"OK : {written:,} lignes ecrites dans {out} ({out.stat().st_size:,} octets)".replace(",", " "))
    return 0 if written > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
