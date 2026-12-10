#!/usr/bin/env python3
"""Construit data/processed/{train,validation,test,scoring} depuis le Parquet du streaming + les CSV Olist.

    docker compose exec jupyter python /app/ml/prepare_datasets.py
Effectifs attendus (vérifiés sur les CSV) : 96 470 labellisées, 6 534 retards, 1 721 à scorer.
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ml import preprocessing as P          # noqa: E402
from ml.common import get_session          # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw-dir", default="/data/raw/orders_valid", help="Parquet du streaming (Lot A)")
    ap.add_argument("--olist-dir", default="/data/olist")
    ap.add_argument("--out-dir", default="/data/processed")
    ap.add_argument("--train-end", type=float, default=0.70)
    ap.add_argument("--val-end", type=float, default=0.85)
    ap.add_argument("--expected-labelled", type=int, default=96470)
    ap.add_argument("--expected-delayed", type=int, default=6534)
    ap.add_argument("--expected-scoring", type=int, default=1721)
    ap.add_argument("--no-strict", action="store_true", help="écrit même si les effectifs diffèrent")
    ap.add_argument("--cores-max", type=int, default=4)
    a = ap.parse_args(argv)

    spark = get_session("lotB-prepare", cores_max=a.cores_max)
    report = P.run_preparation(
        spark, a.raw_dir, a.olist_dir, a.out_dir, a.train_end, a.val_end,
        expected={"labelled": a.expected_labelled, "delayed": a.expected_delayed, "scoring": a.expected_scoring},
        strict=not a.no_strict, report_dir=a.out_dir)
    print(json.dumps({k: v for k, v in report.items() if k != "schema"}, indent=2, ensure_ascii=False, default=str))
    print("[OK] datasets écrits dans", a.out_dir, "| problèmes :", report["problems"] or "aucun")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
