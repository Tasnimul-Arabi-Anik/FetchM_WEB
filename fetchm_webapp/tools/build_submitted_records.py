#!/usr/bin/env python3
"""Build the submitted-record file that restandardize_canonical_metadata.py can read.

Input: zstd-compressed JSON lines, one genome per line with "accession" and
"biosample" as in an NCBI Datasets genome report. No database is touched.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from submitted_record import RecordStore, submitted_details


def read_block(path: str) -> list[tuple[str, dict[str, str]]]:
    lines = subprocess.run(["zstd", "-dc", path], check=True, capture_output=True).stdout.decode("utf-8").splitlines()
    return [(report["accession"], submitted_details(report.get("biosample") or {})) for report in map(json.loads, lines)]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("blocks", help="Folder with *.jsonl.zst files")
    parser.add_argument("output", help="SQLite file to write")
    parser.add_argument("--workers", type=int, default=16)
    args = parser.parse_args()
    paths = sorted(str(path) for path in Path(args.blocks).glob("*.jsonl.zst"))
    if not paths:
        parser.error("no *.jsonl.zst files")
    partial = Path(f"{args.output}.part")
    partial.unlink(missing_ok=True)
    store = RecordStore(partial, create=True)
    with ProcessPoolExecutor(max_workers=args.workers) as executor:
        for records in executor.map(read_block, paths):
            store.add(records)
    count = store.count()
    store.db.close()
    os.replace(partial, args.output)
    print(json.dumps({"blocks": len(paths), "genomes": count, "output": args.output}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
