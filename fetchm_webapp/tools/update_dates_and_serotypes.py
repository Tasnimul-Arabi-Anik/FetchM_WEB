#!/usr/bin/env python3
"""Add the submitted serotype and correct date ranges in the stored labels. No other field is touched.

--serotypes is a file with one JSON list per line: [accession, submitted serotype]. Without --apply the run only counts.
Every changed date is written with its earlier value to --log, so it can be put back.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import dataset_production_store as store
from submitted_record import full_date, too_long_a_range, year_range

DATE_FIELDS = ("Collection Date", "Collection_Date_SD", "Collection_Date_Precision", "Collection_Date_Source", "Collection_Date_Evidence", "Collection_Date_Recovery_Status")


def date_changes(row: dict[str, Any]) -> dict[str, str]:
    """New date fields of a genome whose submitted date is a range over several years."""
    submitted = row.get("Submitted Collection Date")
    if not year_range(submitted) or str(row.get("Collection_Date_Recovery_Status") or "") not in {"trusted_primary", "absent", ""}:
        return {}
    label, precision = full_date(submitted, row.get("Collection Date"))
    new = {"Collection_Date_SD": label, "Collection_Date_Precision": precision}
    if too_long_a_range(submitted):
        new.update({"Collection Date": "absent", "Collection_Date_Source": "", "Collection_Date_Evidence": "", "Collection_Date_Recovery_Status": "absent"})
    return {key: value for key, value in new.items() if str(row.get(key) or "") != value}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serotypes", required=True)
    parser.add_argument("--log", required=True)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--batch-size", type=int, default=5000)
    args = parser.parse_args()
    serotypes = dict(map(json.loads, Path(args.serotypes).open(encoding="utf-8")))
    counts = {"serotypes": 0, "dates": 0, "years_removed": 0, "genomes_changed": 0}
    last = ""
    with store.connect() as connection, Path(args.log).open("w", encoding="utf-8", newline="") as handle:
        log = csv.writer(handle)
        log.writerow(["Assembly Accession", "Submitted Collection Date", *DATE_FIELDS[:3]])
        fields = ", ".join(f"standardized_payload->>'{name}'" for name in ("Submitted Collection Date", "Submitted Serotype", *DATE_FIELDS))
        while rows := connection.execute(f"SELECT assembly_accession, {fields} FROM assembly_standardization WHERE assembly_accession > %s ORDER BY 1 LIMIT %s", (last, args.batch_size)).fetchall():
            last = rows[-1][0]
            updates = []
            for accession, submitted, serotype, *dates in rows:
                row = {"Submitted Collection Date": submitted, **dict(zip(DATE_FIELDS, dates))}
                new = date_changes(row)
                if new:
                    counts["dates"] += 1
                    counts["years_removed"] += "Collection Date" in new
                    log.writerow([accession, submitted, *dates[:3]])
                if serotypes.get(accession) and serotypes[accession] != serotype:
                    counts["serotypes"] += 1
                    new["Submitted Serotype"] = serotypes[accession]
                if new:
                    updates.append((json.dumps(new, ensure_ascii=False), accession))
            counts["genomes_changed"] += len(updates)
            if args.apply and updates:
                with connection.cursor() as cursor:
                    cursor.executemany("UPDATE assembly_standardization SET standardized_payload = standardized_payload || %s::jsonb WHERE assembly_accession = %s", updates)
                handle.flush()
                connection.commit()
    print(json.dumps({**counts, "applied": args.apply}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
