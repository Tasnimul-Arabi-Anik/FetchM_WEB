#!/usr/bin/env python3
"""Read a part of the older genomes again from NCBI and take over what submitters or NCBI corrected.

Each refresh reads one of N parts, so every genome is read again after N refreshes. Nothing is written when an
unusual share of labels would change: then the cause is more likely a changed format or rule than corrections.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import os
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import DATA_DIR, NCBI_API_KEYS, SPECIES_TSV_COLUMNS, build_species_tsv_row, normalize_managed_metadata_row
from dataset_production_store import connect, insert_inventory_batch, seed_standardized_metadata_batch
from global_insights.generator import standardization_rule_manifest
from submitted_record import is_missing, rebuild_row, submitted_details
from tools.fetch_canonical_missing_metadata import fetch_reports

BLOCK = 5000
LABELS = ("Host_SD", "Isolation_Source_SD", "Source_Category_SD", "Sample_Type_SD", "Isolation_Site_SD", "Environment_Medium_SD", "Country", "Collection_Date_SD", "Host_Disease_SD", "Serotype_SD")
NOT_COMPARED = {"FetchM_Standardized_At", "FetchM_Standardization_Input_Fingerprint", "Semantic_Axis_Provenance"}
MOST_LABEL_CHANGES = 0.05
LEAST_READ = 0.95


def same(before: Any, after: Any) -> bool:
    if before == after or (is_missing(before) and is_missing(after)):
        return True
    if str(before) == str(after):
        return True
    try:
        return float(before) == float(after)
    except (TypeError, ValueError):
        return False


def changes(before: dict[str, Any], after: dict[str, Any]) -> dict[str, tuple[Any, Any]]:
    return {name: (before.get(name), after.get(name)) for name in sorted({*before, *after} - NOT_COMPARED) if not same(before.get(name), after.get(name))}


def read_again(item: tuple[dict[str, Any], dict[str, Any]]) -> dict[str, Any]:
    """The stored genome with its present NCBI record. A value that NCBI no longer shows is kept, as in every earlier update."""
    stored, report = item
    fresh = build_species_tsv_row(report)
    row = {**stored, **{name: fresh[name] for name in SPECIES_TSV_COLUMNS if not is_missing(fresh.get(name))}}
    details = submitted_details((report.get("assembly_info") or {}).get("biosample") or {})
    normalized, _ = normalize_managed_metadata_row(rebuild_row(row, details, assembly_columns=SPECIES_TSV_COLUMNS) if details else row, force_standardization=True)
    return normalized


def tolerant_reports(accessions: list[str], key: str) -> list[dict[str, Any]]:
    """Reports of one batch. A withdrawn genome must not cost the other ninety-nine, so a failed batch is halved."""
    try:
        return fetch_reports(accessions, api_key=key, max_attempts=3, retry_sleep=5, timeout=120)
    except RuntimeError:
        if len(accessions) == 1:
            return []
        middle = len(accessions) // 2
        return tolerant_reports(accessions[:middle], key) + tolerant_reports(accessions[middle:], key)


def older_accessions(snapshot_id: str, part: int, parts: int, limit: int) -> list[str]:
    with connect() as connection:
        return [str(row[0]) for row in connection.execute(
            """
            SELECT i.assembly_accession FROM bacterial_inventory_membership i
            JOIN assembly_master m ON m.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s AND m.first_seen_snapshot_id <> %s AND abs(hashtext(i.assembly_accession)::bigint) %% %s = %s
            ORDER BY i.assembly_accession LIMIT %s
            """, (snapshot_id, snapshot_id, parts, part % parts, limit or None)).fetchall()]


def stored_rows(accessions: list[str]) -> dict[str, dict[str, Any]]:
    with connect() as connection:
        return {str(name): dict(payload) for name, payload in connection.execute(
            "SELECT assembly_accession, standardized_payload FROM assembly_standardization WHERE assembly_accession = ANY(%s)", (accessions,)).fetchall()}


def verdict(asked: int, read: int, relabelled: int) -> str:
    """Why nothing may be written, or an empty text."""
    if asked and read < LEAST_READ * asked:
        return f"NCBI returned only {read:,} of {asked:,} genomes."
    if read >= 200 and relabelled > MOST_LABEL_CHANGES * read:
        return f"{relabelled:,} of {read:,} genomes would get another label, far more than corrections explain."
    return ""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--part", type=int, required=True)
    parser.add_argument("--parts", type=int, default=26)
    parser.add_argument("--limit", type=int, default=0, help="Fewer genomes, for a trial.")
    parser.add_argument("--dry-run", action="store_true", help="Write the list of changes but not the database.")
    parser.add_argument("--workers", type=int, default=int(os.environ.get("FETCHM_WEBAPP_CANONICAL_STANDARDIZATION_WORKERS", "10") or "10"))
    parser.add_argument("--folder", type=Path, default=DATA_DIR / "record_changes")
    args = parser.parse_args()
    if args.parts < 1:
        parser.error("--parts must be 1 or more")
    keys = list(NCBI_API_KEYS) or [""]
    started, rule = time.time(), str(standardization_rule_manifest().get("version") or "not available")
    accessions = older_accessions(args.snapshot_id, args.part, args.parts, args.limit)
    read = relabelled = 0
    fields: Counter[str] = Counter()
    keep: list[tuple[dict[str, Any], dict[str, Any]]] = []
    args.folder.mkdir(parents=True, exist_ok=True)
    listing = args.folder / f"{args.snapshot_id}_part{args.part % args.parts:02d}of{args.parts}{'_trial' if args.dry_run else ''}.csv.gz"
    with ThreadPoolExecutor(min(10, 2 * len(keys)) if keys[0] else 2) as requests, ProcessPoolExecutor(max(1, min(32, args.workers))) as labellers, gzip.open(f"{listing}.part", "wt", encoding="utf-8", newline="") as handle:
        list(labellers.map(str, range(1)))  # The labelling processes start before the first request thread; forking later can hang.
        table = csv.writer(handle)
        table.writerow(["Assembly Accession", "Field", "Before", "After"])
        for start in range(0, len(accessions), BLOCK):
            block = accessions[start:start + BLOCK]
            stored = stored_rows(block)
            batches = [block[at:at + 100] for at in range(0, len(block), 100)]
            reports = {str(report.get("accession")): report for found in requests.map(tolerant_reports, batches, [keys[at % len(keys)] for at in range(len(batches))]) for report in found}
            pairs = [(stored[name], reports[name]) for name in block if name in stored and name in reports]
            read += len(pairs)
            for (before, report), after in zip(pairs, labellers.map(read_again, pairs, chunksize=25)):
                found = changes(before, after)
                if not found:
                    continue
                fields.update(found.keys())
                relabelled += any(name in found for name in LABELS)
                table.writerows([after["Assembly Accession"], name, *("" if value is None else value for value in pair)] for name, pair in found.items())
                keep.append((report, after))
            if start == 0 and (reason := verdict(len(block), read, relabelled)):
                break
        else:
            reason = verdict(len(accessions), read, relabelled)
    os.replace(f"{listing}.part", listing)
    written = 0
    if not reason and not args.dry_run:
        for start in range(0, len(keep), 1000):
            part = keep[start:start + 1000]
            insert_inventory_batch(args.snapshot_id, [report for report, _ in part])
            written += seed_standardized_metadata_batch(args.snapshot_id, [row for _, row in part], rule_fingerprint=rule, status="fetched_ncbi_full_report")["seeded"]
    print(json.dumps({
        "snapshot_id": args.snapshot_id, "part": args.part % args.parts, "parts": args.parts, "asked": len(accessions), "read": read, "changed": len(keep), "relabelled": relabelled,
        "written": written, "stopped": reason, "dry_run": args.dry_run, "fields": dict(fields.most_common(20)), "list": listing.name, "seconds": round(time.time() - started),
    }, sort_keys=True))
    return 3 if reason else 0


if __name__ == "__main__":
    raise SystemExit(main())
