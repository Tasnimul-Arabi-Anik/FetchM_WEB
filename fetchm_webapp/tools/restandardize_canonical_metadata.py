#!/usr/bin/env python3
"""Re-standardize canonical bacterial metadata with the currently loaded rules."""

from __future__ import annotations

import argparse
import json
import os
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import SPECIES_TSV_COLUMNS, apply_managed_semantic_completion, broad_standardization_category, normalize_managed_metadata_row, restore_submitted_text, standardize_secondary_metadata, taxonkit_host_lineage
from final_labels import finish_labels
from dataset_production_store import connect, seed_standardized_metadata_batch, standardized_metadata_coverage
from global_insights.generator import standardization_rule_manifest
from submitted_evidence import use_informative_text
from submitted_record import RecordStore, rebuild_row
from tools.host_standardization_monitoring import generate_host_monitoring
from tools.label_archive import ArchiveError, prune_archives, save_archive


def current_rule_fingerprint(default: str | None = None) -> str:
    if default:
        return default
    return str(standardization_rule_manifest().get("version") or "not available")


def host_lineages_can_be_read() -> bool:
    """Without NCBI's taxonomy files every host would lose its phylum, class and family (25 December 2026)."""
    return taxonkit_host_lineage("9606").get("Host_Phylum") == "Chordata"


def rows_to_restandardize(snapshot_id: str, last_accession: str, limit: int) -> list[dict[str, Any]]:
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT i.assembly_accession, s.standardized_payload
            FROM bacterial_inventory_membership AS i
            JOIN assembly_standardization AS s ON s.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s
              AND i.assembly_accession > %s
            ORDER BY i.assembly_accession
            LIMIT %s
            """,
            (snapshot_id, last_accession, int(limit)),
        ).fetchall()
    payloads: list[dict[str, Any]] = []
    for accession, payload in rows:
        row = dict(payload or {})
        row["Assembly Accession"] = row.get("Assembly Accession") or str(accession)
        payloads.append(row)
    return payloads


def restandardize_row(row: dict[str, Any]) -> dict[str, Any]:
    normalized, _report = normalize_managed_metadata_row(row, force_standardization=True)
    return normalized


def rebuild_and_standardize(item: tuple[dict[str, Any], dict[str, str] | None]) -> dict[str, Any]:
    row, details = item
    return restandardize_row(rebuild_row(row, details, assembly_columns=SPECIES_TSV_COLUMNS))


def restandardize_secondary_row(row: dict[str, Any]) -> dict[str, Any]:
    host_standardization = {
        key: value for key, value in row.items()
        if key.startswith("Host_") or key in {"Host_SD", "Host_TaxID"}
    }
    normalized = dict(row)
    held = use_informative_text(normalized)
    normalized.update(standardize_secondary_metadata(normalized, host_standardization))
    # Without this step the row would keep the generic labels that the full path replaces.
    normalized = apply_managed_semantic_completion(normalized)
    restore_submitted_text(normalized, held)
    finish_labels(normalized, broad=broad_standardization_category)
    return normalized


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", required=True)
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--max-batches", type=int, default=0, help="Limit batches for validation runs only.")
    parser.add_argument("--standardization-workers", type=int, default=0)
    parser.add_argument("--rule-fingerprint", default="")
    parser.add_argument(
        "--secondary-only",
        action="store_true",
        help="Recompute only source/sample/environment/site/disease fields while reusing host standardization.",
    )
    parser.add_argument(
        "--submitted-records",
        default="",
        help="SQLite file of tools/build_submitted_records.py. Replaces the stored submitted details with those of the genome's own NCBI record.",
    )
    args = parser.parse_args()
    if args.submitted_records and args.secondary_only:
        parser.error("--submitted-records changes the submitted text, so it cannot reuse host labels (--secondary-only)")
    if not 1 <= args.batch_size <= 50000:
        parser.error("--batch-size must be between 1 and 50000")
    if not host_lineages_can_be_read():
        print("Re-standardization stopped before any change: the taxonomy of hosts cannot be read (TAXONKIT_DB, HOME).", file=sys.stderr)
        return 1
    worker_default = int(os.environ.get("FETCHM_WEBAPP_CANONICAL_STANDARDIZATION_WORKERS", "10") or "10")
    workers = min(32, max(1, args.standardization_workers or worker_default))
    rule_fingerprint = current_rule_fingerprint(args.rule_fingerprint or None)
    processed = updated = batches = 0
    last_accession = ""
    records = RecordStore(args.submitted_records) if args.submitted_records else None
    without_record = 0
    archive = None
    if not args.max_batches:
        # The run overwrites every label, so it does not start unless the current ones are saved.
        try:
            archive = save_archive(snapshot_id=args.snapshot_id, reason=f"before re-standardizing with {rule_fingerprint}", for_run=True)
        except ArchiveError as exc:
            print(f"Re-standardization stopped before any change: {exc}", file=sys.stderr)
            return 1
    executor = ProcessPoolExecutor(max_workers=workers) if workers > 1 else None
    try:
        while True:
            if args.max_batches and batches >= args.max_batches:
                break
            payloads = rows_to_restandardize(args.snapshot_id, last_accession, args.batch_size)
            if not payloads:
                break
            last_accession = str(payloads[-1].get("Assembly Accession") or last_accession)
            standardizer = restandardize_secondary_row if args.secondary_only else restandardize_row
            if records is not None:
                found = records.get([row["Assembly Accession"] for row in payloads])
                without_record += len(payloads) - len(found)
                payloads = [(row, found.get(row["Assembly Accession"])) for row in payloads]
                standardizer = rebuild_and_standardize
            if executor is None or len(payloads) <= 1:
                standardized = [standardizer(row) for row in payloads]
            else:
                standardized = list(executor.map(standardizer, payloads, chunksize=max(1, len(payloads) // (workers * 4))))
            result = seed_standardized_metadata_batch(
                args.snapshot_id,
                standardized,
                rule_fingerprint=rule_fingerprint,
                status="restandardized_current_rules",
            )
            processed += len(payloads)
            updated += int(result.get("seeded") or 0)
            batches += 1
            if batches % 20 == 0:
                print(json.dumps({"batches_complete": batches, "processed_rows": processed, "updated_rows": updated, "standardization_workers": workers}, sort_keys=True), flush=True)
    finally:
        if executor is not None:
            executor.shutdown()
    summary = {
        "snapshot_id": args.snapshot_id,
        "standardization_status": "restandardized_current_rules",
        "rule_fingerprint": rule_fingerprint,
        "batches_complete": batches,
        "processed_rows": processed,
        "updated_rows": updated,
        "standardization_workers": workers,
        "secondary_only": bool(args.secondary_only),
        "rebuilt_from_submitted_records": records is not None,
        "genomes_without_submitted_record": without_record,
        **standardized_metadata_coverage(args.snapshot_id),
    }
    summary["host_standardization_monitoring"] = generate_host_monitoring(args.snapshot_id)
    if archive:
        summary["previous_labels"] = archive["name"]
        summary["deleted_older_labels"] = prune_archives()
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
