#!/usr/bin/env python3
"""Build the canonical GenBank bacterial inventory with restartable NCBI REST pages."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tools.canonical_retry import retry_delay
from dataset_production_store import (
    BACTERIA_TAXON_ID,
    fail_inventory_snapshot,
    finish_inventory_page,
    finish_inventory_snapshot,
    insert_inventory_batch,
    inventory_page_progress,
    latest_inventory_page_checkpoint,
    start_inventory_page,
    start_inventory_snapshot,
)

API_URL = f"https://api.ncbi.nlm.nih.gov/datasets/v2/genome/taxon/{BACTERIA_TAXON_ID}/dataset_report"


def fetch_page(args: argparse.Namespace, page_token: str | None, *, client: requests.Session | None = None) -> dict[str, Any]:
    if client is None:
        with requests.Session() as owned_client:
            return fetch_page(args, page_token, client=owned_client)
    params = {
        "filters.assembly_source": "GENBANK",
        "filters.assembly_version": "CURRENT",
        "returned_content": "ASSM_ACC",
        "page_size": str(args.page_size),
    }
    if page_token:
        params["page_token"] = page_token
    headers = {"Accept": "application/json", "User-Agent": "FetchM-WEB/canonical-bacterial-inventory"}
    if args.api_key:
        headers["api-key"] = args.api_key
    last_error = ""
    for attempt in range(1, max(1, args.max_attempts) + 1):
        try:
            with client.get(API_URL, params=params, headers=headers, timeout=args.request_timeout) as response:
                response.raise_for_status()
                return response.json()
        except (requests.RequestException, OSError, TimeoutError, json.JSONDecodeError) as exc:
            response = getattr(exc, "response", None)
            status = response.status_code if response is not None else None
            after = response.headers.get("Retry-After") if response is not None else None
            delay = retry_delay(attempt, args.retry_sleep, status, after)
            last_error = f"REST page request attempt {attempt}/{args.max_attempts} failed: {status or type(exc).__name__}"
            print(last_error, file=sys.stderr, flush=True)
            if delay is None:
                break
            if attempt < max(1, args.max_attempts):
                time.sleep(delay)
    raise RuntimeError(last_error or "NCBI REST page request failed")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--snapshot-id", default=None)
    parser.add_argument("--datasets-bin", default="datasets", help=argparse.SUPPRESS)
    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--max-attempts", type=int, default=5)
    parser.add_argument("--retry-sleep", type=float, default=10.0)
    parser.add_argument("--request-timeout", type=float, default=120.0)
    parser.add_argument("--api-key", default=os.environ.get("NCBI_API_KEY", ""))
    parser.add_argument("--max-pages", type=int, default=0, help="Stop after N pages for validation only; never completes a release snapshot.")
    args = parser.parse_args()
    if not 1 <= args.page_size <= 1000:
        parser.error("--page-size must be between 1 and 1000")
    snapshot_id = args.snapshot_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ_genbank_bacteria_root")
    invocation = (
        f"GET {API_URL}?filters.assembly_source=GENBANK&filters.assembly_version=CURRENT"
        f"&returned_content=ASSM_ACC&page_size={args.page_size}&page_token=<checkpoint>"
    )
    start_inventory_snapshot(snapshot_id, invocation, "NCBI Datasets REST API v2")
    checkpoint = latest_inventory_page_checkpoint(snapshot_id)
    page_number = int(checkpoint["page_number"] if checkpoint else 0)
    page_token = checkpoint["next_page_token"] if checkpoint else None
    expected_total = int((checkpoint or {}).get("expected_total") or 0)
    page_open = False
    try:
        with requests.Session() as client:
            while page_number == 0 or page_token:
                page_number += 1
                attempts = start_inventory_page(snapshot_id, page_number, page_token)
                page_open = True
                if attempts > 3:
                    raise RuntimeError("Repeated inventory timeouts on the same page. Manual review required.")
                payload = fetch_page(args, page_token, client=client)
                reports = payload.get("reports")
                total = int(payload.get("total_count") or 0)
                if total <= 0 or (expected_total and expected_total != total):
                    raise RuntimeError("Missing or inconsistent inventory total. Publication blocked.")
                expected_total = total
                if not isinstance(reports, list) or not reports or not all(isinstance(r, dict) for r in reports):
                    raise RuntimeError("Empty or malformed inventory page.")
                next_token = str(payload.get("next_page_token") or "") or None
                if next_token and next_token == page_token:
                    raise RuntimeError("Inventory page token did not advance.")
                written, invalid, duplicates = insert_inventory_batch(snapshot_id, reports)
                finish_inventory_page(
                    snapshot_id, page_number, "completed", next_page_token=next_token, expected_total=expected_total,
                    raw_records=len(reports), canonical_records=written, noncanonical_records=invalid, duplicate_records=duplicates,
                )
                page_open = False
                if args.max_pages and page_number >= args.max_pages:
                    raise RuntimeError("Validation max-pages limit reached; snapshot intentionally not complete.")
                if not next_token:
                    break
                page_token = next_token
        progress = inventory_page_progress(snapshot_id)
        if not expected_total or progress["raw_records"] != expected_total or progress.get("page_failed"):
            raise RuntimeError("Incomplete inventory. Publication blocked.")
        summary = finish_inventory_snapshot(snapshot_id, progress["raw_records"], progress["noncanonical_records"], progress["duplicate_records"], expected_total=expected_total)
        summary.update(progress)
        summary["inventory_mode"] = "rest_page_checkpoints"
        print(json.dumps({"snapshot_id": snapshot_id, **summary}, sort_keys=True))
        return 0 if summary.get("status") == "completed" else 1
    except Exception as exc:
        if page_open:
            finish_inventory_page(snapshot_id, page_number, "failed", error=str(exc))
        fail_inventory_snapshot(snapshot_id, str(exc))
        raise


if __name__ == "__main__":
    raise SystemExit(main())
