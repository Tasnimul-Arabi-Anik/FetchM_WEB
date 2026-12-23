#!/usr/bin/env python3
"""Keep the previous standardized labels when canonical metadata is re-standardized.

assembly_standardization holds one record per genome, so a re-standardization
overwrites the labels. This tool saves every record to a compressed file first,
keeps one previous version after a successful run, and can put it back.

    python tools/label_archive.py list
    python tools/label_archive.py save --reason "before release 2026.12"
    python tools/label_archive.py verify NAME
    python tools/label_archive.py restore NAME --yes
    python tools/label_archive.py keep NAME        # never deleted automatically
    python tools/label_archive.py prune

A run that fails half way leaves a mix of old and new labels. The copy made
before the first failed attempt is therefore the one kept when a retry succeeds.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import dataset_production_store as store

COLUMNS = "assembly_accession, input_fingerprint, rule_fingerprint, standardized_payload, status, updated_at"
# Free space that must remain besides the expected size of the new file.
MIN_FREE_BYTES = 20 * 1024**3
DEFAULT_EXPECTED_BYTES = 10 * 1024**3
_NAME = re.compile(r"^labels_[A-Za-z0-9._-]+$")


class ArchiveError(RuntimeError):
    """The labels could not be saved or restored; nothing may be overwritten."""


def archive_dir() -> Path:
    configured = os.environ.get("FETCHM_WEBAPP_LABEL_ARCHIVE_DIR", "").strip()
    return Path(configured) if configured else Path(__file__).resolve().parents[1] / "data" / "label_archives"


def _paths(name: str) -> tuple[Path, Path]:
    if not _NAME.match(name) or ".." in name:
        raise ArchiveError(f"Not an archive name: {name}")
    return archive_dir() / f"{name}.copy.zst", archive_dir() / f"{name}.json"


def list_archives() -> list[dict[str, Any]]:
    """Finished archives, newest first."""
    archives = []
    for path in archive_dir().glob("labels_*.json"):
        try:
            manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if manifest.get("state") == "complete" and _paths(manifest["name"])[0].exists():
            archives.append(manifest)
    return sorted(archives, key=lambda item: item["created_at"], reverse=True)


def _write_manifest(manifest: dict[str, Any]) -> None:
    path = _paths(manifest["name"])[1]
    partial = path.with_suffix(".json.part")
    partial.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    partial.replace(path)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def _require_space(directory: Path) -> None:
    previous = list_archives()
    expected = int(previous[0]["bytes"] * 1.3) if previous else DEFAULT_EXPECTED_BYTES
    free = shutil.disk_usage(directory).free
    if free < expected + MIN_FREE_BYTES:
        raise ArchiveError(f"Only {free / 1024**3:.0f} GB free in {directory}; {(expected + MIN_FREE_BYTES) / 1024**3:.0f} GB needed.")


def save_archive(*, snapshot_id: str = "", reason: str = "", keep: bool = False, for_run: bool = False) -> dict[str, Any]:
    """Save all standardized records as of one moment. Raises ArchiveError unless the file is complete."""
    directory = archive_dir()
    directory.mkdir(parents=True, exist_ok=True)
    _require_space(directory)
    created = datetime.now(timezone.utc)
    with store.connect() as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        rules = connection.execute(
            "SELECT rule_fingerprint, COUNT(*) FROM assembly_standardization GROUP BY rule_fingerprint ORDER BY COUNT(*) DESC, rule_fingerprint"
        ).fetchall()
        expected_rows = sum(int(row[1]) for row in rules)
        if not expected_rows:
            raise ArchiveError("There are no standardized records to save.")
        rule = str(rules[0][0])
        name = f"labels_{created:%Y%m%dT%H%M%SZ}_{re.sub(r'[^A-Za-z0-9]+', '-', rule).strip('-')[:40]}"
        target, _manifest = _paths(name)
        partial = target.with_name(target.name + ".part")
        rows = 0
        try:
            with partial.open("wb") as handle:
                process = subprocess.Popen(["zstd", "-T4", "-6", "-q", "-c"], stdin=subprocess.PIPE, stdout=handle)
                try:
                    with connection.cursor() as cursor, cursor.copy(f"COPY assembly_standardization ({COLUMNS}) TO STDOUT") as copy:
                        for block in copy:
                            # COPY text escapes line breaks inside values, so each one ends a record.
                            rows += bytes(block).count(b"\n")
                            process.stdin.write(block)
                finally:
                    process.stdin.close()
                    code = process.wait()
            if code or rows != expected_rows:
                raise ArchiveError(f"Saved {rows:,} of {expected_rows:,} records (zstd exit {code}).")
            subprocess.run(["zstd", "-t", "-q", str(partial)], check=True)
        except ArchiveError:
            partial.unlink(missing_ok=True)
            raise
        except Exception as exc:
            partial.unlink(missing_ok=True)
            raise ArchiveError(f"Labels could not be saved: {exc}") from exc
    partial.replace(target)
    manifest = {
        "name": name, "state": "complete", "created_at": created.isoformat(timespec="seconds"), "reason": reason, "snapshot_id": snapshot_id,
        "rule_fingerprint": rule, "rule_fingerprints": {str(row[0]): int(row[1]) for row in rules}, "rows": rows,
        "bytes": target.stat().st_size, "sha256": _sha256(target), "keep": bool(keep), "run": "pending" if for_run else "", "columns": COLUMNS,
        "app_commit": os.environ.get("FETCHM_WEBAPP_GIT_COMMIT", "") or "unknown",
    }
    _write_manifest(manifest)
    return manifest


def verify_archive(name: str) -> dict[str, Any]:
    target, path = _paths(name)
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
        matches = _sha256(target) == manifest["sha256"]
    except (OSError, ValueError, KeyError) as exc:
        raise ArchiveError(f"Archive {name} cannot be read: {exc}") from exc
    if not matches:
        raise ArchiveError(f"Archive {name} does not match its checksum.")
    return manifest


def prune_archives() -> list[str]:
    """After a finished run, keep the labels from just before it and delete older ones.

    Archives marked keep are never deleted and do not count.
    """
    archives = [item for item in list_archives() if not item.get("keep")]
    if not archives:
        return []
    attempts = [item for item in archives if item.get("run") == "pending"]
    # Later attempts were saved from half-finished labels, so the first one is the previous version.
    previous = attempts[-1] if attempts else archives[0]
    if attempts:
        _write_manifest({**previous, "run": "completed"})
    removed = []
    for manifest in archives:
        if manifest["name"] == previous["name"]:
            continue
        target, path = _paths(manifest["name"])
        path.unlink(missing_ok=True)
        target.unlink(missing_ok=True)
        removed.append(manifest["name"])
    return removed


def set_keep(name: str, keep: bool = True) -> dict[str, Any]:
    manifest = verify_archive(name)
    manifest["keep"] = keep
    _write_manifest(manifest)
    return manifest


def restore_archive(name: str) -> dict[str, Any]:
    """Put the saved labels back in one transaction. Genomes added since then keep their labels."""
    manifest = verify_archive(name)
    target, _path = _paths(name)
    if store.active_canonical_pipeline_task() is not None:
        raise ArchiveError("A canonical dataset task is queued or running.")
    with store.connect() as connection:
        connection.execute("CREATE TEMP TABLE restored_labels (LIKE assembly_standardization) ON COMMIT DROP")
        process = subprocess.Popen(["zstd", "-d", "-q", "-c", str(target)], stdout=subprocess.PIPE)
        try:
            with connection.cursor() as cursor, cursor.copy(f"COPY restored_labels ({COLUMNS}) FROM STDIN") as copy:
                for block in iter(lambda: process.stdout.read(1 << 20), b""):
                    copy.write(block)
        finally:
            process.stdout.close()
            code = process.wait()
        rows = int(connection.execute("SELECT COUNT(*) FROM restored_labels").fetchone()[0])
        if code or rows != manifest["rows"]:
            raise ArchiveError(f"Read {rows:,} of {manifest['rows']:,} records (zstd exit {code}); nothing was changed.")
        connection.execute(
            f"""
            INSERT INTO assembly_standardization ({COLUMNS}) SELECT {COLUMNS} FROM restored_labels
            ON CONFLICT (assembly_accession) DO UPDATE SET
                input_fingerprint = EXCLUDED.input_fingerprint, rule_fingerprint = EXCLUDED.rule_fingerprint,
                standardized_payload = EXCLUDED.standardized_payload, status = EXCLUDED.status, updated_at = EXCLUDED.updated_at
            """
        )
        connection.commit()
    # The labels are whole again, so an earlier failed run no longer matters.
    for item in list_archives():
        if item.get("run") == "pending":
            _write_manifest({**item, "run": ""})
    return {**manifest, "restored_rows": rows}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    save = commands.add_parser("save")
    save.add_argument("--reason", default="")
    save.add_argument("--keep", action="store_true")
    for name in ("verify", "keep", "restore"):
        commands.add_parser(name).add_argument("name")
    commands.choices["restore"].add_argument("--yes", action="store_true", help="Required: this replaces the current labels.")
    commands.add_parser("prune")
    args = parser.parse_args()
    try:
        if args.command == "list":
            result: Any = list_archives()
        elif args.command == "save":
            result = save_archive(reason=args.reason, keep=args.keep)
        elif args.command == "verify":
            result = verify_archive(args.name)
        elif args.command == "keep":
            result = set_keep(args.name)
        elif args.command == "prune":
            result = {"removed": prune_archives()}
        elif not args.yes:
            parser.error("restore replaces the current labels; add --yes")
        else:
            # The labels being replaced are saved too, so a restore can itself be undone.
            current = save_archive(reason=f"before restoring {args.name}")
            result = {**restore_archive(args.name), "saved_current_as": current["name"]}
    except ArchiveError as exc:
        print(str(exc), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
