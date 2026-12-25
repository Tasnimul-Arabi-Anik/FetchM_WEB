"""Removes copies that newer ones have replaced. Labels, genome records, accounts and the present data are never touched here."""

from __future__ import annotations

import gzip
import os
import re
import shutil
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

SNAPSHOT_NAME = re.compile(r"\d{8}T\d{6}Z_genbank_bacteria_root")
REPORT_NAME = re.compile(r"[0-9a-f]{24}")


def snapshots_to_remove(snapshots: Iterable[Mapping[str, Any]], protected: Iterable[str], *, keep: int = 2) -> list[Mapping[str, Any]]:
    """Lists of genomes that are neither shown, nor the one before, nor among the newest finished ones.

    snapshots: snapshot_id, status, members, busy. A failed list goes too, but only when a newer one is finished.
    """
    known = sorted((item for item in snapshots if SNAPSHOT_NAME.fullmatch(item["snapshot_id"])), key=lambda item: item["snapshot_id"], reverse=True)
    finished = [item["snapshot_id"] for item in known if item["status"] == "completed"]
    held = {name for name in protected if name}
    if not held or not finished or not held & set(finished):
        return []  # Without a known present list nothing is safe to remove.
    held |= set(finished[:max(2, keep)])
    return [item for item in known if item["snapshot_id"] not in held and item["snapshot_id"] < finished[0] and item["members"] and not item["busy"]]


def save_list(folder: Path, snapshot_id: str, accessions: Iterable[str], expected: int) -> Path:
    """The accession numbers of one snapshot as a small file, so that its contents can still be looked up later."""
    folder.mkdir(parents=True, exist_ok=True)
    target, draft = folder / f"{snapshot_id}.txt.gz", folder / f"{snapshot_id}.part"
    with gzip.open(draft, "wt", encoding="ascii", compresslevel=6) as handle:
        for accession in accessions:
            handle.write(accession + "\n")
    with gzip.open(draft, "rt", encoding="ascii") as handle:
        written = sum(1 for _ in handle)
    if written != expected:
        draft.unlink()
        raise RuntimeError(f"Saved {written:,} of {expected:,} accession numbers of {snapshot_id}; nothing was removed.")
    os.replace(draft, target)
    return target


def remove_reports(rows: Iterable[Mapping[str, Any]], folder: Path, *, wanted: Callable[[Mapping[str, Any]], bool], keep_folders: Iterable[str], finished_before: str) -> list[int]:
    """Prepared reports that the site would not open any more. They can be made again. Returns the task numbers."""
    held, removed = set(keep_folders), []
    for row in rows:
        name = str(row["cache_key"])
        if row["status"] not in {"completed", "failed"} or name in held or not REPORT_NAME.fullmatch(name) or wanted(row):
            continue
        if str(row["completed_at"] or row["requested_at"]) >= finished_before:
            continue
        path = folder / name
        if path.is_symlink():
            continue
        if path.is_dir():
            shutil.rmtree(path)
        removed.append(int(row["id"]))
    return removed


def remove_folders(folders: Iterable[Path], keep: Iterable[Path], *, older_than: float) -> list[str]:
    """Whole folders except the kept ones and any that is still new enough to be in the making."""
    held, removed = {Path(path).resolve() for path in keep}, []
    if not held:
        return []
    for path in folders:
        if path.is_symlink() or not path.is_dir() or path.resolve() in held or path.stat().st_mtime >= older_than:
            continue
        shutil.rmtree(path)
        removed.append(path.name)
    return removed
