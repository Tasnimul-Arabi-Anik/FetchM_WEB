"""Filter, count and list the genomes of one report without reading its table again.

A report's table can hold 600,000 genomes and 600 MB. When the report is made, the
columns people filter by are stored as small numbered files: one number per genome
and one list of labels. A page then answers from those files in milliseconds.
"""

from __future__ import annotations

import csv
import io
import json
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterator, Mapping, NamedTuple

import numpy as np
import pandas as pd

from report_charts import MISSING

FOLDER = "explore"
CHUNK = 200_000
PAGE_SIZE = 25
LENGTH_COLUMN = "Assembly Stats Total Sequence Length"
NOT_GIVEN = "not given"


class Field(NamedTuple):
    key: str
    column: str
    label: str


FIELDS = [
    Field("species", "Taxonomy Species", "Species"),
    Field("country", "Country", "Country"),
    Field("host", "Host_SD", "Host"),
    Field("category", "Source_Category_SD", "Source category"),
    Field("source", "Isolation_Source_SD", "Isolation source"),
    Field("sample", "Sample_Type_SD", "Sample type"),
    Field("disease", "Host_Disease_SD", "Host disease"),
    Field("genome_type", "Genome_Type_SD", "Genome type"),
    Field("level", "Assembly Level", "Assembly level"),
]
FIELD_BY_KEY = {field.key: field for field in FIELDS}
_YEAR = re.compile(r"(?:19|20)\d{2}")


def row_starts(csv_path: Path, block: int = 1 << 26) -> np.ndarray:
    """Where each line of a table begins, counting a line break inside quotes as text. The last entry is the end of the file."""
    starts = [np.zeros(1, dtype=np.int64)]
    quotes, position = 0, 0
    with csv_path.open("rb") as handle:
        while data := handle.read(block):
            part = np.frombuffer(data, dtype=np.uint8)
            breaks = np.flatnonzero(part == 10)
            marks = np.flatnonzero(part == 34)
            outside = (np.searchsorted(marks, breaks) + quotes) % 2 == 0
            starts.append(breaks[outside].astype(np.int64) + position + 1)
            quotes += len(marks)
            position += len(part)
    result = np.concatenate(starts)
    return result if result[-1] == position else np.append(result, position)


def build(csv_path: Path, folder: Path) -> None:
    """Write the numbered columns beside a report's table. The row order is that of the table."""
    with csv_path.open(encoding="utf-8", newline="") as handle:
        header = next(csv.reader(handle))
    fields = [field for field in FIELDS if field.column in header]
    wanted = {field.column for field in fields} | ({"Assembly Accession", "Collection Date", LENGTH_COLUMN} & set(header))
    codes: dict[str, list[np.ndarray]] = {field.key: [] for field in fields}
    labels: dict[str, dict[str, int]] = {field.key: {"": 0} for field in fields}
    accessions: list[np.ndarray] = []
    years: list[np.ndarray] = []
    lengths: list[np.ndarray] = []
    for chunk in pd.read_csv(csv_path, dtype=str, na_filter=False, usecols=lambda name: name in wanted, chunksize=CHUNK):
        for field in fields:
            numbers, values = pd.factorize(chunk[field.column].str.strip())
            known = labels[field.key]
            lookup = np.array([0 if str(value).lower() in MISSING else known.setdefault(str(value), len(known)) for value in values], dtype=np.int32)
            codes[field.key].append(lookup[numbers])
        accessions.append(np.array(chunk["Assembly Accession"].tolist() if "Assembly Accession" in chunk else [""] * len(chunk), dtype="S16"))
        dates = chunk["Collection Date"].tolist() if "Collection Date" in chunk else [""] * len(chunk)
        if LENGTH_COLUMN in chunk:
            lengths.append(pd.to_numeric(chunk[LENGTH_COLUMN], errors="coerce").fillna(0).clip(0, 4_000_000_000).to_numpy().astype(np.uint32))
        years.append(np.array([int(found[0]) if (found := _YEAR.search(date)) else 0 for date in dates], dtype=np.int16))
    folder.mkdir(parents=True, exist_ok=True)
    for field in fields:
        numbers = np.concatenate(codes[field.key]) if codes[field.key] else np.zeros(0, dtype=np.int32)
        size = len(labels[field.key])
        np.save(folder / f"{field.key}.npy", numbers.astype(np.uint8 if size < 256 else np.uint16 if size < 65536 else np.int32))
    np.save(folder / "accession.npy", np.concatenate(accessions) if accessions else np.zeros(0, dtype="S16"))
    np.save(folder / "year.npy", np.concatenate(years) if years else np.zeros(0, dtype=np.int16))
    if lengths:
        np.save(folder / "length.npy", np.concatenate(lengths))
    starts = row_starts(csv_path)
    if len(starts) == sum(len(part) for part in accessions) + 2:
        np.save(folder / "starts.npy", starts)
    # Written last: a folder without it is not finished.
    (folder / "labels.json").write_text(json.dumps({key: list(value) for key, value in labels.items()}, ensure_ascii=False), encoding="utf-8")


class Index:
    def __init__(self, folder: Path):
        self.labels: dict[str, list[str]] = json.loads((folder / "labels.json").read_text(encoding="utf-8"))
        self.fields = [field for field in FIELDS if field.key in self.labels]
        self.codes = {field.key: np.load(folder / f"{field.key}.npy", mmap_mode="r") for field in self.fields}
        self.accession = np.load(folder / "accession.npy", mmap_mode="r")
        self.year = np.load(folder / "year.npy", mmap_mode="r")
        self.total = len(self.accession)
        # Folders made before 25 December 2026 have neither.
        self.length = np.load(folder / "length.npy", mmap_mode="r") if (folder / "length.npy").is_file() else None
        self.starts = np.load(folder / "starts.npy", mmap_mode="r") if (folder / "starts.npy").is_file() else None

    def counts(self, key: str, mask: np.ndarray | None = None) -> list[tuple[str, int]]:
        codes = self.codes[key] if mask is None else self.codes[key][mask]
        numbers = np.bincount(codes, minlength=len(self.labels[key]))
        order = np.argsort(-numbers[1:], kind="stable") + 1
        return [(self.labels[key][i], int(numbers[i])) for i in order if numbers[i]] + ([(NOT_GIVEN, int(numbers[0]))] if numbers[0] else [])

    def label(self, key: str, row: int) -> str:
        return self.labels[key][int(self.codes[key][row])]


@lru_cache(maxsize=16)
def _load(folder: str, modified: int) -> Index:
    return Index(Path(folder))


def load(folder: Path) -> Index | None:
    marker = folder / "labels.json"
    return _load(str(folder), marker.stat().st_mtime_ns) if marker.is_file() else None


class Selection(NamedTuple):
    filters: dict[str, str]
    year_from: int
    year_to: int
    count_by: str
    page: int

    @property
    def active(self) -> bool:
        return bool(self.filters or self.year_from or self.year_to)

    def query(self, **changes: Any) -> dict[str, Any]:
        """The address of this selection with some parts changed. None removes a part."""
        parts: dict[str, Any] = {**{f"f_{key}": value for key, value in self.filters.items()}, "from": self.year_from or None, "to": self.year_to or None, "by": self.count_by, "page": None}
        parts.update(changes)
        return {key: value for key, value in parts.items() if value not in (None, "")}


def read_selection(args: Mapping[str, str], index: Index) -> Selection:
    def number(name: str, low: int, high: int) -> int:
        text = str(args.get(name) or "").strip()
        return int(text) if text.isdigit() and len(text) < 8 and low <= int(text) <= high else 0

    filters = {}
    for field in index.fields:
        wanted = str(args.get(f"f_{field.key}") or "").strip()[:200]
        if wanted:
            # Typed text may differ in capitals from the label.
            exact = {label.casefold(): label for label in index.labels[field.key] if label}
            filters[field.key] = NOT_GIVEN if wanted.casefold() == NOT_GIVEN else exact.get(wanted.casefold(), wanted)
    keys = [field.key for field in index.fields]
    count_by = str(args.get("by") or "")
    default = next((key for key in ("host", "country") if key in keys and key not in filters), keys[0] if keys else "")
    return Selection(filters, number("from", 1800, 2100), number("to", 1800, 2100), count_by if count_by in keys + ["year"] else default, max(1, number("page", 1, 9_999_999)))


def matching(index: Index, selection: Selection) -> np.ndarray:
    mask = np.ones(index.total, dtype=bool)
    for key, value in selection.filters.items():
        code = 0 if value == NOT_GIVEN else index.labels[key].index(value) if value in index.labels[key] else -1
        mask &= index.codes[key] == code if code >= 0 else False
    if selection.year_from or selection.year_to:
        mask &= (index.year >= max(1, selection.year_from)) & (index.year <= (selection.year_to or 9999))
    return mask


def answer(index: Index, selection: Selection) -> dict[str, Any]:
    """Everything the page shows for a selection."""
    mask = matching(index, selection) if selection.active else None
    rows = np.arange(index.total) if mask is None else np.flatnonzero(mask)
    pages = max(1, -(-len(rows) // PAGE_SIZE))
    page = min(selection.page, pages)
    if selection.count_by == "year":
        years, numbers = np.unique(index.year if mask is None else index.year[mask], return_counts=True)
        counts = [(str(year), int(count)) for year, count in sorted(zip(years.tolist(), numbers.tolist()), reverse=True) if year] + [(NOT_GIVEN, int(count)) for year, count in zip(years, numbers) if not year]
    elif selection.count_by:
        counts = index.counts(selection.count_by, mask)
    else:
        counts = []
    shown = [int(row) for row in rows[(page - 1) * PAGE_SIZE : page * PAGE_SIZE]]
    return {
        "mask": mask, "matched": len(rows), "total": index.total, "page": page, "pages": pages, "counts": counts, "first": (page - 1) * PAGE_SIZE + 1 if len(rows) else 0, "last": (page - 1) * PAGE_SIZE + len(shown),
        "rows": [{"accession": index.accession[row].decode("ascii", "replace"), "year": int(index.year[row]) or "", **{field.key: index.label(field.key, row) for field in index.fields}} for row in shown],
    }


def _chosen_text(csv_path: Path, starts: np.ndarray, rows: np.ndarray) -> Iterator[str]:
    """The lines of the chosen rows, read from their places in the file. Neighbours are read together."""
    if not len(rows):
        return
    with csv_path.open("rb") as handle:
        for part in np.array_split(rows, max(1, len(rows) // 20_000)):
            first = np.flatnonzero(np.diff(part, prepend=-2) != 1)
            last = np.append(first[1:], len(part)) - 1
            pieces = []
            for low, high in zip(starts[part[first] + 1].tolist(), starts[part[last] + 2].tolist()):
                handle.seek(low)
                pieces.append(handle.read(high - low))
            yield b"".join(pieces).decode("utf-8")


def filtered_lines(csv_path: Path, mask: np.ndarray | None, columns: list[str] | None, starts: np.ndarray | None = None) -> Iterator[str]:
    """The report's table as text: only the chosen genomes and columns."""

    class Line:
        text = ""

        def write(self, text: str) -> None:
            self.text += text

    def rows() -> Iterator[list[str]]:
        if mask is None or starts is None:
            with csv_path.open(encoding="utf-8", newline="") as handle:
                reader = csv.reader(handle)
                next(reader)
                for number, row in enumerate(reader):
                    if mask is None or (number < len(mask) and mask[number]):
                        yield row
        else:
            for text in _chosen_text(csv_path, starts, np.flatnonzero(mask)):
                yield from csv.reader(io.StringIO(text, newline=""))

    with csv_path.open(encoding="utf-8", newline="") as handle:
        header = next(csv.reader(handle))
    places = [header.index(name) for name in columns if name in header] if columns is not None else list(range(len(header)))
    line = Line()
    writer = csv.writer(line, lineterminator="\n")
    writer.writerow([header[place] for place in places])
    for row in rows():
        writer.writerow([row[place] for place in places])
        if len(line.text) > 65536:
            yield line.text
            line.text = ""
    if line.text:
        yield line.text


NCBI_DOWNLOAD = "https://api.ncbi.nlm.nih.gov/datasets/v2/genome/accession/{}/download?include_annotation_type=GENOME_FASTA&filename={}"
GENOMES_PER_LINK = 100
MOST_LINKS = 10
# NCBI packs the letters of a genome into about 0.29 bytes each.
PACKED_SHARE = 0.29


def accession_lines(index: Index, mask: np.ndarray | None) -> Iterator[bytes]:
    """One accession per line, the form NCBI's program reads."""
    chosen = index.accession[:] if mask is None else index.accession[mask]
    for start in range(0, len(chosen), 50_000):
        yield b"\n".join(chosen[start:start + 50_000].tolist()) + b"\n"


def accessions(index: Index, mask: np.ndarray | None) -> list[str]:
    chosen = index.accession[:] if mask is None else index.accession[mask]
    return [value.decode("ascii", "replace") for value in chosen.tolist()]


def direct_downloads(index: Index, mask: np.ndarray | None, name: str) -> dict[str, Any]:
    """Links with which a browser gets the sequences from NCBI itself. More than a thousand genomes need NCBI's own program."""
    count = index.total if mask is None else int(mask.sum())
    size = 0
    if index.length is not None and count:
        size = int((index.length[:] if mask is None else index.length[mask]).sum(dtype=np.int64) * PACKED_SHARE)
    links = []
    if 0 < count <= GENOMES_PER_LINK * MOST_LINKS:
        chosen = accessions(index, mask)
        parts = [chosen[start:start + GENOMES_PER_LINK] for start in range(0, count, GENOMES_PER_LINK)]
        for number, part in enumerate(parts, 1):
            file_name = f"{name}_genomes{f'_part_{number}_of_{len(parts)}' if len(parts) > 1 else ''}.zip"
            links.append({"url": NCBI_DOWNLOAD.format(",".join(part), file_name), "first": (number - 1) * GENOMES_PER_LINK + 1, "last": (number - 1) * GENOMES_PER_LINK + len(part)})
    return {"count": count, "size": size, "links": links, "limit": GENOMES_PER_LINK * MOST_LINKS, "large": count > GENOMES_PER_LINK * MOST_LINKS}
