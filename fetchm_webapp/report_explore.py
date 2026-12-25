"""Filter, count and list the genomes of one report without reading its table again.

A report's table can hold 600,000 genomes and 600 MB. When the report is made, the
columns people filter by are stored as small numbered files: one number per genome
and one list of labels. A page then answers from those files in milliseconds.
"""

from __future__ import annotations

import csv
import io
import json
import mmap
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator, Mapping, NamedTuple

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
    place: str = "more"  # "main" filters are always in sight, "more" are folded, "linked" are reached from a chart or the counts.


FIELDS = [
    Field("species", "Taxonomy Species", "Species", "main"),
    Field("country", "Country", "Country", "main"),
    Field("host", "Host_SD", "Host", "main"),
    Field("category", "Source_Category_SD", "Source category", "main"),
    Field("source", "Isolation_Source_SD", "Isolation source", "main"),
    Field("sample", "Sample_Type_SD", "Sample type", "main"),
    Field("group", "Sample_Type_SD_Broad", "Sample group"),
    Field("disease", "Host_Disease_SD", "Host disease"),
    Field("serotype", "Serotype_SD", "Serotype"),
    Field("continent", "Continent", "Continent"),
    Field("place", "Location_Detail_SD", "State or city"),
    Field("genome_type", "Genome_Type_SD", "Genome type"),
    Field("level", "Assembly Level", "Assembly level"),
    Field("quality", "CheckM completeness", "Genome quality (CheckM)"),
    Field("ani", "ANI Check status", "Species name check (NCBI)"),
    Field("region", "Subcontinent", "Region", "linked"),
    Field("host_class", "Host_Class", "Host class", "linked"),
    Field("host_order", "Host_Order", "Host order", "linked"),
    Field("host_family", "Host_Family", "Host family", "linked"),
    Field("health", "Host_Health_State_SD", "Host health", "linked"),
    Field("site", "Isolation_Site_SD", "Isolation site", "linked"),
    Field("medium", "Environment_Medium_SD", "Environmental medium", "linked"),
    Field("local", "Environment_Local_Scale_SD", "Local environment", "linked"),
    Field("broad", "Environment_Broad_Scale_SD", "Broad environment", "linked"),
]
FIELD_BY_KEY = {field.key: field for field in FIELDS}
# The columns of the genome table on the page. Any other field joins them while it is filtered.
TABLE_FIELDS = {"species", "country", "host", "category", "source", "sample", "disease", "genome_type", "level"}
QUALITY_LABELS = ("High: 90% complete or more, contamination under 5%", "Medium: 50% complete or more, contamination under 10%", "Low: less complete or more contaminated")
CONTAMINATION_COLUMN = "CheckM contamination"
ID_COLUMNS = {"sample_id": "Assembly BioSample Accession", "project_id": "Assembly BioProject Accession"}
CONTAINS = "~"  # "~wastewater" stands for every label with this text.
WITHOUT = "!"  # "!Homo sapiens" leaves these genomes out.
EXACT = "="  # "=wound" is that label alone, as a bar of a chart counts it.
# In these fields people type a word. It stands for every label with that word, in every set of genomes alike:
# "wound" takes in "wound/lesion swab". Names of countries or species must not do this (Guinea, Equatorial Guinea).
WORD_FIELDS = {"source", "sample", "disease", "place"}
STRAIN_COLUMN, RELEASE_COLUMN, CONTIG_COLUMN = "Organism Infraspecific Names Strain", "Assembly Release Date", "Assembly Stats Number of Contigs"
MOST_VALUES = 50
_YEAR = re.compile(r"(?:19|20)\d{2}")


def _words(text: str) -> str:
    return " ".join(re.findall(r"[^\W_]+", re.sub(r"\bnon-", "non", text)))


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


def quality_labels(completeness: pd.Series, contamination: pd.Series) -> list[str]:
    complete, foreign = (pd.to_numeric(values, errors="coerce").to_numpy() for values in (completeness, contamination))
    known = ~(np.isnan(complete) | np.isnan(foreign))
    return np.select([~known, (complete >= 90) & (foreign < 5), (complete >= 50) & (foreign < 10)], ["", *QUALITY_LABELS[:2]], QUALITY_LABELS[2]).tolist()


def strain_text(strain: str, organism: str) -> bytes:
    """Strain name and the strain in the organism name, in small letters, for searching."""
    in_name = re.search(r"\bstr(?:\.|ain) (.+)$", organism)
    parts = [strain.strip()] + ([in_name[1].strip()] if in_name and in_name[1].strip() != strain.strip() else [])
    return re.sub(r"\s+", " ", " | ".join(part for part in parts if part.lower() not in MISSING)).lower().encode("utf-8", "replace")


def genome_numbers(accessions: np.ndarray) -> np.ndarray:
    """GCA_000006945.2 as 6945. GenBank and RefSeq copies of an assembly share this number."""
    return np.array([int(match[1]) if (match := re.match(rb"GC[AF]_(\d{1,9})", value)) else 0 for value in accessions.tolist()], dtype=np.uint32)


def build(csv_path: Path, folder: Path) -> None:
    """Write the numbered columns beside a report's table. The row order is that of the table."""
    with csv_path.open(encoding="utf-8", newline="") as handle:
        header = next(csv.reader(handle))
    fields = [field for field in FIELDS if field.column in header]
    fields = [field for field in fields if field.key != "quality" or CONTAMINATION_COLUMN in header]
    ids = {key: column for key, column in ID_COLUMNS.items() if column in header}
    wanted = {field.column for field in fields} | ({STRAIN_COLUMN, RELEASE_COLUMN, CONTIG_COLUMN, "Organism Name", "Assembly Accession", "Collection Date", LENGTH_COLUMN, CONTAMINATION_COLUMN, *ids.values()} & set(header))
    codes: dict[str, list[np.ndarray]] = {field.key: [] for field in fields}
    labels: dict[str, dict[str, int]] = {field.key: {"": 0} for field in fields}
    accessions: list[np.ndarray] = []
    years: list[np.ndarray] = []
    lengths: list[np.ndarray] = []
    others: dict[str, list[np.ndarray]] = {key: [] for key in ids}
    strains: list[bytes] = []
    releases: list[np.ndarray] = []
    contigs: list[np.ndarray] = []
    for chunk in pd.read_csv(csv_path, dtype=str, na_filter=False, usecols=lambda name: name in wanted, chunksize=CHUNK):
        for field in fields:
            texts = pd.Series(quality_labels(chunk[field.column], chunk[CONTAMINATION_COLUMN]), dtype=str) if field.key == "quality" else chunk[field.column].str.strip()
            numbers, values = pd.factorize(texts)
            known = labels[field.key]
            lookup = np.array([0 if str(value).lower() in MISSING else known.setdefault(str(value), len(known)) for value in values], dtype=np.int32)
            codes[field.key].append(lookup[numbers])
        accessions.append(np.array(chunk["Assembly Accession"].tolist() if "Assembly Accession" in chunk else [""] * len(chunk), dtype="S16"))
        for key, column in ids.items():
            others[key].append(np.array(chunk[column].str.strip().tolist(), dtype="S16"))
        if STRAIN_COLUMN in chunk:
            organisms = chunk["Organism Name"].tolist() if "Organism Name" in chunk else [""] * len(chunk)
            strains += [strain_text(strain, organism) for strain, organism in zip(chunk[STRAIN_COLUMN].tolist(), organisms)]
        if RELEASE_COLUMN in chunk:
            releases.append(pd.to_numeric(chunk[RELEASE_COLUMN].str.slice(0, 10).str.replace("-", ""), errors="coerce").fillna(0).to_numpy().astype(np.int32))
        if CONTIG_COLUMN in chunk:
            contigs.append(pd.to_numeric(chunk[CONTIG_COLUMN], errors="coerce").fillna(0).clip(0, 2_000_000_000).to_numpy().astype(np.int32))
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
    if accessions:
        np.save(folder / "number.npy", genome_numbers(np.concatenate(accessions)))
    if strains:
        (folder / "strain.txt").write_bytes(b"\n".join(strains) + b"\n")
        np.save(folder / "strain_starts.npy", np.cumsum([0] + [len(text) + 1 for text in strains[:-1]], dtype=np.int64))
    for name, parts in (("release", releases), ("contigs", contigs)):
        if parts:
            np.save(folder / f"{name}.npy", np.concatenate(parts))
    for key, parts in others.items():
        if parts:
            values = np.concatenate(parts)
            np.save(folder / f"{key}.npy", values)
            np.save(folder / f"{key}_order.npy", np.argsort(values, kind="stable").astype(np.int32))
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
        self.number = np.load(folder / "number.npy", mmap_mode="r") if (folder / "number.npy").is_file() else None
        self.ids = {key: (np.load(folder / f"{key}.npy", mmap_mode="r"), np.load(folder / f"{key}_order.npy", mmap_mode="r")) for key in ID_COLUMNS if (folder / f"{key}_order.npy").is_file()}
        self._exact: dict[str, dict[str, str]] = {}
        self._words: dict[str, list[tuple[str, str, str]]] = {}
        self.release, self.contigs = (np.load(folder / f"{name}.npy", mmap_mode="r") if (folder / f"{name}.npy").is_file() else None for name in ("release", "contigs"))
        self._strain_file = folder / "strain.txt" if (folder / "strain_starts.npy").is_file() else None
        self.strain_starts = np.load(folder / "strain_starts.npy", mmap_mode="r") if self._strain_file else None

    @property
    def has_strains(self) -> bool:
        return self._strain_file is not None

    @lru_cache(maxsize=4)
    def rows_with_strain(self, text: str) -> np.ndarray:
        """Genomes whose strain name holds every word of the text."""
        words = [word.encode() for word in text.lower().split()]
        if not words or self._strain_file is None:
            return np.zeros(0, dtype=np.int64)
        rows = None
        with self._strain_file.open("rb") as handle, mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ) as data:
            for word in words:
                places = np.fromiter((found.start() for found in re.finditer(re.escape(word), data)), dtype=np.int64)
                hits = np.unique(np.searchsorted(self.strain_starts, places, side="right") - 1)
                rows = hits if rows is None else np.intersect1d(rows, hits, assume_unique=True)
        return rows

    def exact(self, key: str) -> dict[str, str]:
        """Labels by their text in small letters."""
        if key not in self._exact:
            self._exact[key] = {label.casefold(): label for label in self.labels[key] if label}
        return self._exact[key]

    def containing(self, key: str, text: str) -> list[str]:
        words = text.casefold().split()
        joined = "".join(words)  # "waste water" also finds "wastewater".
        return [label for low, label in self.exact(key).items() if words and (all(word in low for word in words) or joined in low.replace(" ", ""))]

    def family(self, key: str, phrase: str) -> list[str]:
        """The labels that hold these whole words side by side, the label itself included."""
        if key not in self._words:
            # Remarks in brackets, such as "(clinical status not stated)", count only for text with brackets.
            self._words[key] = [(label, f" {_words(low)} ", f" {_words(re.sub(r'[(].*?[)]', ' ', low))} ") for low, label in self.exact(key).items()]
        words, whole = _words(phrase.casefold()), "(" in phrase
        return [label for label, text, short in self._words[key] if f" {words} " in (text if whole else short)] if words else []

    def codes_of(self, key: str, values: tuple[str, ...]) -> np.ndarray:
        """Which numbers of a field the chosen values stand for."""
        labels = self.labels[key]
        def named(items: Iterable[str]) -> np.ndarray:
            chosen = {label for value in items for label in self.labels_of(key, value)}
            return np.array([(NOT_GIVEN if not label else label) in chosen for label in labels], dtype=bool)

        kept = [value for value in values if not value.startswith(WITHOUT)]
        left_out = [value[1:] for value in values if value.startswith(WITHOUT)]
        return (named(kept) if kept else np.ones(len(labels), dtype=bool)) & ~named(left_out)

    def labels_of(self, key: str, value: str) -> list[str]:
        """The labels that one chosen value stands for."""
        if value.startswith(CONTAINS):
            return self.containing(key, value[1:])
        if value.startswith(EXACT):
            return [value[1:]]
        return self.family(key, value) if key in WORD_FIELDS and value != NOT_GIVEN else [value]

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
    filters: dict[str, tuple[str, ...]]
    year_from: int
    year_to: int
    count_by: str
    page: int
    take: int = 0
    per: str = ""
    list_id: str = ""
    listed: tuple[str, ...] = ()
    read_as: tuple[tuple[str, str, str], ...] = ()  # (field, typed word, label it stands for)
    strain: str = ""
    since: int = 0  # released on this day or later, as 20260131
    contigs: int = 0
    cross: str = ""  # a second field to count by

    @property
    def active(self) -> bool:
        return bool(self.filters or self.year_from or self.year_to or self.take or self.list_id or self.strain or self.since or self.contigs)

    def query(self, **changes: Any) -> dict[str, Any]:
        """The address of this selection with some parts changed. None removes a part."""
        parts: dict[str, Any] = {
            "list": self.list_id, **{f"f_{key}": list(values) for key, values in self.filters.items()}, "from": self.year_from or None, "to": self.year_to or None,
            "strain": self.strain, "since": f"{self.since // 10000}-{self.since // 100 % 100:02d}-{self.since % 100:02d}" if self.since else None, "contigs": self.contigs or None,
            "take": self.take or None, "per": self.per if self.take else None, "by": self.count_by, "with": self.cross, "page": None,
        }
        parts.update(changes)
        return {key: value for key, value in parts.items() if value not in (None, "", [])}


def _values(args: Mapping[str, Any], name: str) -> list[str]:
    found = args.getlist(name) if hasattr(args, "getlist") else args.get(name) or []
    return [str(value).strip()[:200] for value in ([found] if isinstance(found, str) else found) if str(value).strip()][:MOST_VALUES]


def read_selection(args: Mapping[str, Any], index: Index, list_id: str = "", listed: Iterable[str] = (), meaning: Callable[[str, str], str] | None = None, everything: Index | None = None) -> Selection:
    """The selection an address asks for. "meaning" turns everyday words into labels, such as "cow" into "Bos taurus".

    "everything" is the index of all genomes. A word is read by its labels too, so that it means the same in a small set.
    """
    def label_named(key: str, text: str) -> str:
        low = text.casefold()
        return index.exact(key).get(low) or (everything.exact(key).get(low, "") if everything is not None and key in everything.labels else "")

    def alone(key: str, label: str) -> bool:
        """Whether no other label has the words of this one, so that it needs no mark."""
        return key not in WORD_FIELDS or not any(other != label for source in (index, everything) if source is not None and key in source.labels for other in source.family(key, label))

    def number(name: str, low: int, high: int) -> int:
        text = str(args.get(name) or "").strip()
        return int(text) if text.isdigit() and len(text) < 8 and low <= int(text) <= high else 0

    filters = {}
    read_as = []
    for field in index.fields:
        chosen = []
        for wanted in _values(args, f"f_{field.key}"):
            sign = WITHOUT if wanted.startswith(WITHOUT) else ""
            wanted = wanted.removeprefix(sign).strip()
            if wanted.removeprefix(EXACT).strip().casefold() == NOT_GIVEN:
                wanted = NOT_GIVEN
            if wanted.casefold() == NOT_GIVEN:
                wanted = NOT_GIVEN
            elif wanted.startswith(EXACT):
                wanted = wanted[1:].strip()
                wanted = label_named(field.key, wanted) or wanted
                if not alone(field.key, wanted):
                    wanted = EXACT + wanted
            elif label := label_named(field.key, wanted):
                # Typed text may differ in capitals from the label.
                wanted = label
            elif field.key in WORD_FIELDS and not wanted.startswith(CONTAINS) and any(source.family(field.key, wanted) for source in (index, everything) if source is not None and field.key in source.labels):
                pass  # The word stands in some labels, and all of those are meant.
            elif meaning is not None and not wanted.startswith(CONTAINS):
                label = label_named(field.key, meaning(field.key, wanted))
                if label:
                    read_as.append((field.key, wanted, label))
                    wanted = label
            chosen.append(sign + wanted)
        if chosen:
            filters[field.key] = tuple(dict.fromkeys(chosen))
    keys = [field.key for field in index.fields]
    count_by = str(args.get("by") or "")
    default = next((key for key in ("host", "country") if key in keys and key not in filters), keys[0] if keys else "")
    per = str(args.get("per") or "")
    cross = str(args.get("with") or "")
    day = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", str(args.get("since") or "").strip())
    strain = re.sub(r"\s+", " ", str(args.get("strain") or "")).strip()[:100] if index.has_strains else ""
    return Selection(filters, number("from", 1800, 2100), number("to", 1800, 2100), count_by if count_by in keys + ["year"] else default, max(1, number("page", 1, 9_999_999)),
                     number("take", 1, 100_000), per if per in keys + ["year"] else "", list_id, tuple(listed), tuple(read_as),
                     strain if len(strain) > 1 else "", int("".join(day.groups())) if day and index.release is not None else 0, number("contigs", 1, 9_999_999) if index.contigs is not None else 0,
                     cross if cross in keys + ["year"] and cross != count_by else "")


def rows_of_list(index: Index, listed: Iterable[str]) -> tuple[np.ndarray, list[str]]:
    """Rows of the genomes a list names by assembly, BioSample or BioProject, and the entries that name none.

    The version after the dot and the GenBank or RefSeq prefix do not matter, because a list can be older than our data.
    """
    listed = list(listed)
    rows: list[np.ndarray] = []
    missing = []
    numbers = {entry: int(match[1]) for entry in listed if (match := re.fullmatch(r"GC[AF]_(\d{9})(?:\.\d+)?", entry))}
    if numbers:
        have = index.number[:] if index.number is not None else genome_numbers(index.accession[:])
        found = np.flatnonzero(np.isin(have, np.fromiter(numbers.values(), dtype=np.uint32)))
        rows.append(found)
        present = set(have[found].tolist())
        missing += [entry for entry, number in numbers.items() if number not in present]
    for entry in listed:
        if entry in numbers:
            continue
        key = "project_id" if entry.startswith("PRJ") else "sample_id"
        if key not in index.ids:
            missing.append(entry)
            continue
        values, order = index.ids[key]
        code = np.bytes_(entry.encode("ascii", "replace")[:16])
        low, high = (int(np.searchsorted(values, code, side=side, sorter=order)) for side in ("left", "right"))
        if low == high:
            missing.append(entry)
        else:
            rows.append(order[low:high])
    return np.unique(np.concatenate(rows)) if rows else np.zeros(0, dtype=np.int64), missing


def _smaller(index: Index, rows: np.ndarray, take: int, per: str) -> np.ndarray:
    """A random part of the rows, the same at every visit: up to "take" in all, or up to "take" of each value of a field."""
    numbers = (index.number[rows] if index.number is not None else genome_numbers(index.accession[rows])).astype(np.uint64)
    lot = (numbers * np.uint64(2654435761) + np.uint64(97)) % np.uint64(1 << 32) * np.uint64(40503) % np.uint64(1000003)
    if not per:
        return np.sort(rows[np.argsort(lot, kind="stable")[:take]])
    groups = (index.year if per == "year" else index.codes[per])[rows].astype(np.int64)
    order = np.lexsort((lot, groups))
    first = np.flatnonzero(np.diff(groups[order], prepend=-1))
    place = np.arange(len(order)) - np.repeat(first, np.diff(np.append(first, len(order))))
    return np.sort(rows[order[place < take]])


def matching(index: Index, selection: Selection, *, whole: bool = False) -> np.ndarray:
    """Which genomes the selection holds. With "whole", before a smaller set is drawn from them."""
    if selection.list_id:
        mask = np.zeros(index.total, dtype=bool)
        mask[rows_of_list(index, selection.listed)[0]] = True
    else:
        mask = np.ones(index.total, dtype=bool)
    for key, values in selection.filters.items():
        chosen = index.codes_of(key, values)
        mask &= chosen[index.codes[key]] if chosen.any() else False
    if selection.year_from or selection.year_to:
        mask &= (index.year >= max(1, selection.year_from)) & (index.year <= (selection.year_to or 9999))
    if selection.strain:
        named = np.zeros(index.total, dtype=bool)
        named[index.rows_with_strain(selection.strain)] = True
        mask &= named
    if selection.since:
        mask &= index.release >= selection.since
    if selection.contigs:
        mask &= (index.contigs > 0) & (index.contigs <= selection.contigs)
    if selection.take and not whole:
        rows = _smaller(index, np.flatnonzero(mask), selection.take, selection.per)
        mask = np.zeros(index.total, dtype=bool)
        mask[rows] = True
    return mask


def taken_in(index: Index, selection: Selection, mask: np.ndarray) -> list[dict[str, Any]]:
    """For a word that stands for other labels than itself: which ones the chosen genomes have, most common first."""
    found = []
    for key, values in selection.filters.items():
        for value in values:
            if key not in WORD_FIELDS or value == NOT_GIVEN or value.startswith((CONTAINS, EXACT, WITHOUT)):
                continue
            family = set(index.family(key, value))
            labels = [item for item in index.counts(key, mask) if item[0] in family]
            inside = len(set(index.containing(key, value)) - family)  # "water" is also inside "wastewater".
            if labels and [label for label, _ in labels] != [value] or family and inside:
                found.append({"key": key, "text": value, "labels": labels, "inside": inside})
    return found


def suggestions(index: Index, selection: Selection) -> list[dict[str, Any]]:
    """For typed text that is no label: the labels that hold it, most common first."""
    found = []
    for key, values in selection.filters.items():
        for value in values:
            value = value.removeprefix(WITHOUT)
            if value == NOT_GIVEN or value.startswith((CONTAINS, EXACT)) or value.casefold() in index.exact(key) or (key in WORD_FIELDS and index.family(key, value)):
                continue
            labels = set(index.containing(key, value))
            counts = [item for item in index.counts(key) if item[0] in labels] if labels else []
            found.append({"key": key, "text": value, "labels": counts, "genomes": sum(count for _, count in counts)})
    return found


def _column(index: Index, key: str, mask: np.ndarray | None) -> tuple[np.ndarray, list[str]]:
    """The codes of a field for the chosen genomes, and what each code means. Code 0 is "not given"."""
    if key == "year":
        years = np.asarray(index.year if mask is None else index.year[mask]).astype(np.int64)
        return years, [NOT_GIVEN] + [str(year) for year in range(1, int(years.max(initial=0)) + 1)]
    return np.asarray(index.codes[key] if mask is None else index.codes[key][mask]).astype(np.int64), [NOT_GIVEN, *index.labels[key][1:]]


def cross_counts(index: Index, mask: np.ndarray | None, first: str, second: str) -> tuple[list[str], list[str], np.ndarray]:
    """Genomes by two fields at once: row labels, column labels (most common first, "not given" last) and the counts."""
    (a, rows), (b, columns) = _column(index, first, mask), _column(index, second, mask)
    pairs, numbers = np.unique(a * len(columns) + b, return_counts=True)
    used_a, used_b = np.unique(pairs // len(columns)), np.unique(pairs % len(columns))
    table = np.zeros((len(used_a), len(used_b)), dtype=np.int64)
    table[np.searchsorted(used_a, pairs // len(columns)), np.searchsorted(used_b, pairs % len(columns))] = numbers

    def order(used: np.ndarray, sums: np.ndarray, key: str) -> np.ndarray:
        return np.lexsort((-used if key == "year" else -sums, used == 0))

    by_row, by_column = order(used_a, table.sum(axis=1), first), order(used_b, table.sum(axis=0), second)
    return [rows[code] for code in used_a[by_row]], [columns[code] for code in used_b[by_column]], table[by_row][:, by_column]


def answer(index: Index, selection: Selection) -> dict[str, Any]:
    """Everything the page shows for a selection."""
    mask = matching(index, selection) if selection.active else None
    before = int(matching(index, selection, whole=True).sum()) if selection.take else 0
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
        "mask": mask, "before": before, "matched": len(rows), "total": index.total, "page": page, "pages": pages, "counts": counts, "first": (page - 1) * PAGE_SIZE + 1 if len(rows) else 0, "last": (page - 1) * PAGE_SIZE + len(shown),
        "rows": [{"accession": index.accession[row].decode("ascii", "replace"), "year": int(index.year[row]) or "", **{field.key: index.label(field.key, row) for field in index.fields}} for row in shown],
    }


def _chosen_text(csv_path: Path, starts: np.ndarray, rows: np.ndarray) -> Iterator[str]:
    """The lines of the chosen rows, read from their places in the file. Neighbours are read together."""
    if not len(rows):
        return
    with csv_path.open("rb") as handle:
        for part in np.array_split(rows, max(1, len(rows) // 2_000)):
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
