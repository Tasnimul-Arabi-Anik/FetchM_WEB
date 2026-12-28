"""The submitted details of one genome, read from its NCBI record.

Submitters use many names for one thing ("geo_loc_name", "geographic location
(country and/or sea)"). COLUMNS lists the names behind each column. The first
name with a real value wins; nothing is translated here, so the text stays as
submitted. Columns that start with "Submitted" keep text that a later step
shortens (location, date) or that says where a sample came from in other words.

Both the full re-standardization and the two-week refresh build rows with this
module, so a genome gets the same details whichever way it arrives.
"""

from __future__ import annotations

import csv
import datetime
import json
import re
import sqlite3
import zlib
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Mapping

from submitted_evidence import _MATERIAL, is_laboratory_form

COLUMNS: dict[str, tuple[str, ...]] = {
    # The laboratory host and the organism's own common name are not the host.
    "Host": ("host", "specific_host", "nat_host", "host_scientific_name", "host_common_name", "host_taxon_name", "host_organism", "host_species"),
    "Isolation Source": (
        "isolation_source", "isolation_source_host_associated", "isolation_source_non_host_associated", "isolate_souce", "isolation_site", "source_name", "sample_source", "sourcesite",
    ),
    "Geographic Location": (
        "geo_loc_name", "geographic_location_country_and_or_sea", "geographic_location_country_and_or_sea_region", "geographic_location", "geo_location",
        "sourcecountrystate", "country", "sourcecountry",
    ),
    "Collection Date": (
        "collection_date", "collection_timestamp", "colection_date", "sampling_event_date_time_start", "specimen_collection_date", "date_host_collection",
        "isolation_date", "isolatdate", "year_of_isolation", "harvest_date", "year",
    ),
    "Host Disease": ("host_disease", "disease", "diseases", "study_disease", "diagnosis", "clinical_diagnosis", "patient_disease", "final_diagnosis", "clinical_manifestation"),
    "Host Health State": ("host_health_state", "health_state", "host_health_status", "host_status", "host_disease_status", "host_health"),
    "Sample Type": ("sample_type",),
    "Isolation Site": (
        "isolation_site", "body_site", "body_sample_site", "host_body_site", "host_tissue_sampled", "tissue", "tissue_type", "organism_part", "host_body_habitat",
        "plant_body_site", "host_body_product",
    ),
    "Environment (Broad Scale)": ("env_broad_scale", "broad_scale_environmental_context", "environment_biome", "env_biome", "biome", "metagenome_source",
                                  "metagenomic_source", "environment", "habitat"),
    "Environment (Local Scale)": (
        "env_local_scale", "local_environmental_context", "local_scale_environmental_context", "environment_feature", "env_feature", "coll_site_geo_feat",
    ),
    "Environment Medium": ("env_medium", "environmental_medium", "environment_material", "env_material"),
    "Submitted Source Type": ("source_type", "confirmed_source_type", "isolation_type"),
    "Submitted IFSAC Category": ("ifsac_category",),
    "Submitted Attribute Package": ("attribute_package", "package", "ncbi_sample_category", "specimen_category"),
    "Submitted Metagenome Source": ("metagenome_source", "metagenomic_source"),
    "Submitted Ontology Term": ("ontological_term",),
    "Submitted Habitat": ("habitat", "environment"),
    "Submitted Food Product": ("food_product_type", "food_type_processed", "food_source", "product_description", "commodity_species"),
    "Submitted Animal Environment": ("animal_env",),
    "Submitted Purpose of Sampling": ("purpose_of_sampling",),
    "Submitted Food Origin": ("food_origin",),
    "Submitted Host Description": ("host_description",),
    "Submitted Host Age": ("host_age",),
    "Submitted Host Sex": ("host_sex",),
    "Submitted Latitude Longitude": ("lat_lon",),
    "Submitted Checklist": ("ena_checklist",),
    "Submitted Serotype": ("serovar", "serotype", "submitted_serotype", "serogroup"),
}
EARLIER_HOST = "Host Earlier Name"
EARLIER_FIELDS = "Fields From Earlier Record"
# Fields that name the specimen in some records and something else in others, so only a specimen or a food counts.
SPECIMEN_FIELDS = ("specimen", "source", "source_site", "type_of_sample", "host_sample", "samp_source_mat_cat", "samp_mat_type", "bio_material", "isolation_source_category")
_SPECIMEN = re.compile(r"\bclinical (?:material|sample|specimen)\b|\bcentral nervous system\b|\binternal organs\b|\b(?:meat|milk|soil|sediment|sewage|sludge|drain water|wound|pus|swabs?|csf|urine|blood|stool|fa?eces|sputum|farm|slaughterhouse)\b")
# How a study describes the person: screened for carriage, or ill.
_SAMPLE_ORIGIN = {"colonization": "colonization", "colonisation": "colonization", "screening": "screening", "infection": "infection"}
KEPT_IN_FULL = {"Submitted Geographic Location": "Geographic Location", "Submitted Collection Date": "Collection Date"}
SUBMITTED_COLUMNS = tuple(dict.fromkeys((
    *COLUMNS, *KEPT_IN_FULL, "Submitted Package", "BioSample Accession", "BioSample Title", "BioSample Description",
)))

_MISSING = re.compile(
    r"^(?:|missing\b.*|not?[ _-]*(?:applicable|appicable|collecte?d?|provided|available|determined|known|recorded|reported|specified|given|stated)\b.*|"
    r"unknown|unkown|unspecified|undetermined|n\.?/?a\.?|nd|none|null|nan|other|-+|\.+|\?+|absent|empty|tbd|restricted(?: access)?|please select|to be reported.*)$",
    re.I,
)


_CODE = re.compile(r"(ENVO|UBERON|FOODON|PO)\s*[:_ ]\s*_?(\d{5,8})", re.I)
_CODED_COLUMNS = ("Isolation Source", "Isolation Site", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium")


@lru_cache(maxsize=1)
def ontology_names() -> dict[str, str]:
    path = Path(__file__).with_name("standardization") / "ontology_code_names.csv"
    if not path.exists():
        return {}
    with path.open(encoding="utf-8", newline="") as handle:
        return {row["code"]: row["name"] for row in csv.DictReader(handle)}


def name_codes(text: str) -> str:
    """"ENVO:00002003" becomes "fecal material [ENVO:00002003]"; text that already has words is not touched."""
    parts = []
    for part in re.split(r"\s*[|;]\s*", text):
        match = _CODE.search(part)
        code = part.strip() if re.fullmatch(r"\s*0\d{7}\s*", part) else match[2] if match and len(re.sub(r"[^a-z]", "", _CODE.sub("", part).lower())) < 3 else ""
        prefix = match[1].upper() if match else "ENVO"
        full = f"{prefix}:{int(code):0{8 if prefix in {'ENVO', 'FOODON'} else 7}d}" if code else ""
        parts.append(f"{ontology_names()[full]} [{full}]" if full in ontology_names() else part.strip())
    return " | ".join(parts) if any("[" in part for part in parts) and parts != [text] else text


def excel_serial_year(date: str) -> str:
    """A year typed in a date cell of a spreadsheet: 2022 is day 2,022 of the calendar, shown as 1905-07-14."""
    match = re.match(r"(190[45])-(\d{2})-(\d{2})(?:$|T)", date)
    try:
        day = (datetime.date(*map(int, match.groups())) - datetime.date(1899, 12, 30)).days if match else 0
    except ValueError:
        day = 0
    return str(day) if 1950 <= day <= 2030 else ""


def attribute_key(name: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(name or "").lower()).strip("_")


def is_missing(value: Any) -> bool:
    return value is None or bool(_MISSING.match(re.sub(r"\s+", " ", str(value)).strip()))


def submitted_details(biosample: Mapping[str, Any]) -> dict[str, str]:
    """Columns with a real submitted value for one BioSample of an NCBI genome report."""
    attributes: dict[str, str] = {}
    for item in biosample.get("attributes") or []:
        if isinstance(item, Mapping) and not is_missing(item.get("value")):
            attributes.setdefault(attribute_key(item.get("name")), re.sub(r"\s+", " ", str(item["value"])).strip())
    # NCBI repeats the most used attributes next to the list; some reports carry only those.
    for names in COLUMNS.values():
        for name in names:
            if name != "package" and isinstance(biosample.get(name), str) and not is_missing(biosample[name]):
                attributes.setdefault(name, re.sub(r"\s+", " ", biosample[name]).strip())
    details = {}
    for column, names in COLUMNS.items():
        value = next((attributes[name] for name in names if name in attributes), "")
        if value:
            details[column] = value
    if "Isolation Source" not in details:
        for name in SPECIMEN_FIELDS:
            # "Source" can also name the laboratory that sent the strain.
            text = attributes.get(name, "").lower().replace("_", " ")
            if len(text) < 80 and not (name.startswith("samp_") and re.fullmatch(r"(?:environmental |food )?(?:swabs?|specimens?|samples?|swab specimens?)", text)) and (_MATERIAL.search(text) or (name != "source" and _SPECIMEN.search(text))):
                details["Isolation Source"] = attributes[name]
                break
    if "Host Health State" not in details:
        origin = next((_SAMPLE_ORIGIN[text] for name in ("sample_origin", "specimen_class") if (text := attributes.get(name, "").lower()) in _SAMPLE_ORIGIN), "")
        if origin:
            details["Host Health State"] = origin
    latitude, longitude = (attributes.get(f"geographic_location_{part}", attributes.get(part, "")) for part in ("latitude", "longitude"))
    if latitude and longitude:
        details.setdefault("Submitted Latitude Longitude", f"{latitude} {longitude}")
    region = attributes.get("geographic_location_region_and_locality", "")
    if region and ":" not in details.get("Geographic Location", ":"):
        details["Geographic Location"] += f": {region}"
    for column, source in KEPT_IN_FULL.items():
        if source in details:
            details[column] = details[source]
    for column in _CODED_COLUMNS:
        if column in details:
            details[column] = name_codes(details[column])
    year = excel_serial_year(details.get("Collection Date", ""))
    if year:
        details["Collection Date"] = year
    package = str(biosample.get("package") or "").strip()
    if package and not package.startswith("Generic"):
        details["Submitted Package"] = package
    description = biosample.get("description") or {}
    if isinstance(description, Mapping):
        if not is_missing(description.get("title")):
            details["BioSample Title"] = str(description["title"]).strip()
        text = description.get("comment") if not is_missing(description.get("comment")) else description.get("title")
        if not is_missing(text):
            details["BioSample Description"] = str(text).strip()
    accession = str(biosample.get("accession") or "").strip()
    if accession:
        details["BioSample Accession"] = accession
    return details


def carries_other_sample(row: Mapping[str, Any]) -> bool:
    """True when the stored details were looked up under another BioSample than the genome's own.

    Older lookups read SAMD00153897 and some SAMEA numbers as SAMN00153897, an unrelated sample.
    """
    own, used = (str(row.get(column) or "").strip() for column in ("Assembly BioSample Accession", "BioSample Accession"))
    return bool(own and used and own != used)


_KEPT_FROM_EARLIER_RECORD = ("Host", "Isolation Source", "Geographic Location", "Collection Date", "Host Disease")


def _earlier_value(row: Mapping[str, Any], column: str, details: Mapping[str, str]) -> bool:
    """True for a real value of the same sample that its present NCBI record no longer shows."""
    value = row.get(column)
    if is_missing(value):
        return False
    text = attribute_key(value)
    if column == "Host":
        return bool(row.get("Host_TaxID")) and value != row.get("BioSample LAB Host")
    if column == "Isolation Source":
        # Older copies filled this column from other fields, which now have columns of their own.
        return bool(_MATERIAL.search(str(value).lower()) or text in {"clinical_specimen", "clinical_sample"}) and not is_laboratory_form(value) and all(text not in attribute_key(other) for other in details.values())
    return column != "Host Disease" or not row.get("BioSample Ifsac Category")


def shares_no_evidence(row: Mapping[str, Any], details: Mapping[str, str]) -> bool:
    """True when nothing shows that the earlier copy of a SAMD or SAMEA sample described this sample.

    The first copies did not note which sample they were looked up under, and the same digits as SAMN belong to another one.
    """
    if not str(row.get("Assembly BioSample Accession") or "").startswith(("SAMD", "SAMEA")):
        return False
    if is_missing(row.get("BioSample Accession")):
        return True
    old, new = ([attribute_key(record.get(column)) if not is_missing(record.get(column)) else "" for column in ("Host", "Isolation Source")]
                + [str(record.get("Collection Date") or "")[:4]] for record in (row, details))
    pairs = [(a, b) for a, b in zip(old, new) if a and b]
    return bool(pairs) and all(a != b for a, b in pairs)


def rebuild_row(row: Mapping[str, Any], details: Mapping[str, str] | None, *, assembly_columns: Iterable[str]) -> dict[str, Any]:
    """The assembly facts of a stored row with the submitted details of its own NCBI record."""
    if details is None and not carries_other_sample(row):
        return dict(row)
    rebuilt = {column: row.get(column) for column in assembly_columns}
    rebuilt.update(details or {})
    earlier = row.get(EARLIER_HOST) or row.get("Host")
    if details and details.get("Host") and earlier and earlier != details["Host"] and row.get("Host_TaxID") and not carries_other_sample(row):
        # NCBI renames host species faster than the local taxonomy file learns the names.
        rebuilt[EARLIER_HOST] = earlier
    if details and not carries_other_sample(row) and not shares_no_evidence(row, details):
        kept = [column for column in _KEPT_FROM_EARLIER_RECORD if column not in details and _earlier_value(row, column, details)]
        rebuilt.update({column: row[column] for column in kept})
        rebuilt[EARLIER_FIELDS] = ", ".join(kept)
    if "Submitted Serotype" not in (details or {}) and not is_missing(row.get("Submitted Serotype")) and not carries_other_sample(row):
        # Files of submitted details made before 25 December 2026 do not hold the serotype.
        rebuilt["Submitted Serotype"] = row["Submitted Serotype"]
    if details and details.get("BioSample Accession"):
        rebuilt["Assembly BioSample Accession"] = details["BioSample Accession"]
    return rebuilt


class RecordStore:
    """Submitted details by assembly accession, in one SQLite file."""

    def __init__(self, path: str | Path, *, create: bool = False) -> None:
        self.path = Path(path)
        if not create and not self.path.exists():
            raise FileNotFoundError(f"No submitted-record file at {self.path}")
        self.db = sqlite3.connect(self.path if create else f"file:{self.path}?mode=ro", uri=not create)
        if create:
            self.db.execute("PRAGMA journal_mode=OFF")
            self.db.execute("PRAGMA synchronous=OFF")
            self.db.execute("CREATE TABLE IF NOT EXISTS submitted (accession TEXT PRIMARY KEY, details BLOB NOT NULL) WITHOUT ROWID")

    def add(self, records: Iterable[tuple[str, Mapping[str, str]]]) -> None:
        self.db.executemany(
            "INSERT OR REPLACE INTO submitted VALUES (?, ?)",
            ((accession, zlib.compress(json.dumps(details, ensure_ascii=False, sort_keys=True).encode(), 3)) for accession, details in records),
        )
        self.db.commit()

    def get(self, accessions: list[str]) -> dict[str, dict[str, str]]:
        found = {}
        for start in range(0, len(accessions), 900):
            part = accessions[start:start + 900]
            query = f"SELECT accession, details FROM submitted WHERE accession IN ({','.join('?' * len(part))})"
            found.update((accession, json.loads(zlib.decompress(details))) for accession, details in self.db.execute(query, part))
        return found

    def count(self) -> int:
        return int(self.db.execute("SELECT count(*) FROM submitted").fetchone()[0])


# --- Location detail and full date ------------------------------------------------------------

_STATES = dict(pair.split("=") for pair in (
    "AL=Alabama AK=Alaska AZ=Arizona AR=Arkansas CA=California CO=Colorado CT=Connecticut DE=Delaware FL=Florida GA=Georgia HI=Hawaii ID=Idaho IL=Illinois IN=Indiana "
    "IA=Iowa KS=Kansas KY=Kentucky LA=Louisiana ME=Maine MD=Maryland MA=Massachusetts MI=Michigan MN=Minnesota MS=Mississippi MO=Missouri MT=Montana NE=Nebraska "
    "NV=Nevada NH=New_Hampshire NJ=New_Jersey NM=New_Mexico NY=New_York NC=North_Carolina ND=North_Dakota OH=Ohio OK=Oklahoma OR=Oregon PA=Pennsylvania "
    "RI=Rhode_Island SC=South_Carolina SD=South_Dakota TN=Tennessee TX=Texas UT=Utah VT=Vermont VA=Virginia WA=Washington WV=West_Virginia WI=Wisconsin "
    "WY=Wyoming DC=District_of_Columbia PR=Puerto_Rico"
).split())
_STATES = {code: name.replace("_", " ") for code, name in _STATES.items()}
_MONTHS = {name: number for number, names in enumerate((
    "jan january", "feb february", "mar march", "apr april", "may", "jun june", "jul july", "aug august", "sep sept september", "oct october", "nov november", "dec december",
), 1) for name in names.split()}


def location_detail(location: Any, country: Any) -> str:
    """The part of a location below the country: "USA:CA" gives "California"."""
    text = re.sub(r"\s+", " ", str(location or "")).strip()
    if ":" not in text:
        return ""
    parts = [part.strip() for part in re.split(r"\s*[,:;]\s*", text.split(":", 1)[1])]
    same = {str(country or "").lower(), text.split(":", 1)[0].strip().lower()}
    parts = [part for part in parts if not is_missing(part) and part.lower() not in same]
    if country == "United States":
        parts = [_STATES.get(part.rstrip("."), part) for part in parts]
    return ", ".join(dict.fromkeys(parts))


def _date_parts(text: str) -> tuple[int, ...]:
    text = re.sub(r"T\d{2}(?::?\d{2}.*)?Z?$|\s+\d{1,2}:\d{2}.*$", "", text.strip())
    if match := re.fullmatch(r"(\d{4})(?:[-/.](\d{1,2})(?:[-/.](\d{1,2}))?)?", text):
        parts = [int(part) for part in match.groups() if part]
    elif match := re.fullmatch(r"(?:(\d{1,2})(?:st|nd|rd|th)?[-\s/.,]*)?([A-Za-z]{3,9})\.?[-\s/.,]*(\d{4})", text):
        month = _MONTHS.get(match[2].lower(), 0)
        parts = [int(match[3]), month] + ([int(match[1])] if match[1] else []) if month else []
    elif match := re.fullmatch(r"([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})", text):
        month = _MONTHS.get(match[1].lower(), 0)
        parts = [int(match[3]), month, int(match[2])] if month else []
    elif match := re.fullmatch(r"(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})", text):
        # 03/04/2015 is March or April, so only the year is certain.
        first, second, year = map(int, match.groups())
        parts = [year, second, first] if first > 12 else [year, first, second] if second > 12 else [year]
    else:
        parts = []
    if len(parts) > 1 and not 1 <= parts[1] <= 12:
        parts = parts[:1]
    if len(parts) > 2 and not 1 <= parts[2] <= 31:
        parts = parts[:2]
    return tuple(parts)


# "1900/2015" says only that the sample is older than 2015, so it has no collection year.
LONGEST_YEAR_RANGE = 5


def year_range(value: Any) -> tuple[int, int] | None:
    """First and last year of a date given as a range over more than one year."""
    match = re.fullmatch(r"\s*(\d{4})(?:-\d{1,2}){0,2}(?:T[\d:.]+Z?)?\s*/\s*(\d{4})(?:-\d{1,2}){0,2}(?:T[\d:.]+Z?)?\s*", str(value or ""))
    if not match:
        return None
    first, last = sorted(map(int, match.groups()))
    return (first, last) if first != last else None


def too_long_a_range(value: Any) -> bool:
    years = year_range(value)
    return years is not None and years[1] - years[0] > LONGEST_YEAR_RANGE


def full_date(value: Any, year: Any) -> tuple[str, str]:
    """The date as precisely as it was submitted, and "day", "month", "year" or "range"."""
    if years := year_range(value):
        return f"{years[0]}/{years[1]}", "range"
    if not re.fullmatch(r"\d{4}", str(year or "")):
        return "", ""
    ends = [_date_parts(part) for part in str(value or "").split("/")] if re.match(r"\d{4}[-\d]*/\d{4}-", str(value or "")) else [_date_parts(str(value or ""))]
    parts = ends[0]
    for other in ends[1:]:
        # A range is only as precise as what both ends share.
        shared = 0
        while shared < min(len(parts), len(other)) and parts[shared] == other[shared]:
            shared += 1
        parts = parts[:shared]
    if not parts or parts[0] != int(year):
        return str(year), "year"
    return "-".join(f"{part:02d}" for part in parts), ("year", "month", "day")[len(parts) - 1]
