"""The short written summary at the top of a report: one plain sentence per question."""

from __future__ import annotations

from typing import Any

import pandas as pd

from report_charts import usable


def _listed(items: list[str]) -> str:
    return items[0] if len(items) == 1 else ", ".join(items[:-1]) + " and " + items[-1]


def _leading(frame: pd.DataFrame, field: str, limit: int = 3) -> tuple[list[tuple[str, int]], int]:
    if field not in frame.columns:
        return [], 0
    counts = usable(frame[field]).value_counts()
    # "Host type not stated" is counted as known only in part, so it is no answer to "most common".
    clear = [(str(label), int(count)) for label, count in counts.items() if "not stated" not in str(label)]
    return (clear or [(str(label), int(count)) for label, count in counts.items()])[:limit], int(counts.sum())


def _length(value: float) -> str:
    return f"{value / 1_000_000:.2f} Mbp" if value >= 1_000_000 else f"{value / 1_000:,.0f} kbp"


def build_key_facts(frame: pd.DataFrame, rank: str, *, country: str = "") -> list[dict[str, str]]:
    """Each fact names its section, so the page can link to the charts behind it."""
    total = len(frame)
    if not total:
        return []

    def share(count: int, of: int = total) -> str:
        return f"{100 * count / of:.1f}%"

    def named(items: list[tuple[str, int]]) -> str:
        return _listed([f"{label} ({count:,}, {share(count)})" for label, count in items])

    facts: list[dict[str, str]] = []

    def add(label: str, text: str, section: str) -> None:
        facts.append({"label": label, "text": text, "section": section})

    if rank != "species":
        species, labelled = _leading(frame, "Taxonomy Species")
        if species:
            from app import is_named_species
            labels = usable(frame["Taxonomy Species"]).unique()
            distinct = sum(map(is_named_species, labels))
            add("Species", f"{distinct:,} named species and {len(labels) - distinct:,} working names. Most common: {named(species)}.", "species_diversity")
    if not country:
        countries, known = _leading(frame, "Country")
        add("Place", f"{known:,} genomes ({share(known)}) name a country. Most common: {named(countries)}." if countries else "No genome names a country.", "geography")
    if "Collection Date" in frame.columns:
        years = pd.to_numeric(frame["Collection Date"].astype(str).str.extract(r"((?:19|20)\d{2})")[0], errors="coerce").dropna().astype(int)
        if len(years):
            span = f"in {years.min()}" if years.min() == years.max() else f"from {years.min()} to {years.max()}"
            middle = f" Half of them are from {int(years.median())} or later." if years.min() != years.max() else ""
            add("Time", f"{len(years):,} genomes ({share(len(years))}) have a collection year, {span}.{middle}", "temporal")
        else:
            add("Time", "No genome has a collection year.", "temporal")
    hosts, known = _leading(frame, "Host_SD")
    add("Host", f"{known:,} genomes ({share(known)}) have a host. Most common: {named(hosts)}." if hosts else "No genome has a recognised host.", "host")
    sources, known = _leading(frame, "Source_Category_SD")
    if sources:
        add("Source", f"Broad source is known for {known:,} genomes ({share(known)}). Most common: {named(sources)}.", "environment")
    samples, known = _leading(frame, "Sample_Type_SD")
    if samples:
        add("Sample", f"{known:,} genomes ({share(known)}) name what was sampled. Most common: {named(samples)}.", "environment")
    diseases, known = _leading(frame, "Host_Disease_SD")
    if diseases:
        add("Disease", f"{known:,} genomes ({share(known)}) name a host disease. Most common: {named(diseases)}.", "host")
    kinds, known = _leading(frame, "Genome_Type_SD", 4)
    if kinds:
        add("Genome type", f"{known:,} genomes ({share(known)}) have a stated type: {_listed([f'{label} ({count:,})' for label, count in kinds])}.", "quality")
    lengths = pd.to_numeric(frame.get("Assembly Stats Total Sequence Length", pd.Series(dtype=str)), errors="coerce").dropna()
    if len(lengths):
        add("Genome size", f"The median assembly is {_length(float(lengths.median()))} long. The middle half lies between {_length(float(lengths.quantile(0.25)))} and {_length(float(lengths.quantile(0.75)))}.", "genomic")
    complete = pd.to_numeric(frame.get("CheckM completeness", pd.Series(dtype=str)), errors="coerce").dropna()
    if len(complete):
        add("Quality", f"NCBI reports CheckM completeness for {len(complete):,} genomes ({share(len(complete))}). Their median is {complete.median():.1f}%.", "quality")
    return facts
