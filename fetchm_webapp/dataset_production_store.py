"""PostgreSQL storage for canonical bacterial inventory and release accounting."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import subprocess
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterable, Iterator

import taxonomy_files
from domain_profiles import domain_profile, hidden_domain_store_configs

try:
    import psycopg
    from psycopg.types.json import Jsonb
except ImportError:  # Runtime dependency is installed in the application image.
    psycopg = None
    Jsonb = None

DATASET_DATABASE_URL_ENV = "FETCHM_WEBAPP_DATASET_DATABASE_URL"
CANONICAL_SOURCE_DATABASE = "genbank"
CANONICAL_ACCESSION_NAMESPACE = "GCA"
BACTERIA_TAXON_ID = domain_profile("bacteria").root_taxon_id
ARCHAEA_TAXON_ID = domain_profile("archaea").root_taxon_id
VIRUS_TAXON_ID = domain_profile("virus").root_taxon_id

DOMAIN_PIPELINE_CONFIGS: dict[str, dict[str, Any]] = hidden_domain_store_configs()

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS canonical_inventory_task (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    continue_after BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT
);

CREATE TABLE IF NOT EXISTS canonical_partition_task (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id TEXT NOT NULL,
    dataset_version_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS canonical_metadata_seed_task (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    continue_after BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    sqlite_db_path TEXT,
    rule_fingerprint TEXT,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS canonical_metadata_fetch_task (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    continue_after BOOLEAN NOT NULL DEFAULT FALSE,
    refetch_all BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS canonical_metadata_restandardization_task (
    id BIGSERIAL PRIMARY KEY,
    snapshot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    continue_after BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    rule_fingerprint TEXT,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS canonical_inventory_chunk (
    snapshot_id TEXT NOT NULL,
    chunk_key TEXT NOT NULL,
    released_after DATE NOT NULL,
    released_before DATE NOT NULL,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    raw_records BIGINT NOT NULL DEFAULT 0,
    canonical_records BIGINT NOT NULL DEFAULT 0,
    noncanonical_records BIGINT NOT NULL DEFAULT 0,
    duplicate_records BIGINT NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    PRIMARY KEY (snapshot_id, chunk_key)
);

CREATE TABLE IF NOT EXISTS canonical_inventory_page (
    snapshot_id TEXT NOT NULL,
    page_number BIGINT NOT NULL,
    input_page_token TEXT,
    next_page_token TEXT,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    expected_total BIGINT,
    raw_records BIGINT NOT NULL DEFAULT 0,
    canonical_records BIGINT NOT NULL DEFAULT 0,
    noncanonical_records BIGINT NOT NULL DEFAULT 0,
    duplicate_records BIGINT NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    PRIMARY KEY (snapshot_id, page_number)
);

CREATE TABLE IF NOT EXISTS bacterial_inventory_snapshot (
    snapshot_id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    source_database TEXT NOT NULL,
    canonical_accession_namespace TEXT NOT NULL,
    taxon_id BIGINT NOT NULL,
    invocation TEXT NOT NULL,
    datasets_version TEXT,
    raw_records BIGINT NOT NULL DEFAULT 0,
    root_unique_assemblies BIGINT NOT NULL DEFAULT 0,
    noncanonical_records BIGINT NOT NULL DEFAULT 0,
    duplicate_records BIGINT NOT NULL DEFAULT 0,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS assembly_master (
    assembly_accession TEXT PRIMARY KEY,
    canonical_accession_namespace TEXT NOT NULL,
    source_database TEXT NOT NULL,
    organism_name TEXT,
    tax_id BIGINT,
    species_tax_id BIGINT,
    biosample_accession TEXT,
    paired_refseq_accession TEXT,
    first_seen_snapshot_id TEXT NOT NULL REFERENCES bacterial_inventory_snapshot(snapshot_id),
    latest_snapshot_id TEXT NOT NULL REFERENCES bacterial_inventory_snapshot(snapshot_id),
    raw_fingerprint TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS bacterial_inventory_membership (
    snapshot_id TEXT NOT NULL REFERENCES bacterial_inventory_snapshot(snapshot_id) ON DELETE CASCADE,
    assembly_accession TEXT NOT NULL REFERENCES assembly_master(assembly_accession),
    raw_fingerprint TEXT NOT NULL,
    PRIMARY KEY (snapshot_id, assembly_accession)
);

CREATE TABLE IF NOT EXISTS assembly_standardization (
    assembly_accession TEXT PRIMARY KEY REFERENCES assembly_master(assembly_accession),
    input_fingerprint TEXT NOT NULL,
    rule_fingerprint TEXT NOT NULL,
    standardized_payload JSONB NOT NULL,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS taxon_partition_membership (
    snapshot_id TEXT NOT NULL REFERENCES bacterial_inventory_snapshot(snapshot_id) ON DELETE CASCADE,
    assembly_accession TEXT NOT NULL REFERENCES assembly_master(assembly_accession),
    genus_name TEXT,
    species_label TEXT,
    partition_type TEXT NOT NULL,
    assignment_confidence TEXT NOT NULL,
    assignment_reason TEXT,
    PRIMARY KEY (snapshot_id, assembly_accession),
    CHECK (partition_type IN ('named_species', 'provisional_species', 'genus_only', 'unresolved_genus', 'excluded'))
);

CREATE TABLE IF NOT EXISTS canonical_taxonomy_lineage_taxid (
    tax_id BIGINT PRIMARY KEY,
    reported_rank TEXT,
    domain_name TEXT,
    phylum_name TEXT,
    class_name TEXT,
    order_name TEXT,
    family_name TEXT,
    genus_name TEXT,
    species_name TEXT,
    lineage_text TEXT,
    taxonomy_source TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS canonical_taxonomy_lineage_snapshot (
    snapshot_id TEXT PRIMARY KEY REFERENCES bacterial_inventory_snapshot(snapshot_id) ON DELETE CASCADE,
    generated_at TIMESTAMPTZ NOT NULL,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS assembly_taxonomy_lineage (
    snapshot_id TEXT NOT NULL REFERENCES bacterial_inventory_snapshot(snapshot_id) ON DELETE CASCADE,
    assembly_accession TEXT NOT NULL REFERENCES assembly_master(assembly_accession),
    tax_id BIGINT,
    reported_name TEXT,
    reported_rank TEXT,
    domain_name TEXT,
    phylum_name TEXT,
    class_name TEXT,
    order_name TEXT,
    family_name TEXT,
    genus_name TEXT,
    species_name TEXT,
    taxonomy_source TEXT NOT NULL,
    resolution_status TEXT NOT NULL,
    PRIMARY KEY (snapshot_id, assembly_accession)
);

CREATE TABLE IF NOT EXISTS canonical_root_reconciliation (
    snapshot_id TEXT PRIMARY KEY REFERENCES bacterial_inventory_snapshot(snapshot_id),
    dataset_version_id TEXT NOT NULL,
    status TEXT NOT NULL,
    generated_at TIMESTAMPTZ NOT NULL,
    root_unique_assemblies BIGINT NOT NULL,
    accounted_unique_assemblies BIGINT NOT NULL,
    named_species_assemblies BIGINT NOT NULL DEFAULT 0,
    provisional_species_assemblies BIGINT NOT NULL DEFAULT 0,
    genus_only_assemblies BIGINT NOT NULL DEFAULT 0,
    unresolved_genus_assemblies BIGINT NOT NULL DEFAULT 0,
    excluded_assemblies BIGINT NOT NULL DEFAULT 0,
    unaccounted_assemblies BIGINT NOT NULL DEFAULT 0,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb
);

ALTER TABLE canonical_inventory_task ADD COLUMN IF NOT EXISTS continue_after BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE canonical_metadata_seed_task ADD COLUMN IF NOT EXISTS continue_after BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE canonical_metadata_fetch_task ADD COLUMN IF NOT EXISTS continue_after BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE canonical_metadata_fetch_task ADD COLUMN IF NOT EXISTS refetch_all BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE canonical_metadata_restandardization_task ADD COLUMN IF NOT EXISTS continue_after BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_inventory_membership_accession
ON bacterial_inventory_membership (assembly_accession);
CREATE INDEX IF NOT EXISTS idx_inventory_chunk_status
ON canonical_inventory_chunk (snapshot_id, status, released_after);
CREATE INDEX IF NOT EXISTS idx_inventory_page_status
ON canonical_inventory_page (snapshot_id, status, page_number);
CREATE INDEX IF NOT EXISTS idx_partition_type
ON taxon_partition_membership (snapshot_id, partition_type);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_domain
ON assembly_taxonomy_lineage (snapshot_id, domain_name);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_phylum
ON assembly_taxonomy_lineage (snapshot_id, phylum_name);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_class
ON assembly_taxonomy_lineage (snapshot_id, class_name);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_order
ON assembly_taxonomy_lineage (snapshot_id, order_name);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_family
ON assembly_taxonomy_lineage (snapshot_id, family_name);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_genus
ON assembly_taxonomy_lineage (snapshot_id, genus_name);
CREATE INDEX IF NOT EXISTS idx_assembly_taxonomy_lineage_species
ON assembly_taxonomy_lineage (snapshot_id, species_name);
CREATE INDEX IF NOT EXISTS idx_canonical_partition_task_status
ON canonical_partition_task (status, requested_at);
CREATE INDEX IF NOT EXISTS idx_canonical_metadata_seed_task_status
ON canonical_metadata_seed_task (status, requested_at);
CREATE INDEX IF NOT EXISTS idx_canonical_metadata_fetch_task_status
ON canonical_metadata_fetch_task (status, requested_at);
CREATE INDEX IF NOT EXISTS idx_canonical_metadata_restandardization_task_status
ON canonical_metadata_restandardization_task (status, requested_at);
CREATE INDEX IF NOT EXISTS idx_assembly_standardization_status
ON assembly_standardization (status, updated_at);

CREATE TABLE IF NOT EXISTS domain_inventory_task (
    id BIGSERIAL PRIMARY KEY,
    domain_key TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    continue_after BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    UNIQUE (domain_key, snapshot_id),
    CHECK (domain_key <> 'bacteria')
);

CREATE TABLE IF NOT EXISTS domain_metadata_fetch_task (
    id BIGSERIAL PRIMARY KEY,
    domain_key TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_by TEXT,
    requested_at TIMESTAMPTZ NOT NULL,
    continue_after BOOLEAN NOT NULL DEFAULT FALSE,
    refetch_all BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by TEXT,
    claimed_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    CHECK (domain_key <> 'bacteria')
);

CREATE TABLE IF NOT EXISTS domain_inventory_snapshot (
    domain_key TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    status TEXT NOT NULL,
    visibility TEXT NOT NULL DEFAULT 'admin_hidden',
    release_locked BOOLEAN NOT NULL DEFAULT TRUE,
    requested_at TIMESTAMPTZ NOT NULL,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    source_database TEXT NOT NULL,
    canonical_accession_namespace TEXT NOT NULL,
    root_taxon_id BIGINT NOT NULL,
    invocation TEXT NOT NULL,
    datasets_version TEXT,
    raw_records BIGINT NOT NULL DEFAULT 0,
    root_unique_assemblies BIGINT NOT NULL DEFAULT 0,
    noncanonical_records BIGINT NOT NULL DEFAULT 0,
    duplicate_records BIGINT NOT NULL DEFAULT 0,
    error TEXT,
    summary_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (domain_key, snapshot_id),
    CHECK (domain_key <> 'bacteria'),
    CHECK (visibility IN ('admin_hidden', 'release_candidate', 'public')),
    CHECK (release_locked IS TRUE OR visibility = 'public')
);

CREATE TABLE IF NOT EXISTS domain_inventory_page (
    domain_key TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    page_number BIGINT NOT NULL,
    input_page_token TEXT,
    next_page_token TEXT,
    status TEXT NOT NULL,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    expected_total BIGINT,
    raw_records BIGINT NOT NULL DEFAULT 0,
    canonical_records BIGINT NOT NULL DEFAULT 0,
    noncanonical_records BIGINT NOT NULL DEFAULT 0,
    duplicate_records BIGINT NOT NULL DEFAULT 0,
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error TEXT,
    PRIMARY KEY (domain_key, snapshot_id, page_number),
    FOREIGN KEY (domain_key, snapshot_id)
        REFERENCES domain_inventory_snapshot(domain_key, snapshot_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS domain_assembly_master (
    domain_key TEXT NOT NULL,
    assembly_accession TEXT NOT NULL,
    canonical_accession_namespace TEXT NOT NULL,
    source_database TEXT NOT NULL,
    organism_name TEXT,
    tax_id BIGINT,
    species_tax_id BIGINT,
    biosample_accession TEXT,
    paired_refseq_accession TEXT,
    first_seen_snapshot_id TEXT NOT NULL,
    latest_snapshot_id TEXT NOT NULL,
    raw_fingerprint TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (domain_key, assembly_accession)
);

CREATE TABLE IF NOT EXISTS domain_inventory_membership (
    domain_key TEXT NOT NULL,
    snapshot_id TEXT NOT NULL,
    assembly_accession TEXT NOT NULL,
    raw_fingerprint TEXT NOT NULL,
    PRIMARY KEY (domain_key, snapshot_id, assembly_accession),
    FOREIGN KEY (domain_key, snapshot_id)
        REFERENCES domain_inventory_snapshot(domain_key, snapshot_id) ON DELETE CASCADE,
    FOREIGN KEY (domain_key, assembly_accession)
        REFERENCES domain_assembly_master(domain_key, assembly_accession)
);

CREATE TABLE IF NOT EXISTS domain_assembly_standardization (
    domain_key TEXT NOT NULL,
    assembly_accession TEXT NOT NULL,
    input_fingerprint TEXT NOT NULL,
    rule_fingerprint TEXT NOT NULL,
    standardized_payload JSONB NOT NULL,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (domain_key, assembly_accession),
    FOREIGN KEY (domain_key, assembly_accession)
        REFERENCES domain_assembly_master(domain_key, assembly_accession)
);

CREATE INDEX IF NOT EXISTS idx_domain_inventory_task_status
ON domain_inventory_task (domain_key, status, requested_at);
CREATE INDEX IF NOT EXISTS idx_domain_metadata_fetch_task_status
ON domain_metadata_fetch_task (domain_key, status, requested_at);
CREATE INDEX IF NOT EXISTS idx_domain_inventory_snapshot_status
ON domain_inventory_snapshot (domain_key, status, requested_at);
CREATE INDEX IF NOT EXISTS idx_domain_inventory_page_status
ON domain_inventory_page (domain_key, snapshot_id, status, page_number);
CREATE INDEX IF NOT EXISTS idx_domain_inventory_membership_accession
ON domain_inventory_membership (domain_key, assembly_accession);
CREATE TABLE IF NOT EXISTS domain_virus_sequence_record (
    domain_key TEXT NOT NULL DEFAULT 'virus',
    sequence_accession TEXT NOT NULL,
    genome_group_id TEXT NOT NULL,
    assembly_accession TEXT,
    source_database TEXT NOT NULL DEFAULT 'genbank',
    organism_name TEXT,
    tax_id BIGINT,
    biosample_accession TEXT,
    molecule_type TEXT,
    segment_name TEXT,
    genome_completeness TEXT,
    isolate_name TEXT,
    source_snapshot_id TEXT NOT NULL,
    raw_fingerprint TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (domain_key, sequence_accession),
    CHECK (domain_key = 'virus')
);

CREATE TABLE IF NOT EXISTS domain_virus_genome_group (
    domain_key TEXT NOT NULL DEFAULT 'virus',
    genome_group_id TEXT NOT NULL,
    representative_accession TEXT NOT NULL,
    organism_name TEXT,
    tax_id BIGINT,
    biosample_accession TEXT,
    segment_count INTEGER NOT NULL DEFAULT 0,
    source_snapshot_id TEXT NOT NULL,
    raw_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (domain_key, genome_group_id),
    CHECK (domain_key = 'virus')
);

CREATE TABLE IF NOT EXISTS domain_taxon_relationship (
    relationship_id TEXT PRIMARY KEY,
    domain_key TEXT NOT NULL,
    subject_accession TEXT NOT NULL,
    subject_record_type TEXT NOT NULL,
    relationship_type TEXT NOT NULL,
    target_taxon_id BIGINT,
    target_taxon_name TEXT NOT NULL,
    target_domain TEXT NOT NULL,
    evidence_type TEXT NOT NULL,
    confidence TEXT NOT NULL,
    source_field TEXT NOT NULL,
    raw_value TEXT NOT NULL,
    normalized_value TEXT NOT NULL,
    source_snapshot_id TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    CHECK (domain_key <> 'bacteria')
);

CREATE INDEX IF NOT EXISTS idx_domain_virus_sequence_group
ON domain_virus_sequence_record (genome_group_id);
CREATE INDEX IF NOT EXISTS idx_domain_taxon_relationship_subject
ON domain_taxon_relationship (domain_key, subject_accession);
CREATE INDEX IF NOT EXISTS idx_domain_taxon_relationship_target
ON domain_taxon_relationship (target_domain, target_taxon_id);

CREATE INDEX IF NOT EXISTS idx_domain_assembly_standardization_status
ON domain_assembly_standardization (domain_key, status, updated_at);
"""

def utc_now() -> datetime:
    return datetime.now(timezone.utc)

def dataset_database_url() -> str:
    value = os.environ.get(DATASET_DATABASE_URL_ENV, '').strip()
    if not value:
        raise RuntimeError(f'{DATASET_DATABASE_URL_ENV} is not configured.')
    return value

@contextmanager
def connect() -> Iterator[Any]:
    if psycopg is None:
        raise RuntimeError('psycopg is required for the dataset production store.')
    with psycopg.connect(dataset_database_url(), connect_timeout=2) as connection:
        yield connection

_schema_ready: set[tuple[int, str]] = set()


def bootstrap_schema() -> None:
    """Create what is missing, once per process.

    The statements lock whole tables, also when nothing is missing. Repeated at every poll
    of a worker they broke a running backup and made readers wait behind it.
    """
    key = (os.getpid(), dataset_database_url())
    if key in _schema_ready:
        return
    with connect() as connection:
        connection.execute(SCHEMA_SQL)
        connection.commit()
    _schema_ready.add(key)


def normalize_domain_pipeline_key(value: str | None) -> str:
    candidate = str(value or "").strip().lower()
    if candidate in DOMAIN_PIPELINE_CONFIGS:
        return candidate
    raise ValueError(f"Unsupported hidden domain pipeline: {value!r}")


def domain_pipeline_config(domain_key: str | None) -> dict[str, Any]:
    key = normalize_domain_pipeline_key(domain_key)
    return dict(DOMAIN_PIPELINE_CONFIGS[key])


def domain_inventory_api_url(domain_key: str | None) -> str:
    config = domain_pipeline_config(domain_key)
    return f"https://api.ncbi.nlm.nih.gov/datasets/v2/genome/taxon/{config['root_taxon_id']}/dataset_report"


def default_domain_snapshot_id(domain_key: str | None, now: datetime | None = None) -> str:
    key = normalize_domain_pipeline_key(domain_key)
    timestamp = (now or utc_now()).strftime("%Y%m%dT%H%M%SZ")
    return f"{timestamp}_genbank_{key}_root"


def start_domain_inventory_snapshot(domain_key: str, snapshot_id: str, invocation: str, datasets_version: str | None) -> None:
    key = normalize_domain_pipeline_key(domain_key)
    config = domain_pipeline_config(key)
    bootstrap_schema()
    with connect() as connection:
        connection.execute(
            """
            INSERT INTO domain_inventory_snapshot (
                domain_key, snapshot_id, status, visibility, release_locked, requested_at, started_at,
                source_database, canonical_accession_namespace, root_taxon_id, invocation, datasets_version
            ) VALUES (%s, %s, 'running', 'admin_hidden', TRUE, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (domain_key, snapshot_id) DO UPDATE SET
                status = 'running', started_at = EXCLUDED.started_at, completed_at = NULL,
                visibility = 'admin_hidden', release_locked = TRUE, invocation = EXCLUDED.invocation,
                datasets_version = EXCLUDED.datasets_version, error = NULL
            """,
            (
                key, snapshot_id, utc_now(), utc_now(), config["source_database"],
                config["canonical_accession_namespace"], config["root_taxon_id"], invocation, datasets_version,
            ),
        )
        connection.commit()


def start_domain_inventory_page(domain_key: str, snapshot_id: str, page_number: int, input_page_token: str | None) -> None:
    key = normalize_domain_pipeline_key(domain_key)
    with connect() as connection:
        connection.execute(
            """
            INSERT INTO domain_inventory_page (
                domain_key, snapshot_id, page_number, input_page_token, status, attempt_count, started_at
            ) VALUES (%s, %s, %s, %s, 'running', 1, %s)
            ON CONFLICT (domain_key, snapshot_id, page_number) DO UPDATE SET
                status = 'running', attempt_count = domain_inventory_page.attempt_count + 1,
                input_page_token = EXCLUDED.input_page_token, started_at = EXCLUDED.started_at,
                completed_at = NULL, error = NULL
            """,
            (key, snapshot_id, page_number, input_page_token, utc_now()),
        )
        connection.commit()


def latest_domain_inventory_page_checkpoint(domain_key: str, snapshot_id: str) -> dict[str, Any] | None:
    key = normalize_domain_pipeline_key(domain_key)
    with connect() as connection:
        row = connection.execute(
            """
            SELECT page_number, next_page_token, expected_total
            FROM domain_inventory_page
            WHERE domain_key = %s AND snapshot_id = %s AND status = 'completed'
            ORDER BY page_number DESC LIMIT 1
            """,
            (key, snapshot_id),
        ).fetchone()
    if row is None:
        return None
    return {"page_number": int(row[0]), "next_page_token": row[1], "expected_total": int(row[2] or 0)}


def finish_domain_inventory_page(
    domain_key: str,
    snapshot_id: str,
    page_number: int,
    status: str,
    *,
    next_page_token: str | None = None,
    expected_total: int = 0,
    raw_records: int = 0,
    canonical_records: int = 0,
    noncanonical_records: int = 0,
    duplicate_records: int = 0,
    error: str | None = None,
) -> None:
    key = normalize_domain_pipeline_key(domain_key)
    with connect() as connection:
        connection.execute(
            """
            UPDATE domain_inventory_page SET status = %s, completed_at = %s, next_page_token = %s,
                   expected_total = %s, raw_records = %s, canonical_records = %s,
                   noncanonical_records = %s, duplicate_records = %s, error = %s
            WHERE domain_key = %s AND snapshot_id = %s AND page_number = %s
            """,
            (
                status, utc_now(), next_page_token, expected_total or None, raw_records, canonical_records,
                noncanonical_records, duplicate_records, error[:4000] if error else None, key, snapshot_id, page_number,
            ),
        )
        connection.commit()


def domain_inventory_page_progress(domain_key: str, snapshot_id: str) -> dict[str, int]:
    key = normalize_domain_pipeline_key(domain_key)
    with connect() as connection:
        row = connection.execute(
            """
            SELECT COUNT(*) FILTER (WHERE status = 'completed'), COUNT(*) FILTER (WHERE status = 'failed'),
                   COALESCE(MAX(expected_total), 0),
                   COALESCE(SUM(raw_records) FILTER (WHERE status = 'completed'), 0),
                   COALESCE(SUM(noncanonical_records) FILTER (WHERE status = 'completed'), 0),
                   COALESCE(SUM(duplicate_records) FILTER (WHERE status = 'completed'), 0)
            FROM domain_inventory_page WHERE domain_key = %s AND snapshot_id = %s
            """,
            (key, snapshot_id),
        ).fetchone()
    expected_total = int(row[2] or 0)
    return {
        "page_completed": int(row[0] or 0),
        "page_failed": int(row[1] or 0),
        "expected_total": expected_total,
        "expected_pages": (expected_total + 999) // 1000 if expected_total else 0,
        "raw_records": int(row[3] or 0),
        "noncanonical_records": int(row[4] or 0),
        "duplicate_records": int(row[5] or 0),
    }


def insert_domain_inventory_batch(domain_key: str, snapshot_id: str, records: Iterable[dict[str, Any]]) -> tuple[int, int, int]:
    key = normalize_domain_pipeline_key(domain_key)
    config = domain_pipeline_config(key)
    canonical = 0
    noncanonical = 0
    duplicates = 0
    now = utc_now()
    with connect() as connection:
        for payload in records:
            record = normalized_inventory_record(payload)
            accession = record["assembly_accession"]
            if not accession.startswith("GCA_"):
                noncanonical += 1
                continue
            connection.execute(
                """
                INSERT INTO domain_assembly_master (
                    domain_key, assembly_accession, canonical_accession_namespace, source_database, organism_name, tax_id,
                    species_tax_id, biosample_accession, paired_refseq_accession, first_seen_snapshot_id,
                    latest_snapshot_id, raw_fingerprint, raw_payload, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (domain_key, assembly_accession) DO UPDATE SET
                    organism_name = COALESCE(NULLIF(EXCLUDED.organism_name, ''), domain_assembly_master.organism_name),
                    tax_id = COALESCE(EXCLUDED.tax_id, domain_assembly_master.tax_id),
                    species_tax_id = COALESCE(EXCLUDED.species_tax_id, domain_assembly_master.species_tax_id),
                    biosample_accession = COALESCE(NULLIF(EXCLUDED.biosample_accession, ''), domain_assembly_master.biosample_accession),
                    paired_refseq_accession = COALESCE(NULLIF(EXCLUDED.paired_refseq_accession, ''), domain_assembly_master.paired_refseq_accession),
                    latest_snapshot_id = EXCLUDED.latest_snapshot_id,
                    raw_fingerprint = CASE WHEN EXCLUDED.organism_name <> '' OR EXCLUDED.biosample_accession <> '' THEN EXCLUDED.raw_fingerprint ELSE domain_assembly_master.raw_fingerprint END,
                    raw_payload = CASE WHEN EXCLUDED.organism_name <> '' OR EXCLUDED.biosample_accession <> '' THEN EXCLUDED.raw_payload ELSE domain_assembly_master.raw_payload END,
                    updated_at = EXCLUDED.updated_at
                """,
                (
                    key, accession, config["canonical_accession_namespace"], config["source_database"],
                    record["organism_name"], record["tax_id"], record["species_tax_id"],
                    record["biosample_accession"], record["paired_refseq_accession"], snapshot_id, snapshot_id,
                    record["raw_fingerprint"], Jsonb(record["raw_payload"]), now,
                ),
            )
            result = connection.execute(
                """
                INSERT INTO domain_inventory_membership (domain_key, snapshot_id, assembly_accession, raw_fingerprint)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (domain_key, snapshot_id, assembly_accession) DO NOTHING
                RETURNING assembly_accession
                """,
                (key, snapshot_id, accession, record["raw_fingerprint"]),
            ).fetchone()
            if result is None:
                duplicates += 1
                continue
            canonical += 1
        connection.commit()
    return canonical, noncanonical, duplicates


def finish_domain_inventory_snapshot(domain_key: str, snapshot_id: str, raw_records: int, noncanonical: int, duplicates: int) -> dict[str, Any]:
    key = normalize_domain_pipeline_key(domain_key)
    config = domain_pipeline_config(key)
    with connect() as connection:
        root_total = int(connection.execute(
            "SELECT COUNT(*) FROM domain_inventory_membership WHERE domain_key = %s AND snapshot_id = %s",
            (key, snapshot_id),
        ).fetchone()[0] or 0)
        status = "completed" if root_total > 0 and noncanonical == 0 else "failed"
        summary = {
            "domain_key": key,
            "label": config["label"],
            "source_database": config["source_database"],
            "canonical_accession_namespace": config["canonical_accession_namespace"],
            "root_taxon_id": config["root_taxon_id"],
            "root_unique_assemblies": root_total,
            "raw_records": raw_records,
            "noncanonical_records": noncanonical,
            "duplicate_records": duplicates,
            "visibility": "admin_hidden",
            "release_locked": True,
        }
        connection.execute(
            """
            UPDATE domain_inventory_snapshot
            SET status = %s, completed_at = %s, raw_records = %s, root_unique_assemblies = %s,
                noncanonical_records = %s, duplicate_records = %s, summary_json = %s,
                visibility = 'admin_hidden', release_locked = TRUE
            WHERE domain_key = %s AND snapshot_id = %s
            """,
            (status, utc_now(), raw_records, root_total, noncanonical, duplicates, Jsonb(summary), key, snapshot_id),
        )
        connection.commit()
    summary["status"] = status
    return summary


def fail_domain_inventory_snapshot(domain_key: str, snapshot_id: str, error: str) -> None:
    key = normalize_domain_pipeline_key(domain_key)
    with connect() as connection:
        connection.execute(
            """
            UPDATE domain_inventory_snapshot
            SET status = %s, completed_at = %s, error = %s, visibility = 'admin_hidden', release_locked = TRUE
            WHERE domain_key = %s AND snapshot_id = %s
            """,
            ("failed", utc_now(), error[:4000], key, snapshot_id),
        )
        connection.commit()


def latest_domain_inventory_snapshot(domain_key: str) -> dict[str, Any] | None:
    key = normalize_domain_pipeline_key(domain_key)
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT snapshot_id, status, visibility, release_locked, requested_at, started_at, completed_at,
                   source_database, canonical_accession_namespace, root_taxon_id, root_unique_assemblies,
                   raw_records, noncanonical_records, duplicate_records, error, summary_json
            FROM domain_inventory_snapshot
            WHERE domain_key = %s
            ORDER BY requested_at DESC LIMIT 1
            """,
            (key,),
        ).fetchone()
    if row is None:
        return None
    return {
        "domain_key": key,
        "snapshot_id": row[0],
        "status": row[1],
        "visibility": row[2],
        "release_locked": bool(row[3]),
        "requested_at": row[4],
        "started_at": row[5],
        "completed_at": row[6],
        "source_database": row[7],
        "canonical_accession_namespace": row[8],
        "root_taxon_id": int(row[9] or 0),
        "root_unique_assemblies": int(row[10] or 0),
        "raw_records": int(row[11] or 0),
        "noncanonical_records": int(row[12] or 0),
        "duplicate_records": int(row[13] or 0),
        "error": row[14],
        "summary": dict(row[15] or {}),
    }


def domain_inventory_accession_batch(
    domain_key: str,
    snapshot_id: str,
    *,
    after_accession: str = "",
    limit: int = 100,
) -> list[str]:
    key = normalize_domain_pipeline_key(domain_key)
    bootstrap_schema()
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT assembly_accession
            FROM domain_inventory_membership
            WHERE domain_key = %s AND snapshot_id = %s AND assembly_accession > %s
            ORDER BY assembly_accession
            LIMIT %s
            """,
            (key, snapshot_id, after_accession, min(1000, max(1, int(limit)))),
        ).fetchall()
    return [str(row[0]) for row in rows]


def missing_domain_standardized_accession_batch(domain_key: str, snapshot_id: str, *, limit: int = 100) -> list[str]:
    key = normalize_domain_pipeline_key(domain_key)
    bootstrap_schema()
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT i.assembly_accession
            FROM domain_inventory_membership AS i
            LEFT JOIN domain_assembly_standardization AS s
              ON s.domain_key = i.domain_key AND s.assembly_accession = i.assembly_accession
            WHERE i.domain_key = %s AND i.snapshot_id = %s AND s.assembly_accession IS NULL
            ORDER BY i.assembly_accession
            LIMIT %s
            """,
            (key, snapshot_id, min(1000, max(1, int(limit)))),
        ).fetchall()
    return [str(row[0]) for row in rows]


def seed_domain_standardized_metadata_batch(
    domain_key: str,
    snapshot_id: str,
    rows: Iterable[dict[str, Any]],
    *,
    rule_fingerprint: str,
    status: str = "reused_existing",
) -> dict[str, int]:
    key = normalize_domain_pipeline_key(domain_key)
    total = seeded = skipped = 0
    now = utc_now()
    with connect() as connection:
        with connection.cursor() as cursor:
            for payload in rows:
                total += 1
                accession = str(payload.get("Assembly Accession") or payload.get("assembly_accession") or "").strip()
                if not accession:
                    skipped += 1
                    continue
                input_fingerprint = str(payload.get("FetchM_Standardization_Input_Fingerprint") or "").strip()
                if not input_fingerprint:
                    input_fingerprint = metadata_payload_fingerprint(payload)
                result = cursor.execute(
                    """
                    INSERT INTO domain_assembly_standardization (
                        domain_key, assembly_accession, input_fingerprint, rule_fingerprint,
                        standardized_payload, status, updated_at
                    )
                    SELECT %s, %s, %s, %s, %s, %s, %s
                    WHERE EXISTS (
                        SELECT 1 FROM domain_inventory_membership
                        WHERE domain_key = %s AND snapshot_id = %s AND assembly_accession = %s
                    )
                    ON CONFLICT (domain_key, assembly_accession) DO UPDATE SET
                        input_fingerprint = EXCLUDED.input_fingerprint,
                        rule_fingerprint = EXCLUDED.rule_fingerprint,
                        standardized_payload = EXCLUDED.standardized_payload,
                        status = EXCLUDED.status,
                        updated_at = EXCLUDED.updated_at
                    RETURNING assembly_accession
                    """,
                    (
                        key, accession, input_fingerprint, rule_fingerprint, Jsonb(payload), status, now,
                        key, snapshot_id, accession,
                    ),
                ).fetchone()
                if result is None:
                    skipped += 1
                else:
                    seeded += 1
        connection.commit()
    return {"total": total, "seeded": seeded, "skipped_not_in_domain_root": skipped}




def seed_virus_canonical_entities_batch(
    snapshot_id: str,
    reports: Iterable[dict[str, Any]],
    *,
    source_status: str = "hidden_virus_metadata_fetch",
) -> dict[str, int | str]:
    """Persist hidden Virus sequence, genome-group and host-relationship entities.

    This is separate from domain_assembly_standardization. It lets the hidden
    Virus lane preserve viral record cardinality and host relationships while
    public bacterial and hidden archaeal assembly workflows stay unchanged.
    """
    config = domain_pipeline_config("virus")
    profile = str(config.get("profile") or "virus_hidden_v1")
    total = sequences = genome_groups = relationships = skipped = 0
    touched_groups: set[str] = set()
    now = utc_now()
    from virus_canonical import virus_canonical_entities

    bootstrap_schema()
    with connect() as connection:
        with connection.cursor() as cursor:
            for report in reports:
                total += 1
                try:
                    entities = virus_canonical_entities(report, snapshot_id=snapshot_id, profile=profile)
                except ValueError:
                    skipped += 1
                    continue
                sequence = entities["virus_sequence"]
                group = entities["virus_genome_group"]
                raw_payload = entities["raw_payload"]
                raw_fingerprint = metadata_payload_fingerprint(raw_payload)
                sequence_accession = str(sequence.get("primary_accession") or "").strip()
                if not sequence_accession:
                    skipped += 1
                    continue
                cursor.execute(
                    """
                    INSERT INTO domain_virus_sequence_record (
                        domain_key, sequence_accession, genome_group_id, assembly_accession, source_database,
                        organism_name, tax_id, biosample_accession, molecule_type, segment_name,
                        genome_completeness, isolate_name, source_snapshot_id, raw_fingerprint,
                        raw_payload, updated_at
                    ) VALUES ('virus', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (domain_key, sequence_accession) DO UPDATE SET
                        genome_group_id = EXCLUDED.genome_group_id,
                        assembly_accession = COALESCE(NULLIF(EXCLUDED.assembly_accession, ''), domain_virus_sequence_record.assembly_accession),
                        source_database = EXCLUDED.source_database,
                        organism_name = COALESCE(NULLIF(EXCLUDED.organism_name, ''), domain_virus_sequence_record.organism_name),
                        tax_id = COALESCE(EXCLUDED.tax_id, domain_virus_sequence_record.tax_id),
                        biosample_accession = COALESCE(NULLIF(EXCLUDED.biosample_accession, ''), domain_virus_sequence_record.biosample_accession),
                        molecule_type = COALESCE(NULLIF(EXCLUDED.molecule_type, ''), domain_virus_sequence_record.molecule_type),
                        segment_name = COALESCE(NULLIF(EXCLUDED.segment_name, ''), domain_virus_sequence_record.segment_name),
                        genome_completeness = COALESCE(NULLIF(EXCLUDED.genome_completeness, ''), domain_virus_sequence_record.genome_completeness),
                        isolate_name = COALESCE(NULLIF(EXCLUDED.isolate_name, ''), domain_virus_sequence_record.isolate_name),
                        source_snapshot_id = EXCLUDED.source_snapshot_id,
                        raw_fingerprint = EXCLUDED.raw_fingerprint,
                        raw_payload = EXCLUDED.raw_payload,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (
                        sequence_accession,
                        str(sequence.get("genome_group_id") or ""),
                        str(sequence.get("assembly_accession") or ""),
                        "genbank",
                        str(sequence.get("organism_name") or ""),
                        sequence.get("tax_id"),
                        str(sequence.get("biosample_accession") or ""),
                        str(sequence.get("molecule_type") or ""),
                        str(sequence.get("segment") or ""),
                        str(sequence.get("genome_completeness") or ""),
                        str(sequence.get("isolate") or ""),
                        snapshot_id,
                        raw_fingerprint,
                        Jsonb(raw_payload),
                        now,
                    ),
                )
                sequences += 1
                group_id = str(group.get("genome_group_id") or sequence.get("genome_group_id") or "").strip()
                if group_id:
                    touched_groups.add(group_id)
                    cursor.execute(
                        """
                        INSERT INTO domain_virus_genome_group (
                            domain_key, genome_group_id, representative_accession, organism_name, tax_id,
                            biosample_accession, segment_count, source_snapshot_id, raw_payload, updated_at
                        ) VALUES ('virus', %s, %s, %s, %s, %s, 0, %s, %s, %s)
                        ON CONFLICT (domain_key, genome_group_id) DO UPDATE SET
                            representative_accession = COALESCE(NULLIF(domain_virus_genome_group.representative_accession, ''), EXCLUDED.representative_accession),
                            organism_name = COALESCE(NULLIF(EXCLUDED.organism_name, ''), domain_virus_genome_group.organism_name),
                            tax_id = COALESCE(EXCLUDED.tax_id, domain_virus_genome_group.tax_id),
                            biosample_accession = COALESCE(NULLIF(EXCLUDED.biosample_accession, ''), domain_virus_genome_group.biosample_accession),
                            source_snapshot_id = EXCLUDED.source_snapshot_id,
                            raw_payload = EXCLUDED.raw_payload,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            group_id,
                            str(group.get("representative_accession") or sequence_accession),
                            str(group.get("organism_name") or sequence.get("organism_name") or ""),
                            group.get("tax_id") or sequence.get("tax_id"),
                            str(group.get("biosample_accession") or sequence.get("biosample_accession") or ""),
                            snapshot_id,
                            Jsonb({"source_status": source_status, "representative_report": raw_payload}),
                            now,
                        ),
                    )
                    genome_groups += 1
                for relationship in entities["host_relationships"]:
                    cursor.execute(
                        """
                        INSERT INTO domain_taxon_relationship (
                            relationship_id, domain_key, subject_accession, subject_record_type,
                            relationship_type, target_taxon_id, target_taxon_name, target_domain,
                            evidence_type, confidence, source_field, raw_value, normalized_value,
                            source_snapshot_id, updated_at
                        ) VALUES (%s, 'virus', %s, 'virus_sequence', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (relationship_id) DO UPDATE SET
                            target_taxon_id = EXCLUDED.target_taxon_id,
                            target_taxon_name = EXCLUDED.target_taxon_name,
                            target_domain = EXCLUDED.target_domain,
                            evidence_type = EXCLUDED.evidence_type,
                            confidence = EXCLUDED.confidence,
                            source_field = EXCLUDED.source_field,
                            raw_value = EXCLUDED.raw_value,
                            normalized_value = EXCLUDED.normalized_value,
                            source_snapshot_id = EXCLUDED.source_snapshot_id,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            str(relationship["relationship_id"]),
                            sequence_accession,
                            str(relationship["relationship_type"]),
                            relationship.get("target_taxon_id"),
                            str(relationship["target_taxon_name"]),
                            str(relationship["target_domain"]),
                            str(relationship["evidence_type"]),
                            str(relationship["confidence"]),
                            str(relationship["source_field"]),
                            str(relationship["raw_value"]),
                            str(relationship["normalized_value"]),
                            snapshot_id,
                            now,
                        ),
                    )
                    relationships += 1
            for group_id in sorted(touched_groups):
                cursor.execute(
                    """
                    UPDATE domain_virus_genome_group AS g
                    SET segment_count = COALESCE((
                        SELECT COUNT(*) FROM domain_virus_sequence_record AS r
                        WHERE r.domain_key = 'virus' AND r.genome_group_id = g.genome_group_id
                    ), 0), updated_at = %s
                    WHERE g.domain_key = 'virus' AND g.genome_group_id = %s
                    """,
                    (now, group_id),
                )
        connection.commit()
    return {
        "domain_key": "virus",
        "snapshot_id": snapshot_id,
        "total_reports": total,
        "virus_sequences_seeded": sequences,
        "virus_genome_groups_touched": len(touched_groups),
        "virus_genome_group_upserts": genome_groups,
        "taxon_relationships_seeded": relationships,
        "skipped_reports": skipped,
        "source_status": source_status,
    }


def domain_standardized_metadata_coverage(domain_key: str, snapshot_id: str) -> dict[str, int | str]:
    key = normalize_domain_pipeline_key(domain_key)
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT COUNT(*) AS root_total,
                   COUNT(s.assembly_accession) AS standardized_total
            FROM domain_inventory_membership AS i
            LEFT JOIN domain_assembly_standardization AS s
              ON s.domain_key = i.domain_key AND s.assembly_accession = i.assembly_accession
            WHERE i.domain_key = %s AND i.snapshot_id = %s
            """,
            (key, snapshot_id),
        ).fetchone()
    root_total = int(row[0] or 0)
    standardized_total = int(row[1] or 0)
    return {
        "domain_key": key,
        "snapshot_id": snapshot_id,
        "root_unique_assemblies": root_total,
        "standardized_assemblies": standardized_total,
        "missing_standardized_assemblies": max(0, root_total - standardized_total),
    }




def hidden_virus_model_summary(
    *,
    snapshot_id: str | None = None,
    organism_query: str | None = None,
    limit: int = 10,
) -> dict[str, Any]:
    """Return admin-only metrics from hidden Virus sequence/group/relationship tables."""
    filters = ["seq.domain_key = 'virus'"]
    params: list[Any] = []
    if snapshot_id:
        filters.append("seq.source_snapshot_id = %s")
        params.append(snapshot_id)
    query = normalize_taxon_label(organism_query or "")
    if query:
        filters.append("lower(COALESCE(seq.organism_name, '')) LIKE %s")
        params.append(f"%{query.casefold()}%")
    where_clause = " AND ".join(filters)

    group_filters = ["seq.domain_key = 'virus'", "seq.genome_group_id = g.genome_group_id"]
    group_params: list[Any] = []
    if snapshot_id:
        group_filters.append("seq.source_snapshot_id = %s")
        group_params.append(snapshot_id)
    if query:
        group_filters.append("lower(COALESCE(seq.organism_name, '')) LIKE %s")
        group_params.append(f"%{query.casefold()}%")
    group_where_clause = " AND ".join(group_filters)

    relationship_where = "rel.domain_key = 'virus'"
    relationship_params: list[Any] = []
    if snapshot_id:
        relationship_where += " AND rel.source_snapshot_id = %s"
        relationship_params.append(snapshot_id)
    if query:
        relationship_where += " AND lower(COALESCE(seq.organism_name, '')) LIKE %s"
        relationship_params.append(f"%{query.casefold()}%")
    bootstrap_schema()
    with connect() as connection:
        sequence_counts = connection.execute(
            f"""
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE COALESCE(NULLIF(seq.assembly_accession, ''), '') <> '') AS assembly_surrogates,
                   COUNT(*) FILTER (WHERE COALESCE(NULLIF(seq.assembly_accession, ''), '') = '') AS sequence_accession_records,
                   COUNT(DISTINCT seq.genome_group_id) AS distinct_groups,
                   COUNT(*) FILTER (WHERE COALESCE(NULLIF(seq.segment_name, ''), '') <> '') AS segmented_records,
                   COUNT(*) FILTER (WHERE lower(COALESCE(seq.genome_completeness, '')) IN ('complete', 'complete genome')) AS complete_records,
                   COUNT(DISTINCT NULLIF(seq.molecule_type, '')) AS molecule_type_count
            FROM domain_virus_sequence_record AS seq
            WHERE {where_clause}
            """,
            tuple(params),
        ).fetchone()
        genome_group_count = connection.execute(
            f"""
            SELECT COUNT(DISTINCT g.genome_group_id)
            FROM domain_virus_genome_group AS g
            WHERE g.domain_key = 'virus'
              AND EXISTS (
                  SELECT 1 FROM domain_virus_sequence_record AS seq
                  WHERE {group_where_clause}
              )
            """,
            tuple(group_params),
        ).fetchone()
        relationship_count = connection.execute(
            f"""
            SELECT COUNT(*)
            FROM domain_taxon_relationship AS rel
            JOIN domain_virus_sequence_record AS seq
              ON seq.domain_key = rel.domain_key AND seq.sequence_accession = rel.subject_accession
            WHERE {relationship_where}
            """,
            tuple(relationship_params),
        ).fetchone()
        relationship_types = connection.execute(
            f"""
            SELECT rel.relationship_type, COUNT(*)
            FROM domain_taxon_relationship AS rel
            JOIN domain_virus_sequence_record AS seq
              ON seq.domain_key = rel.domain_key AND seq.sequence_accession = rel.subject_accession
            WHERE {relationship_where}
            GROUP BY rel.relationship_type
            ORDER BY COUNT(*) DESC, rel.relationship_type
            LIMIT %s
            """,
            tuple(relationship_params + [max(1, int(limit))]),
        ).fetchall()
        target_domains = connection.execute(
            f"""
            SELECT rel.target_domain, COUNT(*)
            FROM domain_taxon_relationship AS rel
            JOIN domain_virus_sequence_record AS seq
              ON seq.domain_key = rel.domain_key AND seq.sequence_accession = rel.subject_accession
            WHERE {relationship_where}
            GROUP BY rel.target_domain
            ORDER BY COUNT(*) DESC, rel.target_domain
            LIMIT %s
            """,
            tuple(relationship_params + [max(1, int(limit))]),
        ).fetchall()
        target_taxa = connection.execute(
            f"""
            SELECT rel.target_taxon_name, COUNT(*)
            FROM domain_taxon_relationship AS rel
            JOIN domain_virus_sequence_record AS seq
              ON seq.domain_key = rel.domain_key AND seq.sequence_accession = rel.subject_accession
            WHERE {relationship_where}
            GROUP BY rel.target_taxon_name
            ORDER BY COUNT(*) DESC, rel.target_taxon_name
            LIMIT %s
            """,
            tuple(relationship_params + [max(1, int(limit))]),
        ).fetchall()
        molecule_types = connection.execute(
            f"""
            SELECT seq.molecule_type, COUNT(*)
            FROM domain_virus_sequence_record AS seq
            WHERE {where_clause} AND COALESCE(NULLIF(seq.molecule_type, ''), '') <> ''
            GROUP BY seq.molecule_type
            ORDER BY COUNT(*) DESC, seq.molecule_type
            LIMIT %s
            """,
            tuple(params + [max(1, int(limit))]),
        ).fetchall()
        examples = connection.execute(
            f"""
            SELECT seq.sequence_accession, seq.assembly_accession, seq.organism_name, seq.genome_group_id,
                   seq.molecule_type, seq.segment_name, seq.genome_completeness, seq.biosample_accession
            FROM domain_virus_sequence_record AS seq
            WHERE {where_clause}
            ORDER BY seq.sequence_accession
            LIMIT %s
            """,
            tuple(params + [max(1, min(50, int(limit)))]),
        ).fetchall()
    total_sequences = int(sequence_counts[0] or 0)
    genome_groups = int(genome_group_count[0] or 0)
    relationships = int(relationship_count[0] or 0)
    return {
        "available": total_sequences > 0,
        "snapshot_id": snapshot_id or "all_hidden_virus_rows",
        "organism_query": query,
        "virus_sequence_records": total_sequences,
        "virus_assembly_surrogates": int(sequence_counts[1] or 0),
        "virus_sequence_accession_records": int(sequence_counts[2] or 0),
        "virus_genome_groups": genome_groups,
        "distinct_sequence_groups": int(sequence_counts[3] or 0),
        "segmented_sequence_records": int(sequence_counts[4] or 0),
        "complete_sequence_records": int(sequence_counts[5] or 0),
        "molecule_type_count": int(sequence_counts[6] or 0),
        "taxon_relationships": relationships,
        "relationship_density": round(relationships / total_sequences, 2) if total_sequences else 0.0,
        "top_relationship_types": [{"value": str(row[0] or ""), "count": int(row[1] or 0)} for row in relationship_types],
        "top_target_domains": [{"value": str(row[0] or ""), "count": int(row[1] or 0)} for row in target_domains],
        "top_target_taxa": [{"value": str(row[0] or ""), "count": int(row[1] or 0)} for row in target_taxa],
        "top_molecule_types": [{"value": str(row[0] or ""), "count": int(row[1] or 0)} for row in molecule_types],
        "examples": [
            {
                "sequence_accession": str(row[0] or ""),
                "assembly_accession": str(row[1] or ""),
                "organism_name": str(row[2] or ""),
                "genome_group_id": str(row[3] or ""),
                "molecule_type": str(row[4] or ""),
                "segment": str(row[5] or ""),
                "genome_completeness": str(row[6] or ""),
                "biosample_accession": str(row[7] or ""),
            }
            for row in examples
        ],
        "public_enabled": False,
        "release_locked": True,
    }


def domain_taxon_labels_for_organism(value: Any) -> list[dict[str, str]]:
    partition = canonical_partition_from_organism_name(value)
    labels: list[dict[str, str]] = []
    genus = str(partition.get("genus_name") or "").strip()
    species = str(partition.get("species_label") or "").strip()
    if genus:
        labels.append({"rank": "genus", "name": genus})
    if species and genus and str(partition.get("partition_type") or "") in {"named_species", "provisional_species"}:
        labels.append({"rank": "species", "name": species})
    return labels


def _payload_value(payload: Any, field: str) -> str:
    if not isinstance(payload, dict):
        return ""
    value = payload.get(field)
    return str(value or "").strip()


_MISSING_PAYLOAD_VALUES = {
    "",
    "na",
    "n/a",
    "none",
    "null",
    "unknown",
    "missing",
    "not collected",
    "not provided",
    "not reported",
    "not applicable",
    "unavailable",
    "absent",
}


def _payload_value_present(payload: Any, field: str) -> bool:
    return _payload_value(payload, field).casefold() not in _MISSING_PAYLOAD_VALUES


def _percent(numerator: int, denominator: int) -> int:
    if denominator <= 0:
        return 0
    return int(round((numerator / denominator) * 100))




def _latest_virus_sequence_snapshot_id() -> str | None:
    """Return the most recently updated hidden Virus sequence snapshot."""
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT source_snapshot_id
            FROM domain_virus_sequence_record
            WHERE domain_key = 'virus'
              AND COALESCE(NULLIF(source_snapshot_id, ''), '') <> ''
            GROUP BY source_snapshot_id
            ORDER BY MAX(updated_at) DESC NULLS LAST, source_snapshot_id DESC
            LIMIT 1
            """
        ).fetchone()
    return str(row[0] or "") if row else None


def _virus_taxon_labels_for_organism(value: Any) -> list[dict[str, str]]:
    labels = domain_taxon_labels_for_organism(value)
    cleaned = normalize_taxon_label(value)
    if cleaned and not any(label["rank"] == "species" and label["name"].casefold() == cleaned.casefold() for label in labels):
        labels.append({"rank": "species", "name": cleaned})
    return labels


def _virus_sequence_payload(row: Any) -> dict[str, Any]:
    raw_payload = row[10] if len(row) > 10 and isinstance(row[10], dict) else {}
    payload = dict(raw_payload)
    sequence_accession = str(row[0] or "")
    assembly_accession = str(row[1] or "")
    organism_name = str(row[2] or "")
    biosample_accession = str(row[4] or "")
    payload.update({
        "Organism Name": organism_name,
        "Assembly BioSample Accession": biosample_accession,
        "FetchM_Domain": "Virus",
        "FetchM_Domain_Key": "virus",
        "FetchM_Domain_Profile": "virus_hidden_v1",
        "FetchM_Public_Release_Status": "locked_admin_hidden",
        "FetchM_Virus_Record_Model": "virus_assembly_surrogate" if assembly_accession else "virus_sequence",
        "Virus_Primary_Accession": sequence_accession,
        "Virus_Sequence_Accession": "" if assembly_accession else sequence_accession,
        "Virus_Assembly_Accession": assembly_accession,
        "Virus_Molecule_Type": str(row[5] or ""),
        "Virus_Segment": str(row[6] or ""),
        "Virus_Genome_Completeness": str(row[7] or ""),
        "Virus_Isolate": str(row[8] or ""),
    })
    return payload


def _virus_sequence_rows_for_taxon(rank: str, name: str, snapshot_id: str | None) -> tuple[str | None, list[dict[str, Any]]]:
    normalized_name = normalize_taxon_label(name)
    if not snapshot_id:
        snapshot_id = _latest_virus_sequence_snapshot_id()
    if not snapshot_id:
        return None, []
    name_filter = f"%{normalized_name.casefold()}%"
    bootstrap_schema()
    with connect() as connection:
        db_rows = connection.execute(
            """
            SELECT sequence_accession, assembly_accession, organism_name, tax_id,
                   biosample_accession, molecule_type, segment_name, genome_completeness,
                   isolate_name, source_snapshot_id, raw_payload
            FROM domain_virus_sequence_record
            WHERE domain_key = 'virus'
              AND source_snapshot_id = %s
              AND lower(COALESCE(organism_name, '')) LIKE %s
            ORDER BY sequence_accession
            LIMIT 50000
            """,
            (snapshot_id, name_filter),
        ).fetchall()
    rows: list[dict[str, Any]] = []
    for db_row in db_rows:
        organism = str(db_row[2] or "")
        labels = _virus_taxon_labels_for_organism(organism)
        if not any(label["rank"] == rank and label["name"].casefold() == normalized_name.casefold() for label in labels):
            continue
        payload = _virus_sequence_payload(db_row)
        rows.append({
            "sequence_accession": str(db_row[0] or ""),
            "assembly_accession": str(db_row[1] or ""),
            "organism_name": organism,
            "tax_id": int(db_row[3] or 0),
            "species_tax_id": 0,
            "biosample_accession": str(db_row[4] or ""),
            "molecule_type": str(db_row[5] or ""),
            "segment": str(db_row[6] or ""),
            "genome_completeness": str(db_row[7] or ""),
            "isolate": str(db_row[8] or ""),
            "payload": payload,
        })
    return snapshot_id, rows


def _virus_sequence_taxon_search_results(query: str, *, snapshot_id: str | None = None, limit: int = 20) -> list[dict[str, Any]]:
    cleaned = normalize_taxon_label(query)
    if len(cleaned) < 2:
        return []
    if not snapshot_id:
        snapshot_id = _latest_virus_sequence_snapshot_id()
    if not snapshot_id:
        return []
    query_key = cleaned.casefold()
    like_value = f"%{query_key}%"
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    bootstrap_schema()
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT sequence_accession, organism_name
            FROM domain_virus_sequence_record
            WHERE domain_key = 'virus'
              AND source_snapshot_id = %s
              AND lower(COALESCE(organism_name, '')) LIKE %s
            ORDER BY sequence_accession
            LIMIT 20000
            """,
            (snapshot_id, like_value),
        ).fetchall()
    for row in rows:
        organism = str(row[1] or "")
        for label in _virus_taxon_labels_for_organism(organism):
            name = label["name"]
            name_key = name.casefold()
            if query_key not in name_key:
                continue
            group_key = (label["rank"], name_key)
            item = grouped.setdefault(
                group_key,
                {
                    "domain_key": "virus",
                    "snapshot_id": snapshot_id,
                    "rank": label["rank"],
                    "name": name,
                    "genome_count": 0,
                    "sequence_count": 0,
                    "public_enabled": False,
                    "release_locked": True,
                },
            )
            item["genome_count"] = int(item["genome_count"] or 0) + 1
            item["sequence_count"] = int(item["sequence_count"] or 0) + 1
    rank_priority = {"genus": 0, "species": 1}
    results = list(grouped.values())
    results.sort(
        key=lambda item: (
            0 if str(item["name"]).casefold().startswith(query_key) else 1,
            rank_priority.get(str(item["rank"]), 9),
            -int(item["sequence_count"] or 0),
            str(item["name"]).casefold(),
        )
    )
    return results[:max(1, int(limit))]


def _virus_sequence_taxon_report(rank: str, name: str, *, snapshot_id: str | None = None) -> dict[str, Any] | None:
    snapshot_id, rows = _virus_sequence_rows_for_taxon(rank, name, snapshot_id)
    if not snapshot_id or not rows:
        return None
    normalized_name = normalize_taxon_label(name)
    examples = []
    for row in rows[:50]:
        payload = row["payload"]
        examples.append({
            "primary_accession": row["sequence_accession"],
            "assembly_accession": row["assembly_accession"] or row["sequence_accession"],
            "organism_name": row["organism_name"],
            "biosample_accession": row["biosample_accession"],
            "country": _payload_value(payload, "Country"),
            "collection_date": _payload_value(payload, "Collection Date"),
            "host": _payload_value(payload, "Host_SD") or _payload_value(payload, "host"),
            "host_context": _payload_value(payload, "Host_Context_SD"),
            "isolation_source": _payload_value(payload, "Isolation_Source_SD") or _payload_value(payload, "isolation_source"),
            "sample_type": _payload_value(payload, "Sample_Type_SD"),
            "sample_material": _payload_value(payload, "Sample_Material_SD"),
            "environment_medium": _payload_value(payload, "Environment_Medium_SD"),
            "environment_broad": _payload_value(payload, "Environment_Broad_Scale_SD"),
            "environment_local": _payload_value(payload, "Environment_Local_Scale_SD"),
            "isolation_site": _payload_value(payload, "Isolation_Site_SD"),
            "assembly_level": row["genome_completeness"],
            "molecule_type": row["molecule_type"],
            "segment": row["segment"],
        })
    species_labels = {
        label["name"].casefold()
        for row in rows
        for label in _virus_taxon_labels_for_organism(row["organism_name"])
        if label["rank"] == "species"
    }
    year_start, year_end = _domain_year_span(rows)
    complete_count = sum(1 for row in rows if row["genome_completeness"].casefold() in {"complete", "complete genome"})
    standardized_coverage = [
        _domain_standardized_coverage(rows, "Virus_Primary_Accession", "Virus_Primary_Accession", "Virus accession"),
        _domain_standardized_coverage(rows, "Virus_Molecule_Type", "Virus_Molecule_Type", "Molecule type"),
        _domain_standardized_coverage(rows, "Virus_Segment", "Virus_Segment", "Segment"),
        _domain_standardized_coverage(rows, "Virus_Genome_Completeness", "Virus_Genome_Completeness", "Genome completeness"),
        _domain_standardized_coverage(rows, "Assembly BioSample Accession", "Assembly BioSample Accession", "BioSample"),
    ]
    completeness_rows = _domain_completeness_rows(rows, [
        "Virus_Primary_Accession",
        "Virus_Molecule_Type",
        "Virus_Segment",
        "Virus_Genome_Completeness",
        "Assembly BioSample Accession",
        "Country",
        "Collection Date",
    ])
    return {
        "domain_key": "virus",
        "snapshot_id": snapshot_id,
        "rank": rank,
        "rank_label": "Genus" if rank == "genus" else "Species",
        "name": normalized_name,
        "row_count": len(rows),
        "public_enabled": False,
        "release_locked": True,
        "record_label": "hidden viral sequence records",
        "summary_metrics": {
            "distinct_species_count": len(species_labels),
            "distinct_country_count": _payload_distinct_count(rows, "Country"),
            "year_start": year_start,
            "year_end": year_end,
            "complete_genome_count": complete_count,
            "complete_genome_percent": _percent(complete_count, len(rows)),
            "standardized_profile": "virus_hidden_v1",
            "release_status": "locked_admin_hidden",
        },
        "standardized_coverage": standardized_coverage,
        "completeness_rows": completeness_rows,
        "domain_profiles": [{"value": "virus_hidden_v1", "count": len(rows)}],
        "release_statuses": [{"value": "locked_admin_hidden", "count": len(rows)}],
        "top_countries": _top_payload_values(rows, "Country"),
        "top_hosts": _top_payload_values(rows, "Host_SD"),
        "top_host_contexts": _top_payload_values(rows, "Host_Context_SD"),
        "top_host_diseases": _top_payload_values(rows, "Host_Disease_SD"),
        "top_host_health_states": _top_payload_values(rows, "Host_Health_State_SD"),
        "top_isolation_sources": _top_payload_values(rows, "Isolation_Source_SD"),
        "top_sample_types": _top_payload_values(rows, "Sample_Type_SD"),
        "top_sample_materials": _top_payload_values(rows, "Sample_Material_SD"),
        "top_environment_media": _top_payload_values(rows, "Environment_Medium_SD"),
        "top_environment_broad": _top_payload_values(rows, "Environment_Broad_Scale_SD"),
        "top_environment_local": _top_payload_values(rows, "Environment_Local_Scale_SD"),
        "top_isolation_sites": _top_payload_values(rows, "Isolation_Site_SD"),
        "top_assembly_levels": _top_payload_values(rows, "Virus_Genome_Completeness"),
        "top_molecule_types": _top_payload_values(rows, "Virus_Molecule_Type"),
        "examples": examples,
        "presentation_notes": [
            "Admin-only hidden Virus sequence report; public routes remain disabled.",
            "Rows come from the Virus sequence/genome-group model, not the bacterial or archaeal assembly model.",
            "Host relationships are stored separately as taxon relationships and do not change the Virus record domain.",
        ],
    }


def _virus_sequence_taxon_metadata_csv(rank: str, name: str, *, snapshot_id: str | None = None) -> dict[str, Any] | None:
    snapshot_id, rows = _virus_sequence_rows_for_taxon(rank, name, snapshot_id)
    if not snapshot_id or not rows:
        return None
    normalized_name = normalize_taxon_label(name)
    export_rows: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for row in rows:
        export_rows.append((
            {
                "sequence_accession": row["sequence_accession"],
                "assembly_accession": row["assembly_accession"],
                "organism_name": row["organism_name"],
                "tax_id": row["tax_id"],
                "biosample_accession": row["biosample_accession"],
                "molecule_type": row["molecule_type"],
                "segment": row["segment"],
                "genome_completeness": row["genome_completeness"],
                "fetchm_domain_key": "virus",
                "fetchm_snapshot_id": snapshot_id,
                "fetchm_visibility": "admin_hidden",
                "fetchm_public_enabled": "false",
            },
            row["payload"],
        ))
    base_columns = [
        "sequence_accession",
        "assembly_accession",
        "organism_name",
        "tax_id",
        "biosample_accession",
        "molecule_type",
        "segment",
        "genome_completeness",
        "fetchm_domain_key",
        "fetchm_snapshot_id",
        "fetchm_visibility",
        "fetchm_public_enabled",
    ]
    payload_columns = sorted({key for _base, payload in export_rows for key in payload}, key=lambda item: item.casefold())
    columns = base_columns + [column for column in payload_columns if column not in base_columns]
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    for base, payload in export_rows:
        csv_row = dict(payload)
        csv_row.update(base)
        writer.writerow(csv_row)
    filename = f"virus_{rank}_{_safe_domain_export_label(normalized_name)}_metadata.csv"
    return {
        "filename": filename,
        "content": buffer.getvalue(),
        "row_count": len(export_rows),
        "snapshot_id": snapshot_id,
        "domain_key": "virus",
        "rank": rank,
        "name": normalized_name,
    }

def domain_taxon_search_results(
    domain_key: str,
    query: str,
    *,
    snapshot_id: str | None = None,
    limit: int = 20,
) -> list[dict[str, Any]]:
    key = normalize_domain_pipeline_key(domain_key)
    cleaned = normalize_taxon_label(query)
    if len(cleaned) < 2:
        return []
    if key == "virus":
        return _virus_sequence_taxon_search_results(cleaned, snapshot_id=snapshot_id, limit=limit)
    if not snapshot_id:
        latest = latest_domain_inventory_snapshot(key)
        if latest is None:
            return []
        snapshot_id = str(latest["snapshot_id"] or "")
    query_key = cleaned.casefold()
    like_value = f"%{query_key}%"
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT m.assembly_accession,
                   COALESCE(NULLIF(s.standardized_payload->>'Organism Name', ''), m.organism_name) AS organism_name
            FROM domain_inventory_membership AS i
            JOIN domain_assembly_master AS m
              ON m.domain_key = i.domain_key AND m.assembly_accession = i.assembly_accession
            LEFT JOIN domain_assembly_standardization AS s
              ON s.domain_key = i.domain_key AND s.assembly_accession = i.assembly_accession
            WHERE i.domain_key = %s AND i.snapshot_id = %s
              AND lower(COALESCE(NULLIF(s.standardized_payload->>'Organism Name', ''), m.organism_name, '')) LIKE %s
            ORDER BY m.assembly_accession
            LIMIT 20000
            """,
            (key, snapshot_id, like_value),
        ).fetchall()
    for row in rows:
        organism = str(row[1] or "")
        for label in domain_taxon_labels_for_organism(organism):
            name = label["name"]
            name_key = name.casefold()
            if query_key not in name_key:
                continue
            group_key = (label["rank"], name_key)
            item = grouped.setdefault(
                group_key,
                {
                    "domain_key": key,
                    "snapshot_id": snapshot_id,
                    "rank": label["rank"],
                    "name": name,
                    "genome_count": 0,
                    "public_enabled": False,
                    "release_locked": True,
                },
            )
            item["genome_count"] = int(item["genome_count"] or 0) + 1
    rank_priority = {"genus": 0, "species": 1}
    results = list(grouped.values())
    results.sort(
        key=lambda item: (
            0 if str(item["name"]).casefold().startswith(query_key) else 1,
            rank_priority.get(str(item["rank"]), 9),
            -int(item["genome_count"] or 0),
            str(item["name"]).casefold(),
        )
    )
    return results[:max(1, int(limit))]


def _top_payload_values(rows: list[dict[str, Any]], field: str, *, limit: int = 10) -> list[dict[str, Any]]:
    counts: dict[str, int] = {}
    for row in rows:
        value = _payload_value(row.get("payload"), field)
        if not value:
            continue
        counts[value] = counts.get(value, 0) + 1
    return [
        {"value": value, "count": count}
        for value, count in sorted(counts.items(), key=lambda item: (-item[1], item[0].casefold()))[:limit]
    ]


def _payload_distinct_count(rows: list[dict[str, Any]], field: str) -> int:
    values = {
        _payload_value(row.get("payload"), field).casefold()
        for row in rows
        if _payload_value_present(row.get("payload"), field)
    }
    return len(values)


def _domain_standardized_coverage(rows: list[dict[str, Any]], raw_field: str, standardized_field: str, label: str) -> dict[str, Any]:
    total = len(rows)
    raw_present = sum(1 for row in rows if _payload_value_present(row.get("payload"), raw_field))
    standardized_present = sum(1 for row in rows if _payload_value_present(row.get("payload"), standardized_field))
    return {
        "label": label,
        "raw_field": raw_field,
        "standardized_field": standardized_field,
        "raw_present": raw_present,
        "standardized_present": standardized_present,
        "raw_percent": _percent(raw_present, total),
        "standardized_percent": _percent(standardized_present, total),
        "recovered": max(0, standardized_present - raw_present),
    }


def _domain_completeness_rows(rows: list[dict[str, Any]], fields: list[str]) -> list[dict[str, Any]]:
    total = len(rows)
    output: list[dict[str, Any]] = []
    for field in fields:
        present = sum(1 for row in rows if _payload_value_present(row.get("payload"), field))
        output.append({
            "field": field,
            "present": present,
            "missing": max(0, total - present),
            "present_percent": _percent(present, total),
        })
    return output


def _domain_year_span(rows: list[dict[str, Any]]) -> tuple[int | None, int | None]:
    years: list[int] = []
    for row in rows:
        value = _payload_value(row.get("payload"), "Collection Date")
        match = re.search(r"\b((?:19|20)\d{2})\b", value)
        if match:
            years.append(int(match.group(1)))
    if not years:
        return None, None
    return min(years), max(years)


def domain_taxon_report(domain_key: str, rank: str, name: str, *, snapshot_id: str | None = None) -> dict[str, Any] | None:
    key = normalize_domain_pipeline_key(domain_key)
    rank = str(rank or "").strip().lower()
    if rank not in {"genus", "species"}:
        raise ValueError(f"Unsupported hidden domain taxon rank: {rank!r}")
    normalized_name = normalize_taxon_label(name)
    if not normalized_name:
        return None
    if key == "virus":
        return _virus_sequence_taxon_report(rank, normalized_name, snapshot_id=snapshot_id)
    if not snapshot_id:
        latest = latest_domain_inventory_snapshot(key)
        if latest is None:
            return None
        snapshot_id = str(latest["snapshot_id"] or "")
    # Prefilter with contains-match, then enforce the exact parsed taxon label below.
    # This keeps Candidatus/provisional labels searchable by canonical genus/species.
    name_filter = f"%{normalized_name.casefold()}%"
    rows: list[dict[str, Any]] = []
    with connect() as connection:
        db_rows = connection.execute(
            """
            SELECT m.assembly_accession, m.organism_name, m.tax_id, m.species_tax_id,
                   m.biosample_accession, s.standardized_payload
            FROM domain_inventory_membership AS i
            JOIN domain_assembly_master AS m
              ON m.domain_key = i.domain_key AND m.assembly_accession = i.assembly_accession
            LEFT JOIN domain_assembly_standardization AS s
              ON s.domain_key = i.domain_key AND s.assembly_accession = i.assembly_accession
            WHERE i.domain_key = %s AND i.snapshot_id = %s
              AND lower(COALESCE(NULLIF(s.standardized_payload->>'Organism Name', ''), m.organism_name, '')) LIKE %s
            ORDER BY m.assembly_accession
            LIMIT 50000
            """,
            (key, snapshot_id, name_filter),
        ).fetchall()
    for db_row in db_rows:
        payload = db_row[5] if isinstance(db_row[5], dict) else {}
        organism = _payload_value(payload, "Organism Name") or str(db_row[1] or "")
        labels = domain_taxon_labels_for_organism(organism)
        if not any(label["rank"] == rank and label["name"].casefold() == normalized_name.casefold() for label in labels):
            continue
        rows.append({
            "assembly_accession": str(db_row[0] or ""),
            "organism_name": organism,
            "tax_id": int(db_row[2] or 0),
            "species_tax_id": int(db_row[3] or 0),
            "biosample_accession": str(db_row[4] or _payload_value(payload, "Assembly BioSample Accession")),
            "payload": payload,
        })
    if not rows:
        return None
    examples = []
    for row in rows[:50]:
        payload = row["payload"]
        examples.append({
            "assembly_accession": row["assembly_accession"],
            "organism_name": row["organism_name"],
            "biosample_accession": row["biosample_accession"],
            "country": _payload_value(payload, "Country"),
            "collection_date": _payload_value(payload, "Collection Date"),
            "host": _payload_value(payload, "Host_SD") or _payload_value(payload, "Host"),
            "host_context": _payload_value(payload, "Host_Context_SD"),
            "isolation_source": _payload_value(payload, "Isolation_Source_SD") or _payload_value(payload, "Isolation Source"),
            "sample_type": _payload_value(payload, "Sample_Type_SD") or _payload_value(payload, "Sample Type"),
            "sample_material": _payload_value(payload, "Sample_Material_SD"),
            "environment_medium": _payload_value(payload, "Environment_Medium_SD"),
            "environment_broad": _payload_value(payload, "Environment_Broad_Scale_SD"),
            "environment_local": _payload_value(payload, "Environment_Local_Scale_SD"),
            "isolation_site": _payload_value(payload, "Isolation_Site_SD"),
            "assembly_level": _payload_value(payload, "Assembly Level"),
        })
    species_labels = {
        label["name"].casefold()
        for row in rows
        for label in domain_taxon_labels_for_organism(row["organism_name"])
        if label["rank"] == "species"
    }
    year_start, year_end = _domain_year_span(rows)
    complete_genome_count = sum(
        1
        for row in rows
        if _payload_value(row.get("payload"), "Assembly Level").casefold() == "complete genome"
    )
    standardized_coverage = [
        _domain_standardized_coverage(rows, "Host", "Host_SD", "Host"),
        _domain_standardized_coverage(rows, "Isolation Source", "Isolation_Source_SD", "Isolation source"),
        _domain_standardized_coverage(rows, "Sample Type", "Sample_Type_SD", "Sample type"),
        _domain_standardized_coverage(rows, "Environment Medium", "Environment_Medium_SD", "Environment medium"),
        _domain_standardized_coverage(rows, "Environment (Broad Scale)", "Environment_Broad_Scale_SD", "Broad environment"),
        _domain_standardized_coverage(rows, "Environment (Local Scale)", "Environment_Local_Scale_SD", "Local environment"),
    ]
    completeness_rows = _domain_completeness_rows(rows, [
        "Country",
        "Geographic Location",
        "Collection Date",
        "Assembly Level",
        "Host_SD",
        "Isolation_Source_SD",
        "Sample_Type_SD",
        "Environment_Medium_SD",
        "Environment_Broad_Scale_SD",
        "Environment_Local_Scale_SD",
        "Sample_Material_SD",
    ])
    domain_profiles = _top_payload_values(rows, "FetchM_Domain_Profile", limit=5)
    release_statuses = _top_payload_values(rows, "FetchM_Public_Release_Status", limit=5)
    return {
        "domain_key": key,
        "snapshot_id": snapshot_id,
        "rank": rank,
        "rank_label": "Genus" if rank == "genus" else "Species",
        "name": normalized_name,
        "row_count": len(rows),
        "public_enabled": False,
        "release_locked": True,
        "summary_metrics": {
            "distinct_species_count": len(species_labels),
            "distinct_country_count": _payload_distinct_count(rows, "Country"),
            "year_start": year_start,
            "year_end": year_end,
            "complete_genome_count": complete_genome_count,
            "complete_genome_percent": _percent(complete_genome_count, len(rows)),
            "standardized_profile": domain_profiles[0]["value"] if domain_profiles else "",
            "release_status": release_statuses[0]["value"] if release_statuses else "locked_admin_hidden",
        },
        "standardized_coverage": standardized_coverage,
        "completeness_rows": completeness_rows,
        "domain_profiles": domain_profiles,
        "release_statuses": release_statuses,
        "top_countries": _top_payload_values(rows, "Country"),
        "top_hosts": _top_payload_values(rows, "Host_SD"),
        "top_host_contexts": _top_payload_values(rows, "Host_Context_SD"),
        "top_host_diseases": _top_payload_values(rows, "Host_Disease_SD"),
        "top_host_health_states": _top_payload_values(rows, "Host_Health_State_SD"),
        "top_isolation_sources": _top_payload_values(rows, "Isolation_Source_SD"),
        "top_sample_types": _top_payload_values(rows, "Sample_Type_SD"),
        "top_sample_materials": _top_payload_values(rows, "Sample_Material_SD"),
        "top_environment_media": _top_payload_values(rows, "Environment_Medium_SD"),
        "top_environment_broad": _top_payload_values(rows, "Environment_Broad_Scale_SD"),
        "top_environment_local": _top_payload_values(rows, "Environment_Local_Scale_SD"),
        "top_isolation_sites": _top_payload_values(rows, "Isolation_Site_SD"),
        "top_assembly_levels": _top_payload_values(rows, "Assembly Level"),
        "examples": examples,
        "presentation_notes": [
            f"Admin-only hidden {domain_pipeline_config(key)['label']} report; public routes remain disabled.",
            f"Rows use the {domain_pipeline_config(key).get('profile', f'{key}_hidden_v1')} profile while reusing shared normalization primitives.",
            "Domain-specific biological thresholds and public release remain blocked pending separate review.",
        ],
    }


def _safe_domain_export_label(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", value.strip()).strip("-._")
    return cleaned[:120] or "taxon"


def domain_taxon_metadata_csv(domain_key: str, rank: str, name: str, *, snapshot_id: str | None = None) -> dict[str, Any] | None:
    """Build an admin-only standardized metadata CSV for a hidden domain taxon."""
    key = normalize_domain_pipeline_key(domain_key)
    rank = str(rank or "").strip().lower()
    if rank not in {"genus", "species"}:
        raise ValueError(f"Unsupported hidden domain taxon rank: {rank!r}")
    normalized_name = normalize_taxon_label(name)
    if not normalized_name:
        return None
    if key == "virus":
        return _virus_sequence_taxon_metadata_csv(rank, normalized_name, snapshot_id=snapshot_id)
    if not snapshot_id:
        latest = latest_domain_inventory_snapshot(key)
        if latest is None:
            return None
        snapshot_id = str(latest["snapshot_id"] or "")
    name_filter = f"%{normalized_name.casefold()}%"
    export_rows: list[tuple[dict[str, Any], dict[str, Any]]] = []
    with connect() as connection:
        db_rows = connection.execute(
            """
            SELECT m.assembly_accession, m.organism_name, m.tax_id, m.species_tax_id,
                   m.biosample_accession, s.standardized_payload
            FROM domain_inventory_membership AS i
            JOIN domain_assembly_master AS m
              ON m.domain_key = i.domain_key AND m.assembly_accession = i.assembly_accession
            LEFT JOIN domain_assembly_standardization AS s
              ON s.domain_key = i.domain_key AND s.assembly_accession = i.assembly_accession
            WHERE i.domain_key = %s AND i.snapshot_id = %s
              AND lower(COALESCE(NULLIF(s.standardized_payload->>'Organism Name', ''), m.organism_name, '')) LIKE %s
            ORDER BY m.assembly_accession
            LIMIT 50000
            """,
            (key, snapshot_id, name_filter),
        ).fetchall()
    for db_row in db_rows:
        payload = db_row[5] if isinstance(db_row[5], dict) else {}
        organism = _payload_value(payload, "Organism Name") or str(db_row[1] or "")
        labels = domain_taxon_labels_for_organism(organism)
        if not any(label["rank"] == rank and label["name"].casefold() == normalized_name.casefold() for label in labels):
            continue
        export_rows.append((
            {
                "assembly_accession": str(db_row[0] or ""),
                "organism_name": organism,
                "tax_id": int(db_row[2] or 0),
                "species_tax_id": int(db_row[3] or 0),
                "biosample_accession": str(db_row[4] or _payload_value(payload, "Assembly BioSample Accession")),
                "fetchm_domain_key": key,
                "fetchm_snapshot_id": snapshot_id,
                "fetchm_visibility": "admin_hidden",
                "fetchm_public_enabled": "false",
            },
            payload,
        ))
    if not export_rows:
        return None
    base_columns = [
        "assembly_accession",
        "organism_name",
        "tax_id",
        "species_tax_id",
        "biosample_accession",
        "fetchm_domain_key",
        "fetchm_snapshot_id",
        "fetchm_visibility",
        "fetchm_public_enabled",
    ]
    payload_columns = sorted({key for _base, payload in export_rows for key in payload}, key=lambda item: item.casefold())
    columns = base_columns + [column for column in payload_columns if column not in base_columns]
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    for base, payload in export_rows:
        row = dict(payload)
        row.update(base)
        writer.writerow(row)
    filename = f"{key}_{rank}_{_safe_domain_export_label(normalized_name)}_metadata.csv"
    return {
        "filename": filename,
        "content": buffer.getvalue(),
        "row_count": len(export_rows),
        "snapshot_id": snapshot_id,
        "domain_key": key,
        "rank": rank,
        "name": normalized_name,
    }


def active_domain_pipeline_task(domain_key: str, connection: Any | None = None) -> tuple[str, str, str] | None:
    key = normalize_domain_pipeline_key(domain_key)
    query = """
        SELECT snapshot_id, status, task_type FROM (
            SELECT snapshot_id, status, requested_at, 'inventory' AS task_type
            FROM domain_inventory_task
            WHERE domain_key = %s AND status IN ('pending', 'running')
            UNION ALL
            SELECT snapshot_id, status, requested_at, 'metadata_fetch' AS task_type
            FROM domain_metadata_fetch_task
            WHERE domain_key = %s AND status IN ('pending', 'running')
        ) active_tasks ORDER BY requested_at ASC LIMIT 1
    """
    if connection is not None:
        row = connection.execute(query, (key, key)).fetchone()
    else:
        bootstrap_schema()
        with connect() as owned_connection:
            row = owned_connection.execute(query, (key, key)).fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1]), str(row[2])


def queue_domain_inventory_task(
    domain_key: str,
    requested_by: str | None = None,
    *,
    continue_after: bool = False,
    snapshot_id: str | None = None,
) -> tuple[str | None, str | None]:
    key = normalize_domain_pipeline_key(domain_key)
    snapshot_id = snapshot_id or default_domain_snapshot_id(key)
    bootstrap_schema()
    with connect() as connection:
        active = active_domain_pipeline_task(key, connection)
        if active is not None:
            return None, f"Hidden {key} pipeline task for {active[0]} is already {active[1]}."
        connection.execute(
            """
            INSERT INTO domain_inventory_task (domain_key, snapshot_id, status, requested_by, requested_at, continue_after)
            VALUES (%s, %s, 'pending', %s, %s, %s)
            ON CONFLICT (domain_key, snapshot_id) DO UPDATE SET
                status = CASE WHEN domain_inventory_task.status IN ('failed') THEN 'pending' ELSE domain_inventory_task.status END,
                requested_at = CASE WHEN domain_inventory_task.status IN ('failed') THEN EXCLUDED.requested_at ELSE domain_inventory_task.requested_at END,
                requested_by = COALESCE(EXCLUDED.requested_by, domain_inventory_task.requested_by),
                continue_after = EXCLUDED.continue_after,
                error = CASE WHEN domain_inventory_task.status IN ('failed') THEN NULL ELSE domain_inventory_task.error END
            """,
            (key, snapshot_id, requested_by, utc_now(), bool(continue_after)),
        )
        connection.commit()
    return snapshot_id, None


def claim_domain_inventory_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, domain_key, snapshot_id, continue_after
            FROM domain_inventory_task
            WHERE status = 'pending'
            ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE domain_inventory_task SET status = 'running', claimed_by = %s, claimed_at = %s WHERE id = %s",
            (worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {"id": int(row[0]), "domain_key": str(row[1]), "snapshot_id": str(row[2]), "continue_after": bool(row[3])}


def finish_domain_inventory_task(task_id: int, status: str, error: str | None = None, summary: dict[str, Any] | None = None) -> None:
    with connect() as connection:
        connection.execute(
            """
            UPDATE domain_inventory_task
            SET status = %s, completed_at = %s, error = %s, summary_json = %s
            WHERE id = %s
            """,
            (status, utc_now(), error[:4000] if error else None, Jsonb(summary or {}), task_id),
        )
        connection.commit()


def queue_domain_metadata_fetch_task(
    domain_key: str,
    requested_by: str | None = None,
    *,
    snapshot_id: str | None = None,
    continue_after: bool = False,
    refetch_all: bool = False,
) -> tuple[str | None, str | None]:
    key = normalize_domain_pipeline_key(domain_key)
    bootstrap_schema()
    if not snapshot_id:
        latest = latest_domain_inventory_snapshot(key)
        if latest is None:
            return None, f"No hidden {key} inventory snapshot is available."
        snapshot_id = str(latest["snapshot_id"] or "")
    with connect() as connection:
        active = active_domain_pipeline_task(key, connection)
        if active is not None:
            return None, f"Hidden {key} pipeline task for {active[0]} is already {active[1]}."
        inventory = connection.execute(
            "SELECT status FROM domain_inventory_snapshot WHERE domain_key = %s AND snapshot_id = %s",
            (key, snapshot_id),
        ).fetchone()
        if inventory is None or str(inventory[0]) != "completed":
            return None, f"Hidden {key} inventory snapshot is not completed."
        connection.execute(
            """
            INSERT INTO domain_metadata_fetch_task (
                domain_key, snapshot_id, status, requested_by, requested_at, continue_after, refetch_all
            ) VALUES (%s, %s, 'pending', %s, %s, %s, %s)
            """,
            (key, snapshot_id, requested_by, utc_now(), bool(continue_after), bool(refetch_all)),
        )
        connection.commit()
    return snapshot_id, None


def claim_domain_metadata_fetch_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, domain_key, snapshot_id, continue_after, refetch_all
            FROM domain_metadata_fetch_task
            WHERE status = 'pending'
            ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE domain_metadata_fetch_task SET status = 'running', claimed_by = %s, claimed_at = %s WHERE id = %s",
            (worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {
            "id": int(row[0]),
            "domain_key": str(row[1]),
            "snapshot_id": str(row[2]),
            "continue_after": bool(row[3]),
            "refetch_all": bool(row[4]),
        }


def finish_domain_metadata_fetch_task(task_id: int, status: str, error: str | None = None, summary: dict[str, Any] | None = None) -> None:
    with connect() as connection:
        connection.execute(
            """
            UPDATE domain_metadata_fetch_task
            SET status = %s, completed_at = %s, error = %s, summary_json = %s
            WHERE id = %s
            """,
            (status, utc_now(), error[:4000] if error else None, Jsonb(summary or {}), task_id),
        )
        connection.commit()


def latest_domain_metadata_fetch_task(domain_key: str) -> dict[str, Any] | None:
    key = normalize_domain_pipeline_key(domain_key)
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT snapshot_id, status, requested_at, claimed_at, completed_at, error, summary_json, refetch_all
            FROM domain_metadata_fetch_task
            WHERE domain_key = %s
            ORDER BY requested_at DESC LIMIT 1
            """,
            (key,),
        ).fetchone()
    if row is None:
        return None
    return {
        "domain_key": key,
        "snapshot_id": row[0],
        "status": row[1],
        "requested_at": row[2],
        "claimed_at": row[3],
        "completed_at": row[4],
        "error": row[5],
        "summary": dict(row[6] or {}),
        "refetch_all": bool(row[7]),
    }


def active_canonical_pipeline_task(connection: Any | None = None) -> tuple[str, str, str] | None:
    """Return the oldest staged canonical operation still in progress."""
    query = """
        SELECT snapshot_id, status, task_type FROM (
            SELECT snapshot_id, status, requested_at, 'inventory' AS task_type FROM canonical_inventory_task WHERE status IN ('pending', 'running')
            UNION ALL
            SELECT snapshot_id, status, requested_at, 'metadata_seed' AS task_type FROM canonical_metadata_seed_task WHERE status IN ('pending', 'running')
            UNION ALL
            SELECT snapshot_id, status, requested_at, 'metadata_fetch' AS task_type FROM canonical_metadata_fetch_task WHERE status IN ('pending', 'running')
            UNION ALL
            SELECT snapshot_id, status, requested_at, 'metadata_restandardization' AS task_type FROM canonical_metadata_restandardization_task WHERE status IN ('pending', 'running')
            UNION ALL
            SELECT snapshot_id, status, requested_at, 'partitions' AS task_type FROM canonical_partition_task WHERE status IN ('pending', 'running')
        ) active_tasks ORDER BY requested_at ASC LIMIT 1
    """
    if connection is not None:
        row = connection.execute(query).fetchone()
    else:
        bootstrap_schema()
        with connect() as owned_connection:
            row = owned_connection.execute(query).fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1]), str(row[2])


# Finished again from the start without harm. The other two save the labels first and compare with the first attempt, so a person decides.
REPEATABLE_TASKS = {
    'canonical_inventory_task': 'TRUE', 'canonical_metadata_seed_task': 'TRUE', 'canonical_metadata_fetch_task': 'NOT refetch_all',
    'canonical_partition_task': 'TRUE', 'canonical_metadata_restandardization_task': 'FALSE', 'domain_inventory_task': 'TRUE', 'domain_metadata_fetch_task': 'NOT refetch_all',
}
MOST_INTERRUPTIONS = 3


def recover_interrupted_tasks() -> dict[str, list[str]]:
    """Free the tasks that a power cut or restart left marked as running; they would block every later refresh.

    Only for the start of the one worker that runs these tasks: whatever is marked as running then has no process any more.
    """
    bootstrap_schema()
    result: dict[str, list[str]] = {'again': [], 'failed': []}
    with connect() as connection:
        for table, repeatable in REPEATABLE_TASKS.items():
            for task_id, snapshot_id, error, again in connection.execute(
                f"SELECT id, snapshot_id, error, {repeatable} FROM {table} WHERE status = 'running' ORDER BY id FOR UPDATE"
            ).fetchall():
                found = re.search(r'Interrupted (\d+) times?', str(error or ''))
                times = int(found[1]) + 1 if found else 1
                note = f"Interrupted {times} time{'s' if times > 1 else ''}: the server or the worker stopped."
                again = bool(again) and times <= MOST_INTERRUPTIONS
                connection.execute(
                    f"UPDATE {table} SET status = %s, error = %s, claimed_by = NULL, claimed_at = NULL, completed_at = %s WHERE id = %s",
                    ('pending' if again else 'failed', note, None if again else utc_now(), task_id),
                )
                result['again' if again else 'failed'].append(f"{table}:{snapshot_id}")
        connection.commit()
    return result


def refresh_state() -> dict[str, Any] | None:
    """The latest refresh and its steps, as refresh_watch.next_step reads them. The caller adds what is published."""
    bootstrap_schema()
    with connect() as connection:
        latest = connection.execute(
            "SELECT snapshot_id, status, requested_by, requested_at, completed_at, continue_after, error FROM canonical_inventory_task ORDER BY requested_at DESC, id DESC LIMIT 1"
        ).fetchone()
        if latest is None:
            return None
        stages = connection.execute(
            """
            SELECT stage, status, completed_at, error FROM (
                SELECT 'metadata_seed' AS stage, status, requested_at, completed_at, error FROM canonical_metadata_seed_task WHERE snapshot_id = %(s)s
                UNION ALL SELECT 'metadata_fetch', status, requested_at, completed_at, error FROM canonical_metadata_fetch_task WHERE snapshot_id = %(s)s
                UNION ALL SELECT 'metadata_restandardization', status, requested_at, completed_at, error FROM canonical_metadata_restandardization_task WHERE snapshot_id = %(s)s
                UNION ALL SELECT 'partitions', status, requested_at, completed_at, error FROM canonical_partition_task WHERE snapshot_id = %(s)s
            ) steps ORDER BY requested_at
            """, {'s': latest[0]}).fetchall()
        # Automatic lists asked for since the last one that got as far as a finished taxonomy.
        tries = connection.execute(
            """
            SELECT COUNT(*) FROM canonical_inventory_task WHERE requested_by LIKE 'scheduled%' AND requested_at > COALESCE((
                SELECT MAX(i.requested_at) FROM canonical_inventory_task i JOIN canonical_partition_task p USING (snapshot_id) WHERE p.status = 'completed'
            ), '-infinity')
            """).fetchone()[0]
        active = active_canonical_pipeline_task(connection)
    now = utc_now()
    return {
        'snapshot_id': str(latest[0]), 'automatic': bool(latest[5]) and str(latest[2] or '').startswith('scheduled'), 'requested_at': latest[3], 'active': active is not None, 'tries': int(tries),
        'inventory': {'status': str(latest[1]), 'finished_at': latest[4] or now, 'error': latest[6]},
        'stages': [{'stage': str(row[0]), 'status': str(row[1]), 'finished_at': row[2] or now, 'error': row[3]} for row in stages],
    }


def snapshot_sizes() -> list[dict[str, Any]]:
    """Every list of genomes with its number of members, for housekeeping."""
    bootstrap_schema()
    busy = active_canonical_pipeline_task()
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT s.snapshot_id, s.status, COALESCE(m.members, 0) FROM bacterial_inventory_snapshot s
            LEFT JOIN (SELECT snapshot_id, COUNT(*) AS members FROM bacterial_inventory_membership GROUP BY snapshot_id) m USING (snapshot_id)
            """).fetchall()
    return [{'snapshot_id': str(row[0]), 'status': str(row[1]), 'members': int(row[2]), 'busy': busy is not None and busy[0] == str(row[0])} for row in rows]


def snapshot_accessions(snapshot_id: str) -> Iterator[str]:
    with connect() as connection, connection.cursor(name='snapshot_accessions') as cursor:
        cursor.itersize = 50000
        cursor.execute('SELECT assembly_accession FROM bacterial_inventory_membership WHERE snapshot_id = %s ORDER BY assembly_accession', (snapshot_id,))
        for row in cursor:
            yield str(row[0])


def remove_snapshot_members(snapshot_id: str) -> dict[str, int]:
    """Remove the membership, partition and taxonomy rows of one old list. The genomes, their labels and the summary of the list stay."""
    removed = {}
    with connect() as connection:
        for table in ('taxon_partition_membership', 'assembly_taxonomy_lineage', 'bacterial_inventory_membership'):
            removed[table] = connection.execute(f'DELETE FROM {table} WHERE snapshot_id = %s', (snapshot_id,)).rowcount
        connection.commit()
    return removed


def tidy_tables() -> None:
    """Without this the search takes seconds instead of a moment after millions of new rows."""
    with psycopg.connect(dataset_database_url(), connect_timeout=5, autocommit=True) as connection:
        for table in ('assembly_taxonomy_lineage', 'bacterial_inventory_membership', 'taxon_partition_membership', 'assembly_standardization', 'assembly_master'):
            connection.execute(f'VACUUM (ANALYZE, PARALLEL 0) {table}')


def new_genome_labels(snapshot_id: str, *, one_in: int = 50) -> dict[str, dict[str, int]]:
    """How many of the new genomes carry each main label, and the same for every fiftieth older one.

    Reading the labels of all genomes takes many minutes. 'before' holds sample counts; 'total' is exact.
    """
    names = {'country': 'Country', 'host': 'Host_SD', 'source': 'Source_Category_SD', 'year': 'Collection_Date_SD'}
    columns = ', '.join(f"COUNT(*) FILTER (WHERE COALESCE(r.\"{name}\", '') NOT IN ('', 'absent', 'unknown'))" for name in names.values())
    fields = ', '.join(f'"{name}" TEXT' for name in (*names.values(), 'Isolation_Source_SD_Method'))
    query = f"""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE r."Isolation_Source_SD_Method" = 'needs_review'), {columns}
        FROM bacterial_inventory_membership i JOIN assembly_master m USING (assembly_accession) JOIN assembly_standardization s USING (assembly_accession)
        CROSS JOIN LATERAL jsonb_to_record(s.standardized_payload) AS r ({fields})
        WHERE i.snapshot_id = %(snapshot)s AND """
    keys = ('genomes', 'unknown_words', *names)
    with connect() as connection:
        new = connection.execute(query + 'm.first_seen_snapshot_id = %(snapshot)s', {'snapshot': snapshot_id}).fetchone()
        old = connection.execute(query + 'm.first_seen_snapshot_id <> %(snapshot)s AND abs(hashtext(i.assembly_accession)::bigint) %% %(one_in)s = 0', {'snapshot': snapshot_id, 'one_in': one_in}).fetchone()
        total = connection.execute('SELECT COUNT(*) FROM bacterial_inventory_membership WHERE snapshot_id = %s', (snapshot_id,)).fetchone()[0]
    return {'new': dict(zip(keys, map(int, new))), 'before': dict(zip(keys, map(int, old))), 'total': int(total)}


def queue_inventory_task(requested_by: str | None = None, *, continue_after: bool = False) -> tuple[str | None, str | None]:
    bootstrap_schema()
    snapshot_id = utc_now().strftime('%Y%m%dT%H%M%SZ_genbank_bacteria_root')
    with connect() as connection:
        active = active_canonical_pipeline_task(connection)
        if active is not None:
            return None, f'Canonical inventory task {active[0]} is already {active[1]}.'
        connection.execute(
            "INSERT INTO canonical_inventory_task (snapshot_id, status, requested_by, requested_at, continue_after) VALUES (%s, 'pending', %s, %s, %s)",
            (snapshot_id, requested_by, utc_now(), bool(continue_after)),
        )
        connection.commit()
    return snapshot_id, None

def claim_inventory_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, snapshot_id, continue_after FROM canonical_inventory_task
            WHERE status = 'pending'
               OR (status = 'running' AND claimed_at < NOW() - INTERVAL '40 minutes')
            ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE canonical_inventory_task SET status = 'running', claimed_by = %s, claimed_at = %s WHERE id = %s",
            (worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {'id': int(row[0]), 'snapshot_id': str(row[1]), 'continue_after': bool(row[2])}

def finish_inventory_task(task_id: int, status: str, error: str | None = None) -> None:
    with connect() as connection:
        connection.execute(
            'UPDATE canonical_inventory_task SET status = %s, completed_at = %s, error = %s WHERE id = %s',
            (status, utc_now(), error[:4000] if error else None, task_id),
        )
        connection.commit()


def requeue_inventory_task(task_id: int, error: str | None = None) -> None:
    with connect() as connection:
        connection.execute(
            """
            UPDATE canonical_inventory_task
            SET status = 'pending', claimed_by = NULL, claimed_at = NULL, completed_at = NULL, error = %s
            WHERE id = %s
            """,
            (error[:4000] if error else None, task_id),
        )
        connection.commit()

def latest_inventory_task() -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            'SELECT snapshot_id, status, requested_at, completed_at, error FROM canonical_inventory_task ORDER BY requested_at DESC LIMIT 1'
        ).fetchone()
    if row is None:
        return None
    return {'snapshot_id': row[0], 'status': row[1], 'requested_at': row[2], 'completed_at': row[3], 'error': row[4]}

def latest_completed_inventory_snapshot() -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT snapshot_id, completed_at, root_unique_assemblies, source_database, canonical_accession_namespace
            FROM bacterial_inventory_snapshot
            WHERE status = 'completed'
            ORDER BY completed_at DESC NULLS LAST, requested_at DESC
            LIMIT 1
            """
        ).fetchone()
    if row is None:
        return None
    return {
        'snapshot_id': row[0], 'completed_at': row[1], 'root_unique_assemblies': int(row[2] or 0),
        'source_database': row[3], 'canonical_accession_namespace': row[4],
    }

def queue_partition_task(
    requested_by: str | None = None,
    *,
    snapshot_id: str | None = None,
    dataset_version_id: str | None = None,
) -> tuple[str | None, str | None]:
    bootstrap_schema()
    if not snapshot_id:
        latest = latest_completed_inventory_snapshot()
        if latest is None:
            return None, 'No completed canonical inventory snapshot is available.'
        snapshot_id = str(latest['snapshot_id'])
    if not dataset_version_id:
        dataset_version_id = f'canonical-root-preview-{snapshot_id}'
    with connect() as connection:
        active = active_canonical_pipeline_task(connection)
        if active is not None:
            return None, f'Canonical partition task for {active[0]} is already {active[1]}.'
        inventory = connection.execute(
            "SELECT status FROM bacterial_inventory_snapshot WHERE snapshot_id = %s",
            (snapshot_id,),
        ).fetchone()
        if inventory is None or str(inventory[0]) != 'completed':
            return None, 'Canonical inventory snapshot is not completed.'
        missing_standardized = int(connection.execute(
            """
            SELECT COUNT(*)
            FROM bacterial_inventory_membership AS i
            LEFT JOIN assembly_standardization AS s ON s.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s AND s.assembly_accession IS NULL
            """,
            (snapshot_id,),
        ).fetchone()[0] or 0)
        if missing_standardized:
            return None, f'Canonical metadata is incomplete: {missing_standardized:,} assemblies still require retrieval and standardization.'
        connection.execute(
            """
            INSERT INTO canonical_partition_task (snapshot_id, dataset_version_id, status, requested_by, requested_at)
            VALUES (%s, %s, 'pending', %s, %s)
            """,
            (snapshot_id, dataset_version_id, requested_by, utc_now()),
        )
        connection.commit()
    return snapshot_id, None

def claim_partition_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, snapshot_id, dataset_version_id, requested_by FROM canonical_partition_task
            WHERE status = 'pending' ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE canonical_partition_task SET status = 'running', claimed_by = %s, claimed_at = %s WHERE id = %s",
            (worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {'id': int(row[0]), 'snapshot_id': str(row[1]), 'dataset_version_id': str(row[2]), 'requested_by': str(row[3] or '')}

def finish_partition_task(task_id: int, status: str, error: str | None = None, summary: dict[str, Any] | None = None) -> None:
    with connect() as connection:
        connection.execute(
            'UPDATE canonical_partition_task SET status = %s, completed_at = %s, error = %s, summary_json = %s WHERE id = %s',
            (status, utc_now(), error[:4000] if error else None, Jsonb(summary or {}), task_id),
        )
        connection.commit()

def latest_partition_task() -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            'SELECT snapshot_id, dataset_version_id, status, requested_at, completed_at, error, summary_json FROM canonical_partition_task ORDER BY requested_at DESC LIMIT 1'
        ).fetchone()
    if row is None:
        return None
    return {
        'snapshot_id': row[0], 'dataset_version_id': row[1], 'status': row[2], 'requested_at': row[3],
        'completed_at': row[4], 'error': row[5], 'summary': dict(row[6] or {}),
    }

def queue_metadata_seed_task(
    requested_by: str | None = None,
    *,
    snapshot_id: str | None = None,
    sqlite_db_path: str | None = None,
    rule_fingerprint: str | None = None,
    continue_after: bool = False,
) -> tuple[str | None, str | None]:
    bootstrap_schema()
    if not snapshot_id:
        latest = latest_completed_inventory_snapshot()
        if latest is None:
            return None, 'No completed canonical inventory snapshot is available.'
        snapshot_id = str(latest['snapshot_id'])
    with connect() as connection:
        active = active_canonical_pipeline_task(connection)
        if active is not None:
            return None, f'Canonical metadata seed task for {active[0]} is already {active[1]}.'
        inventory = connection.execute(
            "SELECT status FROM bacterial_inventory_snapshot WHERE snapshot_id = %s",
            (snapshot_id,),
        ).fetchone()
        if inventory is None or str(inventory[0]) != 'completed':
            return None, 'Canonical inventory snapshot is not completed.'
        connection.execute(
            """
            INSERT INTO canonical_metadata_seed_task (
                snapshot_id, status, requested_by, requested_at, sqlite_db_path, rule_fingerprint, continue_after
            ) VALUES (%s, 'pending', %s, %s, %s, %s, %s)
            """,
            (snapshot_id, requested_by, utc_now(), sqlite_db_path, rule_fingerprint, bool(continue_after)),
        )
        connection.commit()
    return snapshot_id, None

def claim_metadata_seed_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, snapshot_id, sqlite_db_path, rule_fingerprint, continue_after FROM canonical_metadata_seed_task
            WHERE status = 'pending' ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE canonical_metadata_seed_task SET status = 'running', claimed_by = %s, claimed_at = %s WHERE id = %s",
            (worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {
            'id': int(row[0]), 'snapshot_id': str(row[1]),
            'sqlite_db_path': str(row[2] or ''), 'rule_fingerprint': str(row[3] or ''), 'continue_after': bool(row[4]),
        }

def finish_metadata_seed_task(task_id: int, status: str, error: str | None = None, summary: dict[str, Any] | None = None) -> None:
    with connect() as connection:
        connection.execute(
            'UPDATE canonical_metadata_seed_task SET status = %s, completed_at = %s, error = %s, summary_json = %s WHERE id = %s',
            (status, utc_now(), error[:4000] if error else None, Jsonb(summary or {}), task_id),
        )
        connection.commit()

def latest_metadata_seed_task() -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            'SELECT snapshot_id, status, requested_at, claimed_at, completed_at, error, summary_json FROM canonical_metadata_seed_task ORDER BY requested_at DESC LIMIT 1'
        ).fetchone()
    if row is None:
        return None
    return {
        'snapshot_id': row[0], 'status': row[1], 'requested_at': row[2], 'claimed_at': row[3],
        'completed_at': row[4], 'error': row[5], 'summary': dict(row[6] or {}),
    }

def queue_metadata_fetch_task(
    requested_by: str | None = None,
    *,
    snapshot_id: str | None = None,
    continue_after: bool = False,
    refetch_all: bool = False,
) -> tuple[str | None, str | None]:
    bootstrap_schema()
    if not snapshot_id:
        latest = latest_completed_inventory_snapshot()
        if latest is None:
            return None, 'No completed canonical inventory snapshot is available.'
        snapshot_id = str(latest['snapshot_id'])
    coverage = standardized_metadata_coverage(snapshot_id)
    if not refetch_all and not coverage['missing_standardized_assemblies']:
        return None, 'Canonical metadata coverage is already complete.'
    with connect() as connection:
        active = active_canonical_pipeline_task(connection)
        if active is not None:
            return None, f'Canonical missing-metadata fetch for {active[0]} is already {active[1]}.'
        connection.execute(
            "INSERT INTO canonical_metadata_fetch_task (snapshot_id, status, requested_by, requested_at, continue_after, refetch_all) VALUES (%s, 'pending', %s, %s, %s, %s)",
            (snapshot_id, requested_by, utc_now(), bool(continue_after), bool(refetch_all)),
        )
        connection.commit()
    return snapshot_id, None

def claim_metadata_fetch_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, snapshot_id, continue_after, refetch_all FROM canonical_metadata_fetch_task
            WHERE status = 'pending'
               OR (status = 'running' AND NOT refetch_all AND claimed_at < NOW() - INTERVAL '250 minutes')
            ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE canonical_metadata_fetch_task SET status = 'running', claimed_by = %s, claimed_at = %s WHERE id = %s",
            (worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {'id': int(row[0]), 'snapshot_id': str(row[1]), 'continue_after': bool(row[2]), 'refetch_all': bool(row[3])}

def finish_metadata_fetch_task(task_id: int, status: str, error: str | None = None, summary: dict[str, Any] | None = None) -> None:
    with connect() as connection:
        connection.execute(
            'UPDATE canonical_metadata_fetch_task SET status = %s, completed_at = %s, error = %s, summary_json = %s WHERE id = %s',
            (status, utc_now(), error[:4000] if error else None, Jsonb(summary or {}), task_id),
        )
        connection.commit()

def latest_metadata_fetch_task() -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            'SELECT snapshot_id, status, requested_at, claimed_at, completed_at, error, summary_json FROM canonical_metadata_fetch_task ORDER BY requested_at DESC LIMIT 1'
        ).fetchone()
    if row is None:
        return None
    return {
        'snapshot_id': row[0], 'status': row[1], 'requested_at': row[2], 'claimed_at': row[3],
        'completed_at': row[4], 'error': row[5], 'summary': dict(row[6] or {}),
    }

def queue_metadata_restandardization_task(
    requested_by: str | None = None,
    *,
    snapshot_id: str | None = None,
    rule_fingerprint: str | None = None,
    continue_after: bool = False,
) -> tuple[str | None, str | None]:
    bootstrap_schema()
    if not snapshot_id:
        latest = latest_completed_inventory_snapshot()
        if latest is None:
            return None, 'No completed canonical inventory snapshot is available.'
        snapshot_id = str(latest['snapshot_id'])
    with connect() as connection:
        active = active_canonical_pipeline_task(connection)
        if active is not None:
            return None, f'Canonical metadata re-standardization for {active[0]} is already {active[1]}.'
        inventory = connection.execute(
            'SELECT status FROM bacterial_inventory_snapshot WHERE snapshot_id = %s',
            (snapshot_id,),
        ).fetchone()
        if inventory is None or str(inventory[0]) != 'completed':
            return None, 'Canonical inventory snapshot is not completed.'
        coverage = standardized_metadata_coverage(snapshot_id)
        if not coverage['standardized_assemblies']:
            return None, 'No standardized canonical metadata exists yet; fetch or seed metadata first.'
        connection.execute(
            """
            INSERT INTO canonical_metadata_restandardization_task (
                snapshot_id, status, requested_by, requested_at, rule_fingerprint, continue_after
            ) VALUES (%s, 'pending', %s, %s, %s, %s)
            """,
            (snapshot_id, requested_by, utc_now(), rule_fingerprint, bool(continue_after)),
        )
        connection.commit()
    return snapshot_id, None


def claim_metadata_restandardization_task(worker_name: str) -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT id, snapshot_id, rule_fingerprint, continue_after
            FROM canonical_metadata_restandardization_task
            WHERE status = 'pending'
            ORDER BY requested_at ASC
            FOR UPDATE SKIP LOCKED LIMIT 1
            """
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            'UPDATE canonical_metadata_restandardization_task SET status = %s, claimed_by = %s, claimed_at = %s WHERE id = %s',
            ('running', worker_name, utc_now(), row[0]),
        )
        connection.commit()
        return {'id': int(row[0]), 'snapshot_id': str(row[1]), 'rule_fingerprint': str(row[2] or ''), 'continue_after': bool(row[3])}


def finish_metadata_restandardization_task(task_id: int, status: str, error: str | None = None, summary: dict[str, Any] | None = None) -> None:
    with connect() as connection:
        connection.execute(
            'UPDATE canonical_metadata_restandardization_task SET status = %s, completed_at = %s, error = %s, summary_json = %s WHERE id = %s',
            (status, utc_now(), error[:4000] if error else None, Jsonb(summary or {}), task_id),
        )
        connection.commit()


def latest_metadata_restandardization_task() -> dict[str, Any] | None:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT snapshot_id, status, requested_at, claimed_at, completed_at, rule_fingerprint, error, summary_json
            FROM canonical_metadata_restandardization_task
            ORDER BY requested_at DESC LIMIT 1
            """
        ).fetchone()
    if row is None:
        return None
    return {
        'snapshot_id': row[0], 'status': row[1], 'requested_at': row[2], 'claimed_at': row[3],
        'completed_at': row[4], 'rule_fingerprint': row[5], 'error': row[6], 'summary': dict(row[7] or {}),
    }


def inventory_accession_batch(snapshot_id: str, *, after_accession: str = "", limit: int = 100) -> list[str]:
    bootstrap_schema()
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT assembly_accession
            FROM bacterial_inventory_membership
            WHERE snapshot_id = %s AND assembly_accession > %s
            ORDER BY assembly_accession
            LIMIT %s
            """,
            (snapshot_id, after_accession, min(1000, max(1, int(limit)))),
        ).fetchall()
    return [str(row[0]) for row in rows]


def missing_standardized_accession_batch(snapshot_id: str, *, limit: int = 100) -> list[str]:
    bootstrap_schema()
    with connect() as connection:
        rows = connection.execute(
            """
            SELECT i.assembly_accession
            FROM bacterial_inventory_membership AS i
            LEFT JOIN assembly_standardization AS s ON s.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s AND s.assembly_accession IS NULL
            ORDER BY i.assembly_accession
            LIMIT %s
            """,
            (snapshot_id, min(1000, max(1, int(limit)))),
        ).fetchall()
    return [str(row[0]) for row in rows]

def start_inventory_snapshot(snapshot_id: str, invocation: str, datasets_version: str | None) -> None:
    bootstrap_schema()
    with connect() as connection:
        connection.execute(
            """
            INSERT INTO bacterial_inventory_snapshot (
                snapshot_id, status, requested_at, started_at, source_database,
                canonical_accession_namespace, taxon_id, invocation, datasets_version
            ) VALUES (%s, 'running', %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (snapshot_id) DO UPDATE SET
                status = 'running', started_at = EXCLUDED.started_at, completed_at = NULL,
                invocation = EXCLUDED.invocation, datasets_version = EXCLUDED.datasets_version, error = NULL
            """,
            (snapshot_id, utc_now(), utc_now(), CANONICAL_SOURCE_DATABASE, CANONICAL_ACCESSION_NAMESPACE, BACTERIA_TAXON_ID, invocation, datasets_version),
        )
        connection.commit()

def start_inventory_chunk(snapshot_id: str, chunk_key: str, released_after: str, released_before: str) -> None:
    with connect() as connection:
        connection.execute(
            """
            INSERT INTO canonical_inventory_chunk (
                snapshot_id, chunk_key, released_after, released_before, status, attempt_count, started_at
            ) VALUES (%s, %s, %s, %s, 'running', 1, %s)
            ON CONFLICT (snapshot_id, chunk_key) DO UPDATE SET
                status = 'running', attempt_count = canonical_inventory_chunk.attempt_count + 1,
                started_at = EXCLUDED.started_at, completed_at = NULL, error = NULL
            """,
            (snapshot_id, chunk_key, released_after, released_before, utc_now()),
        )
        connection.commit()

def completed_inventory_chunks(snapshot_id: str) -> set[str]:
    with connect() as connection:
        rows = connection.execute(
            "SELECT chunk_key FROM canonical_inventory_chunk WHERE snapshot_id = %s AND status = 'completed'",
            (snapshot_id,),
        ).fetchall()
    return {str(row[0]) for row in rows}

def finish_inventory_chunk(snapshot_id: str, chunk_key: str, status: str, *, raw_records: int = 0, canonical_records: int = 0, noncanonical_records: int = 0, duplicate_records: int = 0, error: str | None = None) -> None:
    with connect() as connection:
        connection.execute(
            """
            UPDATE canonical_inventory_chunk SET status = %s, completed_at = %s, raw_records = %s,
                   canonical_records = %s, noncanonical_records = %s, duplicate_records = %s, error = %s
            WHERE snapshot_id = %s AND chunk_key = %s
            """,
            (status, utc_now(), raw_records, canonical_records, noncanonical_records, duplicate_records, error[:4000] if error else None, snapshot_id, chunk_key),
        )
        connection.commit()

def inventory_chunk_progress(snapshot_id: str) -> dict[str, int]:
    with connect() as connection:
        row = connection.execute(
            """
            SELECT COUNT(*), COUNT(*) FILTER (WHERE status = 'completed'), COUNT(*) FILTER (WHERE status = 'failed'),
                   COALESCE(SUM(raw_records) FILTER (WHERE status = 'completed'), 0),
                   COALESCE(SUM(noncanonical_records) FILTER (WHERE status = 'completed'), 0),
                   COALESCE(SUM(duplicate_records) FILTER (WHERE status = 'completed'), 0)
            FROM canonical_inventory_chunk WHERE snapshot_id = %s
            """, (snapshot_id,),
        ).fetchone()
    return {'chunk_total': int(row[0] or 0), 'chunk_completed': int(row[1] or 0), 'chunk_failed': int(row[2] or 0), 'raw_records': int(row[3] or 0), 'noncanonical_records': int(row[4] or 0), 'duplicate_records': int(row[5] or 0)}

def start_inventory_page(snapshot_id: str, page_number: int, input_page_token: str | None) -> int:
    with connect() as connection:
        row = connection.execute(
            """
            INSERT INTO canonical_inventory_page (
                snapshot_id, page_number, input_page_token, status, attempt_count, started_at
            ) VALUES (%s, %s, %s, 'running', 1, %s)
            ON CONFLICT (snapshot_id, page_number) DO UPDATE SET
                status = 'running', attempt_count = canonical_inventory_page.attempt_count + 1,
                input_page_token = EXCLUDED.input_page_token, started_at = EXCLUDED.started_at,
                completed_at = NULL, error = NULL
            RETURNING attempt_count
            """,
            (snapshot_id, page_number, input_page_token, utc_now()),
        ).fetchone()
        connection.commit()
        return int(row[0])

def latest_inventory_page_checkpoint(snapshot_id: str) -> dict[str, Any] | None:
    with connect() as connection:
        row = connection.execute(
            """
            SELECT page_number, next_page_token, expected_total
            FROM canonical_inventory_page
            WHERE snapshot_id = %s AND status = 'completed'
            ORDER BY page_number DESC LIMIT 1
            """,
            (snapshot_id,),
        ).fetchone()
    if row is None:
        return None
    return {'page_number': int(row[0]), 'next_page_token': row[1], 'expected_total': int(row[2] or 0)}

def finish_inventory_page(snapshot_id: str, page_number: int, status: str, *, next_page_token: str | None = None, expected_total: int = 0, raw_records: int = 0, canonical_records: int = 0, noncanonical_records: int = 0, duplicate_records: int = 0, error: str | None = None) -> None:
    with connect() as connection:
        connection.execute(
            """
            UPDATE canonical_inventory_page SET status = %s, completed_at = %s, next_page_token = %s,
                   expected_total = %s, raw_records = %s, canonical_records = %s,
                   noncanonical_records = %s, duplicate_records = %s, error = %s
            WHERE snapshot_id = %s AND page_number = %s
            """,
            (status, utc_now(), next_page_token, expected_total or None, raw_records, canonical_records, noncanonical_records, duplicate_records, error[:4000] if error else None, snapshot_id, page_number),
        )
        connection.commit()

def inventory_page_progress(snapshot_id: str) -> dict[str, int]:
    with connect() as connection:
        row = connection.execute(
            """
            SELECT COUNT(*) FILTER (WHERE status = 'completed'), COUNT(*) FILTER (WHERE status = 'failed'),
                   COALESCE(MAX(expected_total), 0),
                   COALESCE(SUM(raw_records) FILTER (WHERE status = 'completed'), 0),
                   COALESCE(SUM(noncanonical_records) FILTER (WHERE status = 'completed'), 0),
                   COALESCE(SUM(duplicate_records) FILTER (WHERE status = 'completed'), 0)
            FROM canonical_inventory_page WHERE snapshot_id = %s
            """, (snapshot_id,),
        ).fetchone()
    expected_total = int(row[2] or 0)
    return {
        'page_completed': int(row[0] or 0), 'page_failed': int(row[1] or 0),
        'expected_total': expected_total, 'expected_pages': (expected_total + 999) // 1000 if expected_total else 0,
        'raw_records': int(row[3] or 0), 'noncanonical_records': int(row[4] or 0),
        'duplicate_records': int(row[5] or 0),
    }

def nested_value(payload: dict[str, Any], *paths: tuple[str, ...]) -> Any:
    for path in paths:
        value: Any = payload
        for key in path:
            if not isinstance(value, dict):
                value = None
                break
            value = value.get(key)
        if value not in (None, ''):
            return value
    return None

def normalized_inventory_record(payload: dict[str, Any]) -> dict[str, Any]:
    accession = str(nested_value(payload, ('accession',), ('assembly_accession',), ('assembly_info', 'assembly_accession')) or '').strip()
    organism = nested_value(payload, ('organism', 'organism_name'), ('organism_name',), ('assembly_info', 'organism', 'organism_name'))
    tax_id = nested_value(payload, ('organism', 'tax_id'), ('tax_id',), ('assembly_info', 'organism', 'tax_id'))
    species_tax_id = nested_value(payload, ('organism', 'infraspecific_names', 'species_tax_id'), ('species_tax_id',))
    biosample = nested_value(payload, ('assembly_info', 'biosample', 'accession'), ('biosample', 'accession'), ('biosample_accession',))
    paired = nested_value(payload, ('assembly_info', 'paired_assembly', 'accession'), ('paired_assembly', 'accession'), ('paired_refseq_accession',))
    raw_json = json.dumps(payload, sort_keys=True, separators=(',', ':'))
    return {
        'assembly_accession': accession, 'organism_name': str(organism or ''),
        'tax_id': int(tax_id) if str(tax_id or '').isdigit() else None,
        'species_tax_id': int(species_tax_id) if str(species_tax_id or '').isdigit() else None,
        'biosample_accession': str(biosample or ''), 'paired_refseq_accession': str(paired or ''),
        'raw_fingerprint': hashlib.sha256(raw_json.encode('utf-8')).hexdigest(), 'raw_payload': payload,
    }

def coalesce_inventory_records(records: Iterable[dict[str, Any]]) -> tuple[list[dict[str, Any]], int, int]:
    grouped: dict[str, dict[str, Any]] = {}
    noncanonical = 0
    valid_records = 0
    for payload in records:
        record = normalized_inventory_record(payload)
        accession = record['assembly_accession']
        if not accession.startswith('GCA_'):
            noncanonical += 1
            continue
        valid_records += 1
        if accession not in grouped:
            record['membership_fingerprint'] = record['raw_fingerprint']
            grouped[accession] = record
            continue
        previous = grouped[accession]
        # Preserve the sequential writer's nonempty-field merge and first
        # membership fingerprint when a response repeats an accession.
        for field in ('organism_name', 'biosample_accession', 'paired_refseq_accession'):
            if record[field] != '':
                previous[field] = record[field]
        for field in ('tax_id', 'species_tax_id'):
            if record[field] is not None:
                previous[field] = record[field]
        if record['organism_name'] != '' or record['biosample_accession'] != '':
            previous['raw_fingerprint'] = record['raw_fingerprint']
            previous['raw_payload'] = record['raw_payload']
    return list(grouped.values()), noncanonical, valid_records


def insert_inventory_batch(snapshot_id: str, records: Iterable[dict[str, Any]]) -> tuple[int, int, int]:
    rows, noncanonical, valid_records = coalesce_inventory_records(records)
    if not rows:
        return 0, noncanonical, 0
    now = utc_now()
    with connect() as connection:
        connection.execute(
                """
                INSERT INTO assembly_master (
                    assembly_accession, canonical_accession_namespace, source_database, organism_name, tax_id,
                    species_tax_id, biosample_accession, paired_refseq_accession, first_seen_snapshot_id,
                    latest_snapshot_id, raw_fingerprint, raw_payload, updated_at
                )
                SELECT incoming.assembly_accession, %s, %s, incoming.organism_name,
                       incoming.tax_id, incoming.species_tax_id, incoming.biosample_accession,
                       incoming.paired_refseq_accession, %s, %s, incoming.raw_fingerprint,
                       incoming.raw_payload, %s
                FROM jsonb_to_recordset(%s) AS incoming (
                    assembly_accession TEXT, organism_name TEXT, tax_id BIGINT,
                    species_tax_id BIGINT, biosample_accession TEXT,
                    paired_refseq_accession TEXT, raw_fingerprint TEXT, raw_payload JSONB
                )
                WHERE TRUE
                ON CONFLICT (assembly_accession) DO UPDATE SET
                    organism_name = COALESCE(NULLIF(EXCLUDED.organism_name, ''), assembly_master.organism_name),
                    tax_id = COALESCE(EXCLUDED.tax_id, assembly_master.tax_id),
                    species_tax_id = COALESCE(EXCLUDED.species_tax_id, assembly_master.species_tax_id),
                    biosample_accession = COALESCE(NULLIF(EXCLUDED.biosample_accession, ''), assembly_master.biosample_accession),
                    paired_refseq_accession = COALESCE(NULLIF(EXCLUDED.paired_refseq_accession, ''), assembly_master.paired_refseq_accession),
                    latest_snapshot_id = EXCLUDED.latest_snapshot_id,
                    raw_fingerprint = CASE WHEN EXCLUDED.organism_name <> '' OR EXCLUDED.biosample_accession <> '' THEN EXCLUDED.raw_fingerprint ELSE assembly_master.raw_fingerprint END,
                    raw_payload = CASE WHEN EXCLUDED.organism_name <> '' OR EXCLUDED.biosample_accession <> '' THEN EXCLUDED.raw_payload ELSE assembly_master.raw_payload END,
                    updated_at = EXCLUDED.updated_at
                """,
                (CANONICAL_ACCESSION_NAMESPACE, CANONICAL_SOURCE_DATABASE, snapshot_id, snapshot_id, now, Jsonb(rows)),
        )
        memberships = [
            {'assembly_accession': row['assembly_accession'], 'raw_fingerprint': row['membership_fingerprint']}
            for row in rows
        ]
        canonical = int(connection.execute(
            """
                WITH inserted AS (
                INSERT INTO bacterial_inventory_membership (snapshot_id, assembly_accession, raw_fingerprint)
                SELECT %s, incoming.assembly_accession, incoming.raw_fingerprint
                FROM jsonb_to_recordset(%s) AS incoming (assembly_accession TEXT, raw_fingerprint TEXT)
                WHERE TRUE
                ON CONFLICT (snapshot_id, assembly_accession) DO NOTHING
                RETURNING 1
                ) SELECT COUNT(*) FROM inserted
            """,
            (snapshot_id, Jsonb(memberships)),
        ).fetchone()[0])
        connection.commit()
    return canonical, noncanonical, valid_records - canonical

def finish_inventory_snapshot(snapshot_id: str, raw_records: int, noncanonical: int, duplicates: int, *, expected_total: int | None = None) -> dict[str, Any]:
    with connect() as connection:
        root_total = int(connection.execute('SELECT COUNT(*) FROM bacterial_inventory_membership WHERE snapshot_id = %s', (snapshot_id,)).fetchone()[0])
        complete = root_total > 0 and noncanonical == 0 and (expected_total is None or root_total == expected_total)
        status = 'completed' if complete else 'failed'
        summary = {
            'source_database': CANONICAL_SOURCE_DATABASE, 'canonical_accession_namespace': CANONICAL_ACCESSION_NAMESPACE,
            'taxon_id': BACTERIA_TAXON_ID, 'root_unique_assemblies': root_total,
            'raw_records': raw_records, 'noncanonical_records': noncanonical, 'duplicate_records': duplicates,
        }
        connection.execute(
            """UPDATE bacterial_inventory_snapshot
            SET status = %s, completed_at = %s, raw_records = %s, root_unique_assemblies = %s,
                noncanonical_records = %s, duplicate_records = %s, summary_json = %s
            WHERE snapshot_id = %s""",
            (status, utc_now(), raw_records, root_total, noncanonical, duplicates, Jsonb(summary), snapshot_id),
        )
        connection.commit()
        summary['status'] = status
        return summary

def fail_inventory_snapshot(snapshot_id: str, error: str) -> None:
    with connect() as connection:
        connection.execute('UPDATE bacterial_inventory_snapshot SET status = %s, completed_at = %s, error = %s WHERE snapshot_id = %s', ('failed', utc_now(), error[:4000], snapshot_id))
        connection.commit()


def metadata_payload_fingerprint(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode('utf-8')).hexdigest()

def seed_standardized_metadata_batch(
    snapshot_id: str,
    rows: Iterable[dict[str, Any]],
    *,
    rule_fingerprint: str,
    status: str = 'reused_existing',
) -> dict[str, int]:
    total = seeded = skipped = 0
    now = utc_now()
    with connect() as connection:
        with connection.cursor() as cursor:
            for payload in rows:
                total += 1
                accession = str(payload.get('Assembly Accession') or payload.get('assembly_accession') or '').strip()
                if not accession:
                    skipped += 1
                    continue
                input_fingerprint = str(payload.get('FetchM_Standardization_Input_Fingerprint') or '').strip()
                if not input_fingerprint:
                    input_fingerprint = metadata_payload_fingerprint(payload)
                result = cursor.execute(
                    """
                    INSERT INTO assembly_standardization (
                        assembly_accession, input_fingerprint, rule_fingerprint,
                        standardized_payload, status, updated_at
                    )
                    SELECT %s, %s, %s, %s, %s, %s
                    WHERE EXISTS (
                        SELECT 1 FROM bacterial_inventory_membership
                        WHERE snapshot_id = %s AND assembly_accession = %s
                    )
                    ON CONFLICT (assembly_accession) DO UPDATE SET
                        input_fingerprint = EXCLUDED.input_fingerprint,
                        rule_fingerprint = EXCLUDED.rule_fingerprint,
                        standardized_payload = EXCLUDED.standardized_payload,
                        status = EXCLUDED.status,
                        updated_at = EXCLUDED.updated_at
                    RETURNING assembly_accession
                    """,
                    (accession, input_fingerprint, rule_fingerprint, Jsonb(payload), status, now, snapshot_id, accession),
                ).fetchone()
                if result is None:
                    skipped += 1
                else:
                    # Inventory pages may carry only accessions; hydrate taxonomy from reused metadata.
                    organism_name = str(payload.get('Organism Name') or '').strip()
                    biosample_accession = str(
                        payload.get('Assembly BioSample Accession')
                        or payload.get('BioSample Accession')
                        or ''
                    ).strip()
                    cursor.execute(
                        """
                        UPDATE assembly_master
                        SET organism_name = COALESCE(NULLIF(organism_name, ''), NULLIF(%s, '')),
                            biosample_accession = COALESCE(NULLIF(biosample_accession, ''), NULLIF(%s, '')),
                            updated_at = %s
                        WHERE assembly_accession = %s
                          AND (
                              (NULLIF(organism_name, '') IS NULL AND NULLIF(%s, '') IS NOT NULL)
                              OR (NULLIF(biosample_accession, '') IS NULL AND NULLIF(%s, '') IS NOT NULL)
                          )
                        """,
                        (organism_name, biosample_accession, now, accession, organism_name, biosample_accession),
                    )
                    seeded += 1
        connection.commit()
    return {'total': total, 'seeded': seeded, 'skipped': skipped}

def hydrate_master_taxonomy_from_standardization(snapshot_id: str, *, batch_size: int = 10000) -> dict[str, int]:
    """Backfill master taxonomy fields from standardized metadata in bounded transactions."""
    bootstrap_schema()
    hydrated = examined = 0
    last_accession = ''
    with connect() as connection:
        while True:
            rows = connection.execute(
                """
                SELECT i.assembly_accession
                FROM bacterial_inventory_membership AS i
                JOIN assembly_standardization AS s ON s.assembly_accession = i.assembly_accession
                WHERE i.snapshot_id = %s AND i.assembly_accession > %s
                ORDER BY i.assembly_accession
                LIMIT %s
                """,
                (snapshot_id, last_accession, int(batch_size)),
            ).fetchall()
            if not rows:
                break
            accessions = [str(row[0]) for row in rows]
            cursor = connection.execute(
                """
                UPDATE assembly_master AS m
                SET organism_name = COALESCE(
                        NULLIF(m.organism_name, ''),
                        NULLIF(s.standardized_payload->>'Organism Name', '')
                    ),
                    biosample_accession = COALESCE(
                        NULLIF(m.biosample_accession, ''),
                        NULLIF(s.standardized_payload->>'Assembly BioSample Accession', ''),
                        NULLIF(s.standardized_payload->>'BioSample Accession', '')
                    ),
                    updated_at = %s
                FROM assembly_standardization AS s
                WHERE m.assembly_accession = s.assembly_accession
                  AND m.assembly_accession = ANY(%s)
                  AND (
                      (NULLIF(m.organism_name, '') IS NULL AND NULLIF(s.standardized_payload->>'Organism Name', '') IS NOT NULL)
                      OR (
                          NULLIF(m.biosample_accession, '') IS NULL
                          AND COALESCE(
                              NULLIF(s.standardized_payload->>'Assembly BioSample Accession', ''),
                              NULLIF(s.standardized_payload->>'BioSample Accession', '')
                          ) IS NOT NULL
                      )
                  )
                """,
                (utc_now(), accessions),
            )
            hydrated += int(cursor.rowcount or 0)
            examined += len(accessions)
            last_accession = accessions[-1]
            connection.commit()
    return {'master_rows_examined': examined, 'master_rows_hydrated': hydrated}

def standardized_metadata_coverage(snapshot_id: str) -> dict[str, int]:
    bootstrap_schema()
    with connect() as connection:
        row = connection.execute(
            """
            SELECT COUNT(*) AS root_total,
                   COUNT(s.assembly_accession) AS standardized_total,
                   COUNT(*) - COUNT(s.assembly_accession) AS missing_total
            FROM bacterial_inventory_membership i
            LEFT JOIN assembly_standardization s ON s.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s
            """,
            (snapshot_id,),
        ).fetchone()
    return {
        'root_unique_assemblies': int(row[0] or 0),
        'standardized_assemblies': int(row[1] or 0),
        'missing_standardized_assemblies': int(row[2] or 0),
    }


NON_CANONICAL_SPECIES_TOKENS = {
    'sp', 'sp.', 'spp', 'spp.', 'bacterium', 'archaeon', 'microorganism',
    'metagenome', 'uncultured', 'unclassified', 'endosymbiont', 'symbiont',
}
HIGH_RANK_PLACEHOLDER_TOKENS = {
    # Common phylum/class labels that can appear in NCBI organism names as "<rank> bacterium".
    # Keep these out of genus counts while preserving the assembly in unresolved accounting.
    'acidobacteria', 'acidobacteriota', 'actinomycetes', 'actinomycetota', 'alphaproteobacteria',
    'bacilli', 'bacillota', 'bacteroidetes', 'bacteroidota', 'chloroflexi', 'chloroflexota',
    'clostridia', 'cyanobacteria', 'dehalococcoidia', 'deltaproteobacteria', 'firmicutes',
    'gammaproteobacteria', 'patescibacteria', 'planctomycetes', 'planctomycetota',
    'proteobacteria', 'pseudomonadota', 'verrucomicrobia', 'verrucomicrobiota',
}
HIGH_RANK_PLACEHOLDER_SUFFIXES = ('ota', 'ales', 'aceae')

def normalize_taxon_label(value: Any) -> str:
    return re.sub(r'\s+', ' ', str(value or '').strip())

def is_high_rank_placeholder_label(genus: str, epithet: str) -> bool:
    cleaned_genus = genus.strip().rstrip('.,;:')
    lower_genus = cleaned_genus.casefold()
    lower_epithet = epithet.strip().rstrip('.,;:').casefold()
    if lower_epithet not in {'bacterium', 'archaeon', 'microorganism'}:
        return False
    return lower_genus in HIGH_RANK_PLACEHOLDER_TOKENS or lower_genus.endswith(HIGH_RANK_PLACEHOLDER_SUFFIXES)

def canonical_partition_from_organism_name(value: Any) -> dict[str, str]:
    name = normalize_taxon_label(value)
    if not name:
        return {
            'genus_name': '', 'species_label': '', 'partition_type': 'unresolved_genus',
            'assignment_confidence': 'none', 'assignment_reason': 'missing_organism_name',
        }
    parts = name.split()
    lower_parts = [part.strip().rstrip('.,;:').casefold() for part in parts]
    offset = 1 if parts and parts[0].casefold() == 'candidatus' else 0
    if (
        len(parts) >= 3
        and lower_parts[0] in {'uncultured', 'unclassified'}
        and lower_parts[2] in {'sp', 'sp.', 'spp', 'spp.'}
        and re.match(r'^[A-Z][A-Za-z0-9_-]*$', parts[1].strip().rstrip('.,;:'))
    ):
        return {
            'genus_name': parts[1].strip().rstrip('.,;:'),
            'species_label': name,
            'partition_type': 'provisional_species',
            'assignment_confidence': 'medium',
            'assignment_reason': 'recoverable_uncultured_genus_label',
        }
    if len(parts) <= offset:
        return {
            'genus_name': '', 'species_label': '', 'partition_type': 'unresolved_genus',
            'assignment_confidence': 'none', 'assignment_reason': 'missing_genus_token',
        }
    genus = parts[offset].strip().rstrip('.,;:')
    if not re.match(r'^[A-Z][A-Za-z0-9_-]*$', genus):
        return {
            'genus_name': '', 'species_label': name, 'partition_type': 'unresolved_genus',
            'assignment_confidence': 'low', 'assignment_reason': 'invalid_genus_token',
        }
    if len(parts) < offset + 2:
        return {
            'genus_name': genus, 'species_label': '', 'partition_type': 'genus_only',
            'assignment_confidence': 'medium', 'assignment_reason': 'no_species_token',
        }
    lower = name.casefold()
    epithet = parts[offset + 1].strip().rstrip('.,;:')
    if is_high_rank_placeholder_label(genus, epithet):
        return {
            'genus_name': '', 'species_label': name, 'partition_type': 'unresolved_genus',
            'assignment_confidence': 'low', 'assignment_reason': 'higher_rank_placeholder_label',
        }
    cleaned_epithet = epithet.casefold()
    if (
        offset == 0
        and re.match(r'^[a-z][a-z-]+$', epithet)
        and cleaned_epithet not in NON_CANONICAL_SPECIES_TOKENS
        and re.match(r'^(?:subsp|serovar|serotype|biovar|bv|pv|str|strain|sv|genomosp)\b', ' '.join(parts[2:]).casefold())
    ):
        # "Salmonella enterica subsp. enterica serovar 4,[5],12:i:-" is Salmonella enterica, whatever signs the serovar has.
        return {
            'genus_name': genus, 'species_label': f'{genus} {epithet}', 'partition_type': 'named_species',
            'assignment_confidence': 'high', 'assignment_reason': 'canonical_binomial_with_lower_rank',
        }
    provisional_marker = (
        offset == 1
        or 'uncultured' in lower
        or 'metagenome' in lower
        or 'unclassified' in lower
        or ' sp.' in lower
        or ' spp.' in lower
        or lower.endswith(' sp')
        or lower.endswith(' spp')
        or re.search(r'\bsp\d', lower) is not None
        or ' species complex' in lower
        or ' group ' in lower
        or lower.endswith(' group')
        or ' clade ' in lower
        or lower.endswith(' clade')
        or any(char in name for char in '()[]')
    )
    if not provisional_marker and re.match(r'^[a-z][a-z0-9-]*$', cleaned_epithet) and cleaned_epithet not in NON_CANONICAL_SPECIES_TOKENS:
        return {
            'genus_name': genus, 'species_label': f'{genus} {epithet}', 'partition_type': 'named_species',
            'assignment_confidence': 'high', 'assignment_reason': 'canonical_binomial',
        }
    return {
        'genus_name': genus, 'species_label': name, 'partition_type': 'provisional_species',
        'assignment_confidence': 'medium' if provisional_marker else 'low',
        'assignment_reason': 'provisional_or_noncanonical_species_label',
    }


def parse_taxonkit_taxonomy_lineages(lineage_output: str, reformat_output: str) -> dict[int, dict[str, str]]:
    ranks: dict[str, tuple[str, str]] = {}
    for line in lineage_output.splitlines():
        parts = line.split('\t')
        if len(parts) >= 3 and parts[0].strip().isdigit():
            ranks[parts[0].strip()] = (parts[1].strip(), parts[2].strip())
    parsed: dict[int, dict[str, str]] = {}
    for line in reformat_output.splitlines():
        parts = line.split('\t')
        if len(parts) < 3 or not parts[0].strip().isdigit():
            continue
        tax_id_text = parts[0].strip()
        lineage_text, reported_rank = ranks.get(tax_id_text, ('', ''))
        domain_name = 'Bacteria' if 'Bacteria' in lineage_text.split(';') else ''
        parsed[int(tax_id_text)] = {
            'reported_rank': reported_rank,
            'domain_name': domain_name,
            'phylum_name': parts[4].strip() if len(parts) > 4 else '',
            'class_name': parts[5].strip() if len(parts) > 5 else '',
            'order_name': parts[6].strip() if len(parts) > 6 else '',
            'family_name': parts[7].strip() if len(parts) > 7 else '',
            'genus_name': parts[8].strip() if len(parts) > 8 else '',
            'species_name': parts[9].strip() if len(parts) > 9 else '',
            'lineage_text': lineage_text,
        }
    return parsed


def run_taxonkit_taxonomy_lineages(tax_ids: list[int]) -> dict[int, dict[str, str]]:
    data_dir = ['--data-dir', str(taxonomy_files.folder())]
    unique_ids = sorted({int(tax_id) for tax_id in tax_ids if tax_id is not None})
    if not unique_ids:
        return {}
    input_text = '\n'.join(str(tax_id) for tax_id in unique_ids) + '\n'
    lineage_result = subprocess.run(
        ['taxonkit', *data_dir, 'lineage', '-r'], input=input_text, text=True,
        capture_output=True, check=False, timeout=600,
    )
    if lineage_result.returncode != 0:
        raise RuntimeError(f'TaxonKit lineage failed: {lineage_result.stderr[-1000:]}')
    reformat_result = subprocess.run(
        ['taxonkit', *data_dir, 'reformat', '-f', '{k}\t{p}\t{c}\t{o}\t{f}\t{g}\t{s}'],
        input=lineage_result.stdout, text=True, capture_output=True, check=False, timeout=600,
    )
    if reformat_result.returncode != 0:
        raise RuntimeError(f'TaxonKit reformat failed: {reformat_result.stderr[-1000:]}')
    return parse_taxonkit_taxonomy_lineages(lineage_result.stdout, reformat_result.stdout)


def lineages_with_names(tax_ids: list[int], unplaced: Iterable[tuple[str, int | None]]) -> tuple[dict[int, dict[str, str]], dict[str, int]]:
    """Lineage by NCBI number, and the number of each organism name that came without a usable one.

    A part of the first inventory was stored without NCBI numbers. Their organism names are NCBI's own, so the exact
    name gives the number back. A name that fits several bacteria, or none, stays unplaced.
    """
    known = {tax_id: row for tax_id, row in run_taxonkit_taxonomy_lineages(tax_ids).items() if row['lineage_text']}
    names = {name for name, tax_id in unplaced if name and (tax_id is None or int(tax_id) not in known)}
    candidates = taxonomy_files.ids_by_name(names)
    extra = run_taxonkit_taxonomy_lineages([tax_id for ids in candidates.values() for tax_id in ids if tax_id not in known])
    found = {**{tax_id: row for tax_id, row in extra.items() if row['lineage_text']}, **known}
    by_name = {}
    for name, ids in candidates.items():
        bacteria = [tax_id for tax_id in ids if found.get(tax_id, {}).get('domain_name') == 'Bacteria']
        if len(bacteria) == 1:
            by_name[name] = bacteria[0]
    return found, by_name


def materialize_taxonomy_lineage_from_inventory(snapshot_id: str) -> dict[str, Any]:
    """Populate rank-aware canonical lineage in staging without altering public release views."""
    bootstrap_schema()
    taxonomy_files.refresh()
    with connect() as connection:
        inventory = connection.execute(
            'SELECT status, root_unique_assemblies FROM bacterial_inventory_snapshot WHERE snapshot_id = %s',
            (snapshot_id,),
        ).fetchone()
        if inventory is None or str(inventory[0]) != 'completed':
            raise RuntimeError('Canonical inventory snapshot is not completed.')
        tax_ids = [int(row[0]) for row in connection.execute(
            """
            SELECT DISTINCT m.tax_id
            FROM bacterial_inventory_membership i
            JOIN assembly_master m ON m.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s AND m.tax_id IS NOT NULL
            ORDER BY m.tax_id
            """,
            (snapshot_id,),
        ).fetchall()]
        # Few numbers are too new for our files, so only their names and those without a number are read.
        placed = {tax_id for tax_id, row in run_taxonkit_taxonomy_lineages(tax_ids).items() if row['lineage_text']}
        unplaced = connection.execute(
            """
            SELECT DISTINCT COALESCE(NULLIF(m.organism_name, ''), NULLIF(s.standardized_payload->>'Organism Name', ''), ''), m.tax_id
            FROM bacterial_inventory_membership i
            JOIN assembly_master m ON m.assembly_accession = i.assembly_accession
            LEFT JOIN assembly_standardization s ON s.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s AND (m.tax_id IS NULL OR m.tax_id = ANY(%s))
            """,
            (snapshot_id, [tax_id for tax_id in tax_ids if tax_id not in placed]),
        ).fetchall()
    lineages, ids_of_names = lineages_with_names(tax_ids, unplaced)
    now = utc_now()
    with connect() as connection:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO canonical_taxonomy_lineage_taxid (
                    tax_id, reported_rank, domain_name, phylum_name, class_name, order_name,
                    family_name, genus_name, species_name, lineage_text, taxonomy_source, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'NCBI Taxonomy via TaxonKit', %s)
                ON CONFLICT (tax_id) DO UPDATE SET
                    reported_rank = EXCLUDED.reported_rank, domain_name = EXCLUDED.domain_name,
                    phylum_name = EXCLUDED.phylum_name, class_name = EXCLUDED.class_name,
                    order_name = EXCLUDED.order_name, family_name = EXCLUDED.family_name,
                    genus_name = EXCLUDED.genus_name, species_name = EXCLUDED.species_name,
                    lineage_text = EXCLUDED.lineage_text, taxonomy_source = EXCLUDED.taxonomy_source,
                    updated_at = EXCLUDED.updated_at
                """,
                [(
                    tax_id, row['reported_rank'], row['domain_name'], row['phylum_name'], row['class_name'],
                    row['order_name'], row['family_name'], row['genus_name'], row['species_name'],
                    row['lineage_text'], now,
                ) for tax_id, row in lineages.items()],
            )
            cursor.execute('CREATE TEMP TABLE lineage_name_id (organism_name TEXT PRIMARY KEY, tax_id BIGINT NOT NULL) ON COMMIT DROP')
            cursor.executemany('INSERT INTO lineage_name_id VALUES (%s, %s)', list(ids_of_names.items()))
            # Numbers that our files no longer know must not serve an empty lineage from an earlier run.
            cursor.execute("DELETE FROM canonical_taxonomy_lineage_taxid WHERE COALESCE(lineage_text, '') = ''")
        connection.execute('DELETE FROM assembly_taxonomy_lineage WHERE snapshot_id = %s', (snapshot_id,))
        connection.execute(
            """
            INSERT INTO assembly_taxonomy_lineage (
                snapshot_id, assembly_accession, tax_id, reported_name, reported_rank,
                domain_name, phylum_name, class_name, order_name, family_name, genus_name,
                species_name, taxonomy_source, resolution_status
            )
            SELECT i.snapshot_id, i.assembly_accession, COALESCE(l.tax_id, m.tax_id),
                   COALESCE(NULLIF(m.organism_name, ''), NULLIF(s.standardized_payload->>'Organism Name', ''), ''),
                   CASE
                       WHEN l.tax_id IS NOT NULL THEN l.reported_rank
                       WHEN p.partition_type IN ('named_species', 'provisional_species') THEN 'species_label'
                       WHEN p.partition_type = 'genus_only' THEN 'genus_label'
                       ELSE ''
                   END,
                   COALESCE(NULLIF(l.domain_name, ''), 'Bacteria'),
                   COALESCE(l.phylum_name, ''), COALESCE(l.class_name, ''),
                   COALESCE(l.order_name, ''), COALESCE(l.family_name, ''),
                   CASE
                       WHEN l.tax_id IS NOT NULL THEN COALESCE(l.genus_name, '')
                       ELSE COALESCE(p.genus_name, '')
                   END,
                   CASE
                       WHEN l.tax_id IS NOT NULL THEN COALESCE(l.species_name, '')
                       WHEN p.partition_type IN ('named_species', 'provisional_species') THEN COALESCE(p.species_label, '')
                       ELSE ''
                   END,
                   CASE WHEN direct.tax_id IS NOT NULL THEN 'NCBI Taxonomy via TaxonKit'
                        WHEN l.tax_id IS NOT NULL THEN 'NCBI Taxonomy by organism name'
                        ELSE 'organism label fallback' END,
                   CASE
                       WHEN l.tax_id IS NOT NULL AND NULLIF(l.genus_name, '') IS NOT NULL THEN 'ncbi_genus_or_species_lineage'
                       WHEN l.tax_id IS NOT NULL THEN 'ncbi_higher_rank_lineage'
                       WHEN NULLIF(p.genus_name, '') IS NOT NULL THEN 'label_derived_genus_or_species'
                       ELSE 'unresolved_below_domain'
                   END
            FROM bacterial_inventory_membership i
            JOIN assembly_master m ON m.assembly_accession = i.assembly_accession
            LEFT JOIN assembly_standardization s ON s.assembly_accession = i.assembly_accession
            LEFT JOIN taxon_partition_membership p
              ON p.snapshot_id = i.snapshot_id AND p.assembly_accession = i.assembly_accession
            LEFT JOIN canonical_taxonomy_lineage_taxid direct ON direct.tax_id = m.tax_id
            LEFT JOIN lineage_name_id by_name
              ON direct.tax_id IS NULL AND by_name.organism_name = COALESCE(NULLIF(m.organism_name, ''), NULLIF(s.standardized_payload->>'Organism Name', ''), '')
            LEFT JOIN canonical_taxonomy_lineage_taxid l ON l.tax_id = COALESCE(direct.tax_id, by_name.tax_id)
            WHERE i.snapshot_id = %s
            """,
            (snapshot_id,),
        )
        counts = connection.execute(
            """
            SELECT COUNT(*), COUNT(tax_id),
                   COUNT(*) FILTER (WHERE phylum_name <> ''),
                   COUNT(*) FILTER (WHERE class_name <> ''),
                   COUNT(*) FILTER (WHERE order_name <> ''),
                   COUNT(*) FILTER (WHERE family_name <> ''),
                   COUNT(*) FILTER (WHERE genus_name <> ''),
                   COUNT(*) FILTER (WHERE species_name <> '')
            FROM assembly_taxonomy_lineage WHERE snapshot_id = %s
            """,
            (snapshot_id,),
        ).fetchone()
        distinct_counts = connection.execute(
            """
            SELECT COUNT(DISTINCT phylum_name) FILTER (WHERE phylum_name <> ''),
                   COUNT(DISTINCT class_name) FILTER (WHERE class_name <> ''),
                   COUNT(DISTINCT order_name) FILTER (WHERE order_name <> ''),
                   COUNT(DISTINCT family_name) FILTER (WHERE family_name <> ''),
                   COUNT(DISTINCT genus_name) FILTER (WHERE genus_name <> ''),
                   COUNT(DISTINCT species_name) FILTER (WHERE species_name <> '')
            FROM assembly_taxonomy_lineage WHERE snapshot_id = %s
            """,
            (snapshot_id,),
        ).fetchone()
        canonical_species_counts = connection.execute(
            """
            SELECT COUNT(DISTINCT species_name), COUNT(*)
            FROM assembly_taxonomy_lineage
            WHERE snapshot_id = %s
              AND species_name ~ '^[A-Z][A-Za-z0-9_-]+ [a-z][a-z0-9-]+$'
              AND lower(split_part(species_name, ' ', 2)) NOT IN (
                  'sp', 'sp.', 'spp', 'spp.', 'bacterium', 'archaeon', 'microorganism',
                  'metagenome', 'uncultured', 'unclassified', 'endosymbiont', 'symbiont'
              )
            """,
            (snapshot_id,),
        ).fetchone()
        status_counts = dict(connection.execute(
            'SELECT resolution_status, COUNT(*) FROM assembly_taxonomy_lineage WHERE snapshot_id = %s GROUP BY resolution_status',
            (snapshot_id,),
        ).fetchall())
        summary = {
        'snapshot_id': snapshot_id,
        'root_assemblies': int(counts[0] or 0),
        'assemblies_with_ncbi_taxid': int(counts[1] or 0),
        'taxids_requested': len(tax_ids),
        'taxids_resolved': len(lineages),
        'assembly_rank_coverage': {
            'phylum': int(counts[2] or 0), 'class': int(counts[3] or 0), 'order': int(counts[4] or 0),
            'family': int(counts[5] or 0), 'genus': int(counts[6] or 0), 'species': int(counts[7] or 0),
        },
        'distinct_rank_labels': {
            'phylum': int(distinct_counts[0] or 0), 'class': int(distinct_counts[1] or 0),
            'order': int(distinct_counts[2] or 0), 'family': int(distinct_counts[3] or 0),
            'genus': int(distinct_counts[4] or 0),
            'species': int(canonical_species_counts[0] or 0),
            'species_level_labels': int(distinct_counts[5] or 0),
        },
        'canonical_species_assembly_count': int(canonical_species_counts[1] or 0),
        'resolution_status_counts': {str(key): int(value) for key, value in status_counts.items()},
        'public_release_replaced': False,
        }
        connection.execute(
            """
            INSERT INTO canonical_taxonomy_lineage_snapshot (snapshot_id, generated_at, summary_json)
            VALUES (%s, %s, %s)
            ON CONFLICT (snapshot_id) DO UPDATE SET
                generated_at = EXCLUDED.generated_at, summary_json = EXCLUDED.summary_json
            """,
            (snapshot_id, now, Jsonb(summary)),
        )
        connection.commit()
    return summary

def materialize_partitions_from_inventory(
    snapshot_id: str,
    dataset_version_id: str,
    *,
    batch_size: int = 10000,
    release_views_materialized: bool = False,
) -> dict[str, Any]:
    bootstrap_schema()
    counts = {
        'named_species': 0, 'provisional_species': 0, 'genus_only': 0,
        'unresolved_genus': 0, 'excluded': 0,
    }
    processed = 0
    last_accession = ''
    with connect() as connection:
        inventory = connection.execute(
            'SELECT status, root_unique_assemblies FROM bacterial_inventory_snapshot WHERE snapshot_id = %s',
            (snapshot_id,),
        ).fetchone()
        if inventory is None or str(inventory[0]) != 'completed':
            raise RuntimeError('Canonical inventory snapshot is not completed.')
        connection.execute('DELETE FROM taxon_partition_membership WHERE snapshot_id = %s', (snapshot_id,))
        connection.commit()
        while True:
            rows = connection.execute(
                """
                SELECT i.assembly_accession, COALESCE(
                           NULLIF(m.organism_name, ''),
                           NULLIF(s.standardized_payload->>'Organism Name', ''),
                           ''
                       ) AS organism_name
                FROM bacterial_inventory_membership i
                JOIN assembly_master m ON m.assembly_accession = i.assembly_accession
                LEFT JOIN assembly_standardization s ON s.assembly_accession = i.assembly_accession
                WHERE i.snapshot_id = %s AND i.assembly_accession > %s
                ORDER BY i.assembly_accession
                LIMIT %s
                """,
                (snapshot_id, last_accession, int(batch_size)),
            ).fetchall()
            if not rows:
                break
            payload = []
            for accession, organism_name in rows:
                partition = canonical_partition_from_organism_name(organism_name)
                counts[partition['partition_type']] = counts.get(partition['partition_type'], 0) + 1
                payload.append((
                    snapshot_id, accession, partition['genus_name'], partition['species_label'],
                    partition['partition_type'], partition['assignment_confidence'], partition['assignment_reason'],
                ))
            with connection.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO taxon_partition_membership (
                        snapshot_id, assembly_accession, genus_name, species_label,
                        partition_type, assignment_confidence, assignment_reason
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (snapshot_id, assembly_accession) DO UPDATE SET
                        genus_name = EXCLUDED.genus_name,
                        species_label = EXCLUDED.species_label,
                        partition_type = EXCLUDED.partition_type,
                        assignment_confidence = EXCLUDED.assignment_confidence,
                        assignment_reason = EXCLUDED.assignment_reason
                    """,
                    payload,
                )
            connection.commit()
            processed += len(rows)
            last_accession = str(rows[-1][0])
    lineage_summary = materialize_taxonomy_lineage_from_inventory(snapshot_id)
    summary = reconcile_root_partitions(
        snapshot_id,
        dataset_version_id,
        release_views_materialized=release_views_materialized,
    )
    summary.update({
        'processed_assemblies': processed,
        'partition_counts': counts,
        'lineage_summary': lineage_summary,
        'release_views_materialized': bool(release_views_materialized),
    })
    return summary


def reconcile_root_partitions(snapshot_id: str, dataset_version_id: str, *, release_views_materialized: bool = False) -> dict[str, Any]:
    bootstrap_schema()
    with connect() as connection:
        inventory = connection.execute(
            'SELECT status, root_unique_assemblies FROM bacterial_inventory_snapshot WHERE snapshot_id = %s',
            (snapshot_id,),
        ).fetchone()
        if inventory is None or str(inventory[0]) != 'completed':
            raise RuntimeError('Canonical inventory snapshot is not completed.')
        rows = connection.execute(
            """
            SELECT p.partition_type, COUNT(*)
            FROM bacterial_inventory_membership i
            LEFT JOIN taxon_partition_membership p
              ON p.snapshot_id = i.snapshot_id AND p.assembly_accession = i.assembly_accession
            WHERE i.snapshot_id = %s
            GROUP BY p.partition_type
            """,
            (snapshot_id,),
        ).fetchall()
        counts = {str(kind) if kind is not None else 'unaccounted': int(total) for kind, total in rows}
        root_total = int(inventory[1] or 0)
        unaccounted = int(counts.get('unaccounted', 0))
        accounted = root_total - unaccounted
        status = 'pass' if root_total > 0 and unaccounted == 0 else 'fail'
        summary = {
            'status': status, 'snapshot_id': snapshot_id, 'dataset_version_id': dataset_version_id,
            'source_database': CANONICAL_SOURCE_DATABASE, 'canonical_accession_namespace': CANONICAL_ACCESSION_NAMESPACE,
            'release_views_materialized': bool(release_views_materialized),
            'root_unique_assemblies': root_total, 'accounted_unique_assemblies': accounted,
            'named_species_assemblies': int(counts.get('named_species', 0)),
            'provisional_species_assemblies': int(counts.get('provisional_species', 0)),
            'genus_only_assemblies': int(counts.get('genus_only', 0)),
            'unresolved_genus_assemblies': int(counts.get('unresolved_genus', 0)),
            'excluded_assemblies': int(counts.get('excluded', 0)),
            'unaccounted_assemblies': unaccounted,
        }
        connection.execute(
            """
            INSERT INTO canonical_root_reconciliation (
                snapshot_id, dataset_version_id, status, generated_at, root_unique_assemblies,
                accounted_unique_assemblies, named_species_assemblies, provisional_species_assemblies,
                genus_only_assemblies, unresolved_genus_assemblies, excluded_assemblies,
                unaccounted_assemblies, summary_json
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (snapshot_id) DO UPDATE SET
                dataset_version_id = EXCLUDED.dataset_version_id, status = EXCLUDED.status,
                generated_at = EXCLUDED.generated_at, root_unique_assemblies = EXCLUDED.root_unique_assemblies,
                accounted_unique_assemblies = EXCLUDED.accounted_unique_assemblies,
                named_species_assemblies = EXCLUDED.named_species_assemblies,
                provisional_species_assemblies = EXCLUDED.provisional_species_assemblies,
                genus_only_assemblies = EXCLUDED.genus_only_assemblies,
                unresolved_genus_assemblies = EXCLUDED.unresolved_genus_assemblies,
                excluded_assemblies = EXCLUDED.excluded_assemblies,
                unaccounted_assemblies = EXCLUDED.unaccounted_assemblies, summary_json = EXCLUDED.summary_json
            """,
            (snapshot_id, dataset_version_id, status, utc_now(), root_total, accounted, summary['named_species_assemblies'], summary['provisional_species_assemblies'], summary['genus_only_assemblies'], summary['unresolved_genus_assemblies'], summary['excluded_assemblies'], unaccounted, Jsonb(summary)),
        )
        connection.commit()
        return summary

def latest_reconciliation_for_dataset_version(dataset_version_id: str) -> dict[str, Any] | None:
    with connect() as connection:
        row = connection.execute(
            'SELECT summary_json FROM canonical_root_reconciliation WHERE dataset_version_id = %s ORDER BY generated_at DESC LIMIT 1',
            (dataset_version_id,),
        ).fetchone()
    return dict(row[0]) if row is not None else None
