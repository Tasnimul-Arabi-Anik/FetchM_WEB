"""What every column of the metadata download means, in the order people look for them.

kind:  id            names the genome, sample or project
       standardized  a FetchM label or a value derived from it
       submitted     the text the submitter gave, unchanged
       method        how a label was made, or which field it rests on
       ncbi          assembly, annotation and taxonomy values as NCBI reports them
"""

from __future__ import annotations

from typing import Iterable, NamedTuple


class Column(NamedTuple):
    group: str
    kind: str
    text: str


KIND_LABELS = {"id": "Identifier", "standardized": "Standardized", "submitted": "As submitted", "method": "Method", "ncbi": "From NCBI"}

_RAW = """
Genome | id | Assembly Accession | GenBank accession of the genome assembly.
Genome | id | Assembly Name | Name the submitter gave the assembly.
Genome | id | Assembly BioProject Accession | BioProject the assembly belongs to.
Genome | id | Assembly BioSample Accession | BioSample linked to the assembly.
Genome | id | BioSample Accession | BioSample whose details are used in this row.
Genome | ncbi | Organism Name | Organism name in NCBI.
Genome | ncbi | Organism Infraspecific Names Strain | Strain name.
Genome | standardized | Serotype_SD | Serotype or serovar as NCBI's organism name or the submitter gives it. Not predicted from the sequence.
Genome | method | Serotype_SD_Method | Whether the serotype was read from the organism name or the submitted serotype.
Genome | submitted | Submitted Serotype | Serovar, serotype or serogroup as submitted.
Genome | standardized | Genome_Type_SD | Isolate, metagenome-assembled, single-cell, or enrichment/mixed culture.
Genome | method | Genome_Type_SD_Method | Field that decided the genome type.
Assembly | ncbi | Assembly Level | Complete genome, chromosome, scaffold or contig.
Assembly | ncbi | Assembly Status | Current, replaced or suppressed in NCBI.
Assembly | ncbi | Assembly Release Date | Day NCBI released the assembly.
Assembly | ncbi | Assembly Stats Total Sequence Length | Assembly length in base pairs.
Assembly | ncbi | Assembly Stats Total Ungapped Length | Assembly length without gaps.
Assembly | ncbi | Assembly Stats GC Percent | GC content in percent.
Assembly | ncbi | Assembly Stats Number of Contigs | Number of contigs.
Assembly | ncbi | Assembly Stats Number of Scaffolds | Number of scaffolds.
Assembly | ncbi | Assembly Stats Contig N50 | Contig N50 in base pairs.
Assembly | ncbi | Assembly Stats Scaffold N50 | Scaffold N50 in base pairs.
Assembly | ncbi | ANI Check status | Result of NCBI's average nucleotide identity check of the organism name.
Assembly | ncbi | CheckM completeness | CheckM completeness in percent, where NCBI reports it.
Assembly | ncbi | CheckM contamination | CheckM contamination in percent, where NCBI reports it.
Annotation | ncbi | Annotation Name | Annotation release or pipeline.
Annotation | ncbi | Annotation Count Gene Total | Number of annotated genes.
Annotation | ncbi | Annotation Count Gene Protein-coding | Number of protein-coding genes.
Annotation | ncbi | Annotation Count Gene Pseudogene | Number of pseudogenes.
Place | standardized | Country | Country of collection.
Place | method | Country_Source | Field the country came from. When no place is named, the country or sea is read from the coordinates.
Place | standardized | Continent | Continent of the country.
Place | standardized | Subcontinent | Region of the country, for example Southern Asia.
Place | standardized | Location_Detail_SD | State, city or site below the country.
Place | submitted | Geographic Location | Location text used for the country.
Place | submitted | Submitted Geographic Location | Location exactly as written in the sample record.
Place | submitted | Submitted Latitude Longitude | Coordinates as submitted.
Time | standardized | Collection Date | Collection year. A range of up to five years gives its first year; a longer range gives none.
Time | standardized | Collection_Date_SD | Collection date as exact as submitted: day, month, year, or a range of years.
Time | standardized | Collection_Date_Precision | Whether the date is known to the day, month or year, or only as a range of years.
Time | submitted | Submitted Collection Date | Date exactly as written in the sample record.
Time | method | Collection_Date_Source | Field the date came from.
Time | method | Collection_Date_Evidence | Text the date was read from.
Time | method | Collection_Date_Recovery_Status | Whether the date was given directly or recovered from another field.
Host | standardized | Host_SD | Host by its current NCBI Taxonomy name.
Host | standardized | Host_TaxID | NCBI Taxonomy number of the host.
Host | standardized | Host_Rank | How exact the host is: species, genus, class and so on.
Host | standardized | Host_Superkingdom | Superkingdom of the host.
Host | standardized | Host_Phylum | Phylum of the host.
Host | standardized | Host_Class | Class of the host.
Host | standardized | Host_Order | Order of the host.
Host | standardized | Host_Family | Family of the host.
Host | standardized | Host_Genus | Genus of the host.
Host | standardized | Host_Species | Species of the host.
Host | standardized | Host_Disease_SD | Host disease.
Host | standardized | Host_Disease_Ontology_ID | Ontology number of the disease (MONDO or NCIt).
Host | standardized | Host_Health_State_SD | Healthy, diseased and similar states.
Host | standardized | Host_Health_State_Ontology_ID | Ontology number of the health state.
Host | standardized | Host_Study_Group_SD | Study group, for example case or control.
Host | standardized | Host_Anatomical_Material_SD | Body material or fluid named in the record.
Host | standardized | Host_Hospitalization_Status_SD | Whether the host was in hospital.
Host | standardized | Host_Vital_Status_SD | Whether the host was alive.
Host | standardized | Host_Colonization_Status_SD | Carrier or colonized host without named disease.
Host | standardized | Host_Disease_Stage_SD | Stage of the disease.
Host | standardized | Host_Exposure_Context_SD | Exposure named in the record.
Host | submitted | Host | Host as submitted.
Host | submitted | Host Disease | Host disease as submitted.
Host | submitted | Host Health State | Health state as submitted.
Host | submitted | Submitted Host Description | Free description of the host.
Host | submitted | Submitted Host Age | Host age as submitted.
Host | submitted | Submitted Host Sex | Host sex as submitted.
Host | method | Host_SD_Method | How the host label was found, or which field it rests on.
Host | method | Host_SD_Confidence | High for a direct match, lower for names found in other fields.
Source and sample | standardized | Source_Category_SD | Broad source: human, animal, food, natural environment and others.
Source and sample | standardized | Isolation_Source_SD | Isolation source as one of the controlled labels.
Source and sample | standardized | Isolation_Source_Ontology_ID | Ontology number of the isolation source.
Source and sample | standardized | Sample_Type_SD | Material that was sampled, for example feces/stool or groundwater.
Source and sample | standardized | Sample_Type_SD_Broad | Group of the sample type, for example Swab, Water or Food.
Source and sample | standardized | Sample_Type_Ontology_ID | Ontology number of the sample type.
Source and sample | standardized | Isolation_Site_SD | Body site or place on the host.
Source and sample | standardized | Isolation_Site_Ontology_ID | Ontology number of the body site.
Source and sample | standardized | Sample_Material_SD | Material named in the record, from an earlier rule set. Prefer Sample_Type_SD.
Source and sample | standardized | Sampling_Context_SD | Setting of the sampling, for example surveillance.
Source and sample | submitted | Isolation Source | Isolation source as submitted.
Source and sample | submitted | Sample Type | Sample type as submitted.
Source and sample | submitted | Isolation Site | Isolation site as submitted.
Source and sample | submitted | Submitted Source Type | Source type field, used mainly by food and public health laboratories.
Source and sample | submitted | Submitted IFSAC Category | Food category of the IFSAC scheme.
Source and sample | submitted | Submitted Metagenome Source | Metagenome the genome was assembled from.
Source and sample | submitted | Submitted Food Product | Food product as submitted.
Source and sample | submitted | Submitted Food Origin | Origin of the food as submitted.
Source and sample | submitted | Submitted Animal Environment | Animal housing or environment as submitted.
Source and sample | submitted | Submitted Purpose of Sampling | Reason for sampling as submitted.
Source and sample | submitted | Submitted Ontology Term | Ontology term the submitter gave.
Source and sample | submitted | Submitted Package | Sample package the submitter chose.
Source and sample | submitted | Submitted Checklist | Checklist of the European Nucleotide Archive (ENA) that the submitter filled in.
Source and sample | submitted | Submitted Attribute Package | Attribute package as submitted.
Source and sample | method | Source_Category_SD_Method | Field that decided the source category.
Source and sample | method | Source_Text_Field | Field that was read when the isolation source was empty.
Environment | standardized | Environment_Broad_Scale_SD | Broad environment, for example marine or soil.
Environment | standardized | Environment_Broad_Scale_Ontology_ID | Ontology number of the broad environment.
Environment | standardized | Environment_Local_Scale_SD | Local setting, for example farm, river or hospital.
Environment | standardized | Environment_Local_Scale_Ontology_ID | Ontology number of the local setting.
Environment | standardized | Environment_Medium_SD | Material that surrounded the sample, for example seawater or soil.
Environment | standardized | Environment_Medium_Ontology_ID | Ontology number of the medium.
Environment | submitted | Environment (Broad Scale) | Broad environment as submitted.
Environment | submitted | Environment (Local Scale) | Local environment as submitted.
Environment | submitted | Environment Medium | Environment medium as submitted.
Environment | submitted | Submitted Habitat | Habitat as submitted.
Taxonomy | ncbi | Taxonomy Domain | Domain of the bacterium.
Taxonomy | ncbi | Taxonomy Phylum | Phylum of the bacterium.
Taxonomy | ncbi | Taxonomy Class | Class of the bacterium.
Taxonomy | ncbi | Taxonomy Order | Order of the bacterium.
Taxonomy | ncbi | Taxonomy Family | Family of the bacterium.
Taxonomy | ncbi | Taxonomy Genus | Genus of the bacterium.
Taxonomy | ncbi | Taxonomy Species | Species of the bacterium.
Taxonomy | method | Taxonomy Source | Where the lineage came from.
Taxonomy | method | Taxonomy Resolution Status | How the lineage was resolved.
Record | method | Fields From Earlier Record | Values NCBI showed earlier for the same sample and no longer shows.
Record | method | Semantic_Axis_Provenance | Technical record of the rules behind some host and sample fields.
"""

COLUMN_GUIDE: dict[str, Column] = {}
for _line in _RAW.strip().splitlines():
    _group, _kind, _name, _text = (part.strip() for part in _line.split("|", 3))
    COLUMN_GUIDE[_name] = Column(_group, _kind, _text)


def standardized_columns(columns: Iterable[str]) -> list[str]:
    """The short download: identifiers, NCBI values and FetchM labels, without submitted text and method columns."""
    return [name for name in columns if name not in COLUMN_GUIDE or COLUMN_GUIDE[name].kind not in {"submitted", "method"}]


def column_groups(columns: Iterable[str] | None = None) -> list[tuple[str, list[tuple[str, str, str]]]]:
    """(group, [(name, kind label, description)]), limited to the given columns if any."""
    wanted = set(columns) if columns is not None else None
    groups: dict[str, list[tuple[str, str, str]]] = {}
    for name, column in COLUMN_GUIDE.items():
        if wanted is None or name in wanted:
            groups.setdefault(column.group, []).append((name, KIND_LABELS[column.kind], column.text))
    return list(groups.items())
