# FetchM Web

Standardized metadata of public bacterial genomes: <https://fetchm.dulab206.xyz>

People who submit genomes to NCBI describe host, sample, place, date and disease in thousands of different ways.
FetchM Web turns that text into one vocabulary for every bacterial genome in NCBI GenBank (3,832,506 genomes on
21 December 2026) and keeps the submitted text beside each label.

With the website you can

- open a report for a species, a genus or a higher rank,
- filter and count all genomes by host, sample, country, year, disease and more, and download the table,
- get the sequences of the genomes you chose straight from NCBI.

Searching, reports and downloads need no account. Quality checks, which run on our server, do.

## Labels and how they were checked

The labels are made by rules and word lists kept in this repository. The website itself calls no AI model.
The present labels are version `2026.12-full-ai-screen-v7.6`, rule version `sha256:0bb49bd770fcf9b7`.
[CHANGELOG.md](CHANGELOG.md) lists what every version changed.

AI models helped to write the rules and to check the labels. **Independent human experts have not checked them yet;
such a review is planned.** Please read the submitted text before you draw conclusions from single genomes.

- [How the labels are made](docs/METADATA_STANDARDIZATION.md)
- [Screen of the descriptions by AI models](docs/FULL_SCREEN.md)
- [Accuracy check of an earlier version by an AI reader](docs/LABEL_ACCURACY_RESULTS.md)

## What is here

| Folder | Content |
|---|---|
| `fetchm_webapp/` | the website, its workers and tests; [how to run it](fetchm_webapp/README.md) |
| `fetchm_webapp/standardization/` | rules and word lists |
| `docs/` | guides and reports; [structure of the repository](docs/REPOSITORY_STRUCTURE.md) |
| `fetchm/` | a copy of the FetchM command-line program |

The genome database is not part of this repository. Tables can be downloaded from the website.
The command-line program has its own repository: [FetchM](https://github.com/Tasnimul-Arabi-Anik/FetchM).

## Cite

Anik TA, Jensen PKM, Begum A. FetchM: Streamlining Genome and Metadata Integration for Bacterial Comparative Genomics.
*Bioinformatics Advances*, 2026. [doi:10.1093/bioadv/vbag124](https://doi.org/10.1093/bioadv/vbag124)

The genome records come from NCBI. Please also credit the original submitters.

## Licence

The code, rules and word lists are under the [MIT licence](LICENSE): you may use and change them if you keep the
copyright notice. The genome records are not covered by it; they belong to their public sources and submitters.

## Questions and mistakes

Use the feedback form on the [website](https://fetchm.dulab206.xyz/#feedback-form) or open an issue here.
