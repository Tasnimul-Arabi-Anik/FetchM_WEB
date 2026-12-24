# Label accuracy check: plan

Written on 25 December 2026, before any record of the sample was read. Rule version `sha256:1e075a1e2acabf21`,
snapshot `20261221T180038Z_genbank_bacteria_root` (3,832,506 genomes).

**Who labels:** Claude, an AI system. The same system wrote and reviewed the rules, so this measures how well the labels
follow the submitted text as an AI reader understands it. It is not a check by an independent person. Any paper must say so.

## Samples (random, seed 20261225, drawn from all genomes)
| Sample | Size | Drawn from | Question it answers |
|---|---:|---|---|
| A | 300 | all genomes, each with the same chance | How often is the label of a genome right? |
| B | 100 | all different combinations of submitted host, source, sample, environment and disease text, each with the same chance; one genome per combination | How well does FetchM do with unusual wording? |
| C | 60 | genomes with a submitted host disease text | How often is the disease label right? |

A is the main result. B is harder on purpose and must not be read as the share of genomes. Only the disease field is scored in C.

## What the reader sees
The genome's own NCBI BioSample record: organism, title, description, package and all attributes except accession numbers and sequencing details.
The reader does not see any FetchM label. The list of allowed labels and the written definitions (`fetchm_webapp/docs/ISOLATION_SOURCE_CATEGORIES.md`) are known.

## Fields
Country, collection year, host, source category, isolation source, sample type, host disease, genome type.
Blank is an answer: it means that the record does not say.

## Steps
1. The reader's answers for a sample are written to a file and its checksum is recorded before any FetchM label is opened.
2. A script compares. Same label = agreement.
3. Each difference is judged against the submitted text and the written definitions, and put in one group:
   - **F right**: the reader made the mistake.
   - **both possible**: the text allows both.
   - **F wrong**: FetchM's label contradicts the text or is not supported by it.
   - **F blank**: the text says it and FetchM has no label.
   - **F too general**: true, but the text is clearly more specific and an allowed label exists.
4. The reader's own answers are not changed. Every difference is published with its reason.

## Reported numbers
- Agreement before judging.
- **Correct labels** = labels that are right (agreement, F right, both possible) out of all labels FetchM gives. Also a strict number that counts "both possible" and "too general" as wrong.
- **Found** = genomes with the right label out of all genomes whose text states a value.
- 95% Wilson intervals. The rules are not changed during the check. Mistakes found are listed and fixed later in a new version; the numbers stay those of this version.

## Second round, for version 4 (written on 25 December 2026, before its sample was read)
Same steps, with **new** random samples (seed 20261226: 300 genomes, 100 unusual wordings, 60 genomes with a submitted disease). Genomes of the first round are left out,
because their mistakes were used to improve the rules. The rules are frozen (commit recorded in the results) before the answers are compared.
