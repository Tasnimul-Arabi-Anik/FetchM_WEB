# Label accuracy check: results

Labels of version 3 (`sha256:1e075a1e2acabf21`), snapshot `20261221T180038Z_genbank_bacteria_root`, 25 December 2026.
Plan, written first: `LABEL_ACCURACY_PROTOCOL.md`. Answers, committed before the comparison, and every difference with its reason: `label_accuracy_20261225/`.

**The reader was Claude, an AI system that also wrote and reviewed the rules. No person took part.** The numbers say how well the labels follow
the submitted text as that reader understands it. They do not say whether the submitters wrote the truth.

## Sample A: 300 genomes drawn at random from 3,832,506

| Field | Labels given | Right | 95% interval | True but too general | Wrong | Stated in the record, no label |
|---|---:|---:|---|---:|---:|---:|
| Country | 267 | 267 (100%) | 98.6 to 100 | 0 | 0 | 0 |
| Collection year | 257 | 257 (100%) | 98.5 to 100 | 0 | 0 | 0 |
| Genome type | 278 | 278 (100%) | 98.6 to 100 | 0 | 0 | 12 |
| Host | 215 | 213 (99.1%) | 96.7 to 99.7 | 1 | 1 | 1 |
| Source category | 289 | 285 (98.6%) | 96.5 to 99.5 | 1 | 3 | 0 |
| Sample type | 187 | 181 (96.8%) | 93.2 to 98.5 | 3 | 3 | 4 |
| Isolation source | 243 | 232 (95.5%) | 92.1 to 97.5 | 7 | 4 | 2 |
| Host disease | 26 | 19 (73.1%) | 53.9 to 86.3 | 7 | 0 | 1 |

"Right" includes labels where the text allows more than one answer. Counted strictly, with those as not right: host 95.3%, category 97.6%,
sample type 91.4%, isolation source 93.8%, disease 73.1%.

## Sample B: 100 unusual combinations of submitted text (harder on purpose)

| Field | Labels given | Right | Too general | Wrong | Stated, no label |
|---|---:|---:|---:|---:|---:|
| Country | 94 | 100% | 0 | 0 | 0 |
| Collection year | 94 | 100% | 0 | 0 | 0 |
| Genome type | 95 | 98.9% | 0 | 1 | 1 |
| Host | 60 | 98.3% | 0 | 1 | 0 |
| Source category | 98 | 94.9% | 1 | 4 | 1 |
| Sample type | 81 | 93.8% | 3 | 2 | 6 |
| Isolation source | 93 | 88.2% | 7 | 4 | 2 |
| Host disease | 21 | 81.0% | 4 | 0 | 6 |

## Sample C: 60 genomes with a submitted disease text (disease only)

50 labels: 46 right (92.0%, 81.2 to 96.8), 4 too general, none wrong. One disease had no label.

## What goes wrong

1. **"Invasive disease" becomes "infectious disease".** True, but the species has its own label (group A or group B streptococcal, pneumococcal).
   This is most of the disease shortfall. About 50,000 genomes carry such a text.
2. **Food read as host material:** "ready to eat product ham sliced", "Fluid - Food; Dairy", "thigh with skin" from a chicken, dried senna leaves.
3. **"Animal-associated" although a disease is recorded,** for example milk of a cow with mastitis. By the written rule it should be clinical. 3,263 genomes.
4. **A word taken out of its context:** "female abdomens" of a whitefly gave a human host; "water tank" gave pond water; chicken salad gave leafy greens; a dog treat gave a dog.
5. **Details in fields FetchM does not read,** for example "Clinical Manifestation" and "Specimen".
6. **Mangrove sediment** is soil when the medium field says soil, and marine otherwise.

## Limits

- Reader and rules come from the same system, so a mistake both make is not seen. An independent person could find more.
- Records on which both agreed were not read a second time.
- Wrong labels that are rare in the whole collection may not appear in 300 genomes. One was found in another way the same day: "Korea" was read as North Korea.
- Fields not measured: environment fields, body site, health state, place below country.
