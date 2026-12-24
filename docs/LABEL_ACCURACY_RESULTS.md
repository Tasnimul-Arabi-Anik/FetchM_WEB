# Label accuracy check: results

Two rounds: version 4 (`sha256:5406b28af5cd7ef5`, live since 25 December 2026, 05:46) first, then version 3 (live before that).

# Round 2: version 4

Rules frozen in commit `b3d7c15` before the sample was read; blind answers committed in `0f32bea` before the comparison. New random genomes (seed 20261226);
genomes of round 1 were left out. All answers, differences and reasons: `label_accuracy_v4/`. The same AI reader as in round 1, with the same limits (below).

## 300 genomes drawn at random from 3,832,506

| Field | Labels given | Right | 95% interval | True but too general | Wrong | Stated in the record, no label |
|---|---:|---:|---|---:|---:|---:|
| Country | 275 | 275 (100%) | 98.6 to 100 | 0 | 0 | 0 |
| Collection year | 263 | 263 (100%) | 98.6 to 100 | 0 | 0 | 0 |
| Genome type | 295 | 295 (100%) | 98.7 to 100 | 0 | 0 | 2 |
| Host | 193 | 191 (99.0%) | 96.3 to 99.7 | 0 | 2 | 1 |
| Source category | 286 | 279 (97.6%) | 95.0 to 98.8 | 4 | 3 | 1 |
| Host disease | 30 | 29 (96.7%) | 83.3 to 99.4 | 1 | 0 | 2 |
| Sample type | 199 | 192 (96.5%) | 92.9 to 98.3 | 3 | 4 | 5 |
| Isolation source | 243 | 228 (93.8%) | 90.1 to 96.2 | 10 | 5 | 2 |

Counted strictly, with "the text allows both" as not right: host 94.3%, category 96.9%, sample type 94.0%, isolation source 91.8%, disease 96.7%.

## 100 unusual wordings, and 60 genomes with a submitted disease

- Unusual wordings: country, year and genome type 100%; host 98.3%; category 93.9%; isolation source 91.6%; sample type 89.4%; disease 78.6% (11 of 14, none wrong).
- Submitted disease: 46 of 47 right (97.9%, 88.9 to 99.6), 1 too general, none wrong.

## Did version 4 improve the labels?

Both versions on the same new genomes:

| | Version 3 | Version 4 |
|---|---:|---:|
| Disease right, 300 random genomes | 23 of 30 | 29 of 30 |
| Disease right, 60 with a submitted disease | 41 of 47 | 46 of 47 |
| Genome type given, 300 random genomes | 266 | 295 |

**Host, category, isolation source and sample type are not measurably better or worse.** Only 4 of the 400 genomes changed there (all for the better). The small differences between
the two rounds come from the samples and lie inside the intervals. The other corrections of version 4 are real but each concerns few genomes.

## Mistakes found in version 4, for a later version

1. The place is taken for the sample: bedding of a cattle farm gave a cow, "Plant soil" gave a plant, mites from a house gave the house, a colonized patient of "Facility A" gave the building.
2. One of several specimens is picked ("skin, tongue", "heart kidney liver spleen", a dish with spinach and cheese).
3. Rock and rock cores have the source label soil; a hot spring mat whose medium says "terrestrial" too.
4. "Spleen of a stillborn baby" gave placental or fetal tissue; "BLD-VEN-HAND" (blood from a vein) gave skin; "nasal secretion" gave wound exudate.
5. Short or foreign words without a label: "Abszess", "pond", "choanae", "surgical screws", "sea whip gorgonian".

# Round 1: version 3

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
