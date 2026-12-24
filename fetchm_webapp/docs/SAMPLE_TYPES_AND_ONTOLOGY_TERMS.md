# Sample types, environmental medium, genome type and ontology terms

Code: `sample_material.py`, `food_material.py`, `final_labels.py`. Terms: `standardization/label_ontology_terms.csv`. Tests: `tests/test_final_labels.py`.
This is the last step of labelling. It reads the submitted fields and the labels made before it. Running it twice changes nothing.

## What each field says

| Field | Question it answers | Not allowed in it |
|---|---|---|
| `Sample_Type_SD` | What was physically sampled? "feces/stool", "nasal swab", "marine sediment", "chicken meat" | Places ("farm", "sink"), laboratory forms ("pure culture"), diseases |
| `Sample_Type_SD_Broad` | The group above it, for example Swab, Sediment, Water, Food | |
| `Environment_Medium_SD` | Which material surrounded the sample? | Places |
| `Genome_Type_SD` | Isolate, metagenome-assembled, single-cell, or enrichment/mixed culture? | |
| `*_Ontology_ID` | The official term for the label | |

- **Same words in both fields.** Sample type and medium share one vocabulary, so "lake/reservoir water" means the same in both.
- **"Specimen" and "swab" differ.** "Throat" gives "throat/oropharyngeal specimen"; "throat swab" gives "throat/oropharyngeal swab".
- **"Not stated" is a real answer.** "Marine metagenome" names no material, so the medium is "marine material (type not stated)" and the sample type is blank.
- **A lake is not water.** "Lake Zurich" alone gives no sample type. With the medium "lake water" it does.
- **The more exact field wins inside the gut.** "Human gut metagenome" with the medium "feces" is feces/stool.

## Environmental medium

Until December 2026 this field was left blank when the submitter wrote "feces" or "saliva". MIxS defines it as the material immediately surrounding the sample and
accepts terms such as blood; ENVO lists fecal material under environmental material. The submitted words are therefore labelled as they are.
A material is copied from the sample type only when it is an environmental one.

## Genome type

It rests on, in this order: the MIMAG or MISAG package; words such as "metagenomic assembly" or "single amplified genome"; the submitted metagenome source;
"pure culture", "isolate" and similar; the Pathogen, Microbe, One Health Enteric or MIGS package. `Genome_Type_SD_Method` says which.
"Single cell" written for a named species stays blank, because many submitters write it for a single colony.

## Animal, food, or not stated

"Chicken", "oyster", "milk" or "lettuce" alone can be the living animal or plant, or food. These genomes are now in "Animal or animal food (not stated)" or
"Plant or plant food (not stated)" instead of having no category.

## Ontology terms

Every label has one official term, except 17 rare diseases, mostly of plants, for which MONDO and NCIt have none.
Terms come from ENVO, UBERON, FOODON, PO, OBI, GENEPIO, MONDO and NCIt (files of December 2026). The numbers were looked up by name in those files.
The `match` column tells how well the term fits:

- `exact`: same meaning
- `close`: nearly the same, for example a label that joins two things
- `broader`: the official term is more general, for example "invasive pneumococcal disease" to "pneumococcal infection"

Use only `exact` when counts are compared with another database by ontology number.

## Limits

The rules were written and checked by Claude (AI). No person has validated the labels. Agreement found in those checks must not be reported as accuracy.
