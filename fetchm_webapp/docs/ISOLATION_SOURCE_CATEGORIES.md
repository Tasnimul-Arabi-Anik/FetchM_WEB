# Isolation source: two levels

`Source_Category_SD` is the broad group (14 values). `Isolation_Source_SD` is the label under it.
Body site, sample type, environmental medium and disease stay in their own fields. For sample type and medium see `SAMPLE_TYPES_AND_ONTOLOGY_TERMS.md`.
Code: `source_category.py`. Tests: `tests/test_source_category.py`.

| Source_Category_SD | Isolation_Source_SD labels |
|---|---|
| Human | human clinical material; human non-clinical material; human material (clinical status not stated); healthcare facility, when the host is human |
| Animal | animal clinical material; animal-associated material |
| Plant | plant-associated material |
| Other host (alga, fungus, protist) | alga/fungus/protist-associated material |
| Host type not stated | clinical/host-associated material |
| Food | food/food product; poultry, turkey, pork, beef and other meat; seafood; dairy; egg; plant/produce; fermented food/beverage |
| Animal or animal food (not stated) | the same words; for "chicken", "oyster" or "milk" alone |
| Plant or plant food (not stated) | the same words; for "lettuce" or "tomato" alone |
| Farm and food production | agricultural environment; food processing environment; food/animal-production swab; animal feed |
| Healthcare environment | healthcare-associated environment; healthcare facility, when no human host is given |
| Natural environment | marine/coastal; freshwater/inland water; groundwater/subsurface; soil/terrestrial; geothermal/geologic; sediment (setting not stated); air; water (type not stated) only when the words name natural water |
| Wastewater and engineered | wastewater/organic waste; bioreactor/engineered system; built environment |
| Laboratory | culture; laboratory environment |
| Environment type not stated | environmental material; water (type not stated) |

## Rules

1. **Material before host.** Chicken meat with host *Gallus gallus* is Food.
2. **Human samples are clinical only with evidence:** a recorded disease, a word such as patient, infection or sterile site, or a specimen normally taken
   because someone is ill (blood, urine, sputum, wound). The last one is not used for metagenomes. "Clinical" describes the sampled person or specimen. It does not
   prove that the genome's organism caused the illness.
3. **Non-clinical needs evidence too:** healthy, asymptomatic, carriage, colonization, screening. Stool, rectal or nasopharyngeal samples without either are "not stated".
4. **`pathogen.cl` written as the isolation source** with a human host is clinical. It is the name of NCBI's "clinical or host-associated pathogen" package.
   The package itself, when it is only the form a submitter used, is no evidence: screening and food samples are submitted with it too.
5. **When the source is blank, the submitted host gives the category**, and `Source_Category_SD_Method` is `host_only`. If the only text is "chicken" or
   "cucumber" and no host was submitted, it is "Animal or animal food (not stated)" or the plant version, because it may be food.
   A source text that only names the host, such as "human", gets the general label of that host group.
6. **When no host was standardized**, a host named in the source or environment text is used if it names one kind only ("pig feces", "mouse gut").
7. **Not stated is a real answer.** It is never folded into a more specific group.
8. The step only makes generic labels more specific, so running it twice changes nothing.

## What a label rests on

Each genome's labels are made from its own full NCBI record (`submitted_record.py`). The method column names the submitted field, so weaker evidence can be filtered out.
The order is: isolation source, then the specimen named in another field, then the fields below. A submitted host is never replaced.

| Method | Meaning |
|---|---|
| `isolation_source` | The submitted isolation source |
| `submitted_sample_type`, `submitted_isolation_site`, `submitted_environment_medium`, `submitted_environment_local_scale` | Isolation source was empty; the specimen or setting is named in that field. `Source_Text_Field` says which |
| `submitted_source_type`, `submitted_ifsac_category` | NCBI pathogen fields: human, animal, food or environmental, and the IFSAC food category |
| `submitted_metagenome_source`, `submitted_environment_broad_scale` | The kind of metagenome a genome was assembled from, or the broad setting |
| `host_only`, `host`, `host_text` | Only the host is known |
| `ncbi_package` | Only the sample package the submitter chose, such as "clinical or host-associated". The weakest evidence; it never gives a label, only the category |

`Host_SD_Method` uses the same names when the host comes from one of these fields. `earlier_name` means that NCBI renamed the species.
"Pathogen: environmental, food or other" alone says too little and stays blank.

A bare ontology code in a submitted field gets its official name in front: `ENVO:00002003` is shown as `fecal material [ENVO:00002003]`. The names are in
`standardization/ontology_code_names.csv`. Codes used by fewer than 20 genomes are left alone, because many of them come from dragging a cell down in a spreadsheet.

## Compared schemes

| Scheme | What was taken from it | What does not fit here |
|---|---|---|
| [GOLD](https://gold.jgi.doe.gov/help) (environmental, host-associated, engineered) | Engineered kept apart from natural environments; hosts split by kind | Food has no group of its own |
| [EnteroBase Source Niche](https://enterobase.readthedocs.io/en/latest/pipelines/backend-metaparser.html) | Two levels; human, food, environment and laboratory kept apart | Made for enteric pathogens; no plant, wastewater or marine group |
| NCBI One Health Enteric `source_type` (human, animal, food, environmental, other) | The first split a user expects | Too broad for environmental genomes |
| [IFSAC food categories](https://pmc.ncbi.nlm.nih.gov/articles/PMC6317073) | Food by commodity; collapsible levels | Food only |
| [BacDive isolation sources](https://bacdive.dsmz.de/isolation-sources) | Vocabulary check | One strain can have several tags, so counts overlap |

EnteroBase reports that its trained classifier fell from about 80% to about 60% accuracy as new terms appeared. That is why unknown text here goes to a review queue instead of the nearest group.

Status: written and reviewed by Claude (AI) on 2026-12-24. No person has validated the labels, and agreement figures must not be reported as accuracy.
