# Isolation source: two levels

`Source_Category_SD` is the broad group (12 values). `Isolation_Source_SD` is the label under it.
Body site, sample type, environmental medium and disease stay in their own fields.
Code: `source_category.py`. Tests: `tests/test_source_category.py`.

| Source_Category_SD | Isolation_Source_SD labels |
|---|---|
| Human | human clinical material; human non-clinical material; human material (clinical status not stated); healthcare facility, when the host is human |
| Animal | animal clinical material; animal-associated material |
| Plant | plant-associated material |
| Other host (alga, fungus, protist) | alga/fungus/protist-associated material |
| Host type not stated | clinical/host-associated material |
| Food | food/food product; poultry, turkey, pork, beef and other meat; seafood; dairy; egg; plant/produce; fermented food/beverage |
| Farm and food production | agricultural environment; food processing environment; food/animal-production swab; animal feed |
| Healthcare environment | healthcare-associated environment; healthcare facility, when no human host is given |
| Natural environment | marine/coastal; freshwater/inland water; groundwater/subsurface; soil/terrestrial; geothermal/geologic; sediment (setting not stated); water (type not stated); air |
| Wastewater and engineered | wastewater/organic waste; bioreactor/engineered system; built environment |
| Laboratory | culture; laboratory environment |
| Environment type not stated | environmental material |

## Rules

1. **Material before host.** Chicken meat with host *Gallus gallus* is Food.
2. **Human samples are clinical only with evidence:** a recorded disease, a word such as patient, infection or sterile site, or a specimen normally taken
   because someone is ill (blood, urine, sputum, wound). The last one is not used for metagenomes. "Clinical" describes the sampled person or specimen. It does not
   prove that the genome's organism caused the illness.
3. **Non-clinical needs evidence too:** healthy, asymptomatic, carriage, colonization, screening. Stool, rectal or nasopharyngeal samples without either are "not stated".
4. **`pathogen.cl`** with a human host is clinical. It is the name of NCBI's "clinical or host-associated pathogen" package.
5. **When the source is blank, the submitted host gives the category**, and `Source_Category_SD_Method` is `host_only`. If the only text is "chicken" or
   "cucumber" and no host was submitted, it stays blank (`animal_or_food_not_stated`), because it may be food.
6. **When no host was standardized**, a host named in the source or environment text is used if it names one kind only ("pig feces", "mouse gut").
7. **Not stated is a real answer.** It is never folded into a more specific group.
8. The step only makes generic labels more specific, so running it twice changes nothing.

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
