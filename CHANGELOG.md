# FetchM Web change list

What changed for people who use the data. Newest first. Every release that changes
labels gets an entry here with its rule version, so a paper can say which labels it used.
Dates are Bangladesh time. The labels are made by rules and an automated (AI) review. Their accuracy was measured by an AI reader, not by an independent person: `docs/LABEL_ACCURACY_RESULTS.md`. Earlier detailed notes: `docs/releases/`.

## 2026-12-30: `2026.12-full-ai-screen-v7.6`

Rule version `sha256:0bb49bd770fcf9b7`. One label or more changes for 98,620 of 3,832,506 genomes; for 50,873 of them only empty labels are filled. No submitted text changes, nor do date and genome type. Found by AI models that read all 119,836 different sample descriptions, not by an independent person: `docs/FULL_SCREEN.md`.

- **Sample type** (47,433 genomes). Filled where the record names the material, the swab or the surface; sediment, soil and water named by the setting that stands in another field (lake, river, sea, desert, forest); swabs of several body sites named as such.
- **Country** (15,448). Regions with their own entry in the INSDC country list get it everywhere (Hong Kong 9,724 genomes, Virgin Islands 1,181, Svalbard 1,121, Reunion, Taiwan, Greenland, Puerto Rico and others); samples of the open sea get the ocean (about 1,660); a country named only in the text fills an empty label (480).
- **Body site** (13,508). Filled from the specimen; removed where a swab covers several sites.
- **Host** (12,276). Oysters, shrimps, fish, mushrooms, crops, algae and lichens named in the record; dogs no longer read as wolves through a misspelled name; wood fuel no pig; a "bovine farm" no animal. Broad names replaced by the species that is named.
- **Host disease** (10,897). Nasopharyngeal and other cancers, abscess, sepsis, pressure ulcer and others filled. As was agreed for salmonellosis, the germ names the illness: *Shigella* gastroenteritis is `shigellosis`, *Campylobacter* gastroenteritis `campylobacteriosis`, "STEC diarrhoeal disease" `Shiga toxin-producing Escherichia coli infection`.
- **Isolation source** (10,373), **health state** (4,878) and **source group** (2,316) follow the corrected fields. An empty isolation source stays empty when the submitter gave none, unless a clinical origin is stated.

## 2026-12-29: `2026.12-agreed-choices-v7.5`

Rule version `sha256:62f14ca064053f2f`. One label changes for 11,390 of 3,832,506 genomes. No submitted text changes. These are choices of definition, made by the owner of FetchM on 28 December 2026 before the human review (method `agreed_definition`).

- **Host disease** (about 7,900 genomes). "Salmonella gastroenteritis" is `salmonellosis`, no longer `gastroenteritis`.
- **Isolation source of animals** (3,246). Urine, feces, swabs and the like of an animal are `animal-associated material`. They stay `animal clinical material` where an illness, a wound, a clinic, a veterinary laboratory or a necropsy is named. Sample type, body site and host stay as they were.
- **Isolation source of brine pools and salt ponds** (230). `marine/coastal environment` where the sea is named; elsewhere they stay `geothermal/geologic environment`.
- An empty isolation source stays empty when the submitter gave none; the website counts it as "not given".

## 2026-12-28: `2026.12-two-readers-v7.4`

Rule version `sha256:c32993fc922b4db2`. A label changes for 255,118 of 3,832,506 genomes. No submitted text changes, except that 5,622 collection dates were read again from NCBI's records. Found by two blind tests in which AI models labelled 14,500 genomes without seeing FetchM's labels, not by an independent person: `docs/BLIND_TEST_10000.md`, `docs/BLIND_TEST_4500.md`.

- **Empty labels whose answer stood elsewhere.** The title, the description, the sample and NCBI's sample form now fill gaps; they never replace a submitted value. Sputum comes from the lower respiratory tract, tissue from a tissue site, cerebrospinal fluid from a sterile site.
- **Genome type.** A cultured organism without any sign of a metagenome is an isolate genome (method `no_sign_of_metagenome`).
- **The species behind a food** (about 7,000 genomes). "Spinach", "raw almond", "kratom powder" and "beef carcass" name their plant or animal as chicken meat already did (method `animal_or_plant_of_the_food`). Mixed foods name none.
- **Illnesses.** Injury, burn, respiratory failure, kidney disease, Guillain-Barre syndrome and others have a label. "Non healthy" is ill; "non-cystic fibrosis" names no illness.
- **Country.** Samples from the open Pacific near small islands are "Pacific Ocean", fjords of Greenland "Greenland".
- **Words taken for something else.** "Rock lobster" is a spiny lobster, an "apple snail" no apple, a "nut cracker" no bird, "OT" beside a patient no room, hospital waste water is wastewater, thermal streams are geothermal.

## 2026-12-28: `2026.12-gut-samples-v7.3`

Rule version `sha256:65b0d9f4d3ed9b09`. A standardized label changes for 296,161 of 3,832,506 genomes, not counting renamed broad groups. Country, date and genome type stay as they were. No submitted text changes. The 429 most used descriptions, which cover 63% of all genomes, were read for this version by an AI model, not by an independent person.

- **A gut is not its contents.** "Human gut metagenome" names the organ, not the material. These samples were called "gut content" and are now `gut sample (material not stated)`, `cecal sample (material not stated)` or `rumen sample (material not stated)`. `gut content` and the like stay where the submitter wrote contents, digesta or fluid, and for the cecal samples of the US slaughter programme.
- The broad group "Host excretion or gut content" is now called "Host excretion or gut sample". Only the name changes.
- **Host of meat** (57,865 genomes). "Chicken breast" had the host *Gallus gallus*, but "chicken carcass", "comminuted beef" and "pork" had none. Now chicken, turkey, beef and pork all name their animal (method `animal_of_the_food`). Mixed meat names none.
- **A person in a hospital is not a building** (22,612). "Hospital" with a human host is human material, clinical only when an illness or a patient is named.
- **Water alone** (16,543) is no longer grouped as a natural environment: it may come from a tap.
- **Sample types.** Saliva and dental plaque named as the environment count (5,969). Soil of farmland is agricultural soil (9,939). A swab of nose, throat and perineum is `swab (several body sites)`; a "stool/rectal swab" is a gut sample.
- **Hydrothermal vents** (21,341) are named in the local scale; their source stays marine.
- **Disease.** "Ankylosing spondylitis patient" and the like, written as the environment, name the disease (2,802).
- **Where a second AI model disagreed** (9,909 genomes). A local model (Gemma 4) named the source group of the 123,907 rarer descriptions without seeing the label. The disagreements used by three or more genomes were read. Meat with a named animal gets that animal's food group; rumen and cloaca samples are from animals; a pig feeder or a shed is a farm, not a pig; "seawater" beside a snail is where it lived, not the sample; milk of a woman is human milk; a "non-human primate" is no person; a seaweed is no plant.
- **Last reading of the rest** (7,601 genomes, 1,944 descriptions). The rarest disagreements were read too, and every host, sample type, body site and disease whose own words are not in the submitted text.
  - Disease: a gallbladder cancer is no bladder cancer; "M. abscessus lung disease" is a nontuberculous mycobacterial disease; pigeon paratyphoid is salmonellosis; urine, ear, udder, hospital and joint infections get their own label in place of "infectious disease"; misspelled names are read.
  - Host health: a "control soil" or a "control strain" is not a healthy host; "none provided" is no health; "ill" is diseased.
  - Hosts: a cheese plant, a prairie soil and a salmon factory are no hosts; napa cabbage, black pepper, clover, blackberry and some 60 others have their own name.
  - Sample type and site: a mud volcano on land is no deep-sea sediment, a fuel cell no fuel, "pre-chill" no chili, palm oil no palm of a hand. The new list is `standardization/sample_word_corrections.csv`.
  - Soil of a river bank, a bog or a wetland is soil, not fresh water.

## 2026-12-27: `2026.12-rare-words-v7.2`

Rule version `sha256:4f20cf6cc0b02f08`. A label for the host, source group, isolation source or sample type changes for 56,301 of 3,832,506 genomes. Another 756,000 only get an empty field filled: the body site or the health of the host. No submitted text changes. Every rarely used description (123,907 of 124,336) was read against its labels by AI models, not by an independent person: `docs/RARE_WORDING_REVIEW.md` in the web app.

- **Isolation source** (34,979 genomes) and **source group** (22,924). A farm, a slaughterhouse or a kitchen is a place, not an animal or food. Pet food is animal feed. Wetland soil is soil. Mutants and passaged strains are cultures. "Facility 3" with the site "nares" is a person. Many foods, plants, objects and places had no label.
- **Sample type** (22,418). An ear, vaginal or nasal discharge is no wound discharge; an abscess swab is abscess material; a urinary catheter is a device; a "beef cow" is no beef. Misspelled, shortened and foreign names of specimens are read ("Bloed", "sptum", "trach asp").
- **Host** (4,632). A "chicken farm" without a submitted host gives no host (3,242 emptied). Hosts written as "fish", "shrimp", "spinach" and a few more now have a name (1,390).
- **Health state.** 92,202 genomes with a named illness and no word of carriage, screening or health count as "diseased". The method is `named_illness`.
- **Body site.** 690,352 genomes without a submitted site get the one their sample comes from, for example feces: gastrointestinal tract, urine: urogenital tract. The method is `sample_type`, so these can be left out.
- Single phrases that fit no rule are in `standardization/reviewed_descriptions.csv`, with the method `reviewed_description`.

## 2026-12-27: `2026.12-words-reread-v7.1`

Rule version `sha256:27c3778c2dc8d5c6`. The main labels of 8,819 of 3,832,506 genomes change; 763 of them only get one scientific name in place of an everyday one. No submitted text changes. Found by an AI reading of the submitted texts against their labels, not by an independent person.

- **Hosts.** A sea lion is no lion, a prairie dog no dog, a "male Dolphin_J" no man. Soil beside a body, a patient's room or sink and infant cereal have no human host. The new list is `standardization/host_word_corrections.csv`.
- **One name for one host.** "Carrot" and *Daucus carota* are one label.
- **Sample types.** "Sputum or BAL" and "blood or CSF" no longer count as one of the two. A person has no plant tissue: human gut samples with "grass" as the environment are gut content. A pustular stromatolite is no pus, a sampling sponge no sea sponge, a food crop no crop of a bird.
- **Places.** "Food industry environment" is a place, not food. Water, beds and tools of patients belong to the healthcare environment.
- **Food.** Fish and crab are seafood, not meat or vegetables; a sandwich is mixed food, not cheese; fish meal and bone meal are animal feed.
- **Countries and seas.** The South China Sea is not China, the Gulf of Mexico not Mexico, turkey meat not Turkey.
- **Dates.** 109 dates are taken out: `1900-01-01`, which stands for an empty date, and dates later than the release of the genome.

## 2026-12-26, night: `2026.12-country-from-coordinates-v7`

Rule version `sha256:de6ba902030853ce`. 71,276 of 3,832,506 genomes get a country or a sea. No other label changes.

- **Country or sea from the submitted coordinates**, only when the record names no place at all. A named place always wins. Land and up to 2 km off the coast gives the country; farther out it gives the sea. Disputed areas, 0/0 and unclear text give nothing.
- 18,217 genomes get a country and 53,059 a sea. Where a record gives both a country and coordinates on land, they agree for 97.0% of 1,119,114 genomes (98.4% when Hong Kong and China, Svalbard and Norway, the Virgin Islands and the United States count as the same).
- The new column `Country_Source` names the field the country came from.
- Maps: Natural Earth (public domain), `tools/build_place_shapes.py`.

## 2026-12-25, afternoon: `2026.12-words-in-context-v6`

Rule version `sha256:a4d2b02f6b31270e`. 3,407 of 3,832,506 genomes get another label.

Words that were taken for something else. Found by comparing the labels with BacDive's, then searched for in every submitted source (`docs/BACDIVE_CHECK.md`).

- **Industry.** "Cutting fluid" is no body fluid, a "milk powder plant" no plant, a "bioreactor fed on potato starch" no food.
- **Things.** Showerheads and tooth brush holders are no patients; a sink, floor or bed rail in a hospital is the healthcare environment, also when the submitter named a human host.
- **Plants.** Roots, stems and root nodules in soil are plant material; "potato rhizosphere" and "diseased strawberry" are not food; a "rye ear" is no ear and "palm wine" no skin.
- **Next to an animal.** Soil under a carcass is soil. A diseased fish is an animal, not food.
- **Plants of unknown species** ("tree sap", "seagrass beds") had the category "Animal or animal food (not stated)". Seaweed and microalgae count as algae, not plants.
- **A named host outranks the place.** With the host "Acropora" and the isolation source "marine", the source is the coral, not the sea. The same for a poplar from a "deciduous woodland" and for the "crop" of a chicken, which had been read as a field. It holds only when the submitter named the host and no sampled water, soil or sediment.
- **Hosts.** A hot dog is no dog, a sea cucumber no cucumber, a cocoa bean no bean, a leaf hopper no plant.

## 2026-12-25, afternoon: a typed word means the same everywhere

The labels do not change (rule version `sha256:5406b28af5cd7ef5`). Reported by a visitor.

- Explore, in isolation source, sample type, host disease and place: a typed word stands for every label with that word, and the page lists them. Before, "wound" was read as "wound/lesion specimen" in all countries, which left out "wound/lesion swab", but found those swabs in the report of one country.
- A click on a bar or a count still shows that label alone. In addresses, `=` means one label alone: `f_sample==wound/lesion swab`.
- Selections saved as an address earlier that day with a plain word in these four fields can hold more genomes now.

## 2026-12-25, 11:22: the refresh looks after itself

The labels do not change (rule version `sha256:5406b28af5cd7ef5`). Details: `docs/BACTERIAL_AUTOMATIC_UPDATES.md`.

- A failed refresh is repeated: the same step after 2 hours, a new list of genomes after 3, 24 and 24 hours.
- A step cut off by a power cut starts again. Before, it stayed marked as running and blocked every later refresh.
- Messages by e-mail about a failed or late refresh or backup, a full disk, and finished refreshes with the share of new genomes that got each label.
- Old copies go once a day: Global Insights versions except two, prepared reports of earlier data, and earlier lists of genomes except the present, the previous and the newest two. The accession numbers of each removed list are saved first.
- Each refresh reads one of 26 parts of the older genomes again, about a year for all. Corrections are taken over, values that NCBI no longer shows are kept, every change is listed in `data/record_changes`, and nothing is written when more than 5% would get another label.

## 2026-12-25, 10:06: a quicker first search

Code `bf62fe7`. The labels do not change. The search list is prepared before the first visitor needs it, and the old address of the tab icon answers.

## 2026-12-25, morning: `2026.12-taxonomy-serotypes-and-dates-v5`

Code `ea7a9e2`, live since 08:43 (a small correction followed the same morning), applied to snapshot `20261221T180038Z_genbank_bacteria_root`. The number of the label rules stays `sha256:5406b28af5cd7ef5`, because no rule table changed; name the version above when you cite the labels.

- **Taxonomy.** 1,325,662 genomes of the first inventory were stored without an NCBI number, so they had a genus and species but no phylum, class, order or family. Their exact organism name gives the number back for all but 314. Genomes with a phylum: 2,360,038 before, 3,691,217 after. NCBI's taxonomy files are now refreshed before each placement.
- **Serovars are not species.** A serovar name with brackets was counted as a species of its own (35 Salmonella labels with 8,466 genomes). All count under their species now.
- **Serotype.** New columns `Serotype_SD`, `Serotype_SD_Method` and `Submitted Serotype`, filled for about 433,600 genomes from the organism name or the submitted serotype. It is not predicted from the sequence. Lists, sequence types and notes stay blank.
- **Date ranges.** "1900/2015" was read as the year 1900. A range over more than five years has no collection year now; a shorter one keeps its first year and is marked as a range.
- **Explore.** Several values per field, "contains", sample group, serotype, continent, genome quality, random sets (also per country, species or year), and lists of your own accessions. Bars of the charts lead to their genomes. NCBI downloads can include proteins, genes and annotation.
- **Explore, for more questions.** Everyday words (cow, UK, CSF, UTI), strain names, state or city, release date, number of contigs, NCBI's species name check, leaving a group out, tables of two fields, every count as a file, and a sentence for the methods section. The home search also finds serotypes, BioSample and BioProject numbers and strains. Tried with 109 made-up research questions: 97 answered, 3 partly, 9 not (they need sequence analysis or data that FetchM does not hold; the Help page says where to find most of it).
- **Security.** Signing in can no longer lead to another site. Attempt limits count each visitor, not all together, and hold for all server processes. A new password ends older sessions. The reset page does not tell who has an account. Administrator names cannot be registered. Short forms are limited to 2 MB. Pages load nothing from other sites except Cloudflare's visitor counter. The log keeps only the network of a visitor's address. Four libraries with known weaknesses are renewed.
- **Serving.** 4 processes with 24 threads each, and at most 16 tables sent at once per process.

## 2026-12-25, morning: the whole search box in the first screen

Code `4e10b57`, live since 06:42. The labels do not change (rule version `sha256:5406b28af5cd7ef5`).

- Home page: the question and the introduction stand beside the dials, so the search box and its examples fit in the first screen of a small laptop.
- The feedback link stays readable under the mouse, and its form comes into view when it opens.
- Status page: "Scientific QA: warning" is now "Automatic data checks: passed", with a sentence that an AI checked the labels and no independent person has done so yet. Any other failed check still shows a warning.

## 2026-12-25, morning: home page with three dials

Code `f95cc1a`, live since 06:34. The labels do not change (rule version `sha256:5406b28af5cd7ef5`). The three numbers of the home page became dials beside the headline: each ring has 60 marks and shows a share of all genomes
(89% name a country or sea; 10 species hold 48% and 10 genera 54% of the genomes). The search box is in the first screen of a small laptop, the introduction and the citation use the full width,
and the page says the date of its data. No new script or library.

## 2026-12-25, morning: `2026.12-disease-and-genome-type-v4`

Rule version `sha256:5406b28af5cd7ef5`, code `a568e65`, applied to snapshot `20261221T180038Z_genbank_bacteria_root`, live since 05:46. It replaces v3 below. All 3,832,506 genomes were
rewritten (04:46 to 05:42) and then compared one by one with the tested run: no difference, and no submitted text was lost. 416,028 genomes have another label than before.
Accuracy on new random genomes, measured before release: `docs/LABEL_ACCURACY_RESULTS.md`; the Help page says it in short.

- **Disease:** "invasive disease" of a species with its own label gets that label (group A and B streptococcal, pneumococcal). More disease fields are read, spelling mistakes of one letter are understood,
  and a named disease comes before "infection". 67,030 genomes change; 7,462 more have a disease.
- **Genome type:** 301,777 more genomes are known to be isolates, from the ENA checklist, the title or a strain name.
- **Source:** food that was read as host material, animals with a recorded disease (now clinical), algae, mangrove soil and animal feed. 28,904 genomes.
- **Sample type:** 21,211 genomes, mostly activated sludge, seawater, forest soil, wounds and prepared food. Body health state: 6,128 more.
- **Host:** 1,042 genomes; words such as "female" of an insect or "treat" for a dog no longer give a host.
- **Country:** "USSR" is **Soviet Union** (134 genomes; was "Northern Asia"). "Korea" is **South Korea** (285; was North Korea, also for Seoul). "Borneo: Sabah" is Malaysia (55). "Georgia: Atlanta" is the United States (26).
- **Region:** Russia and the Soviet Union are in Eastern Europe, as in the United Nations list M49 (17,969 genomes; were in Asia). One spelling for South-eastern Asia (72,640).

## 2026-12-25, night: sequences straight from NCBI, a map, and one page for all genomes

Code `87103ed`, live since 03:42. The labels do not change (rule version `sha256:1e075a1e2acabf21`).

- **Sequences come from NCBI straight to your computer, without an account or a queue.** Every Explore tab has them for the genomes you filtered: one ZIP for up to 100 genomes, several for up to 1,000, and above that the accession list with the commands for NCBI's Datasets program. The page tells the expected size.
- The signed-in page stays for quality checks and for files sorted into folders on our server.
- **New page "Explore": all 3.8 million genomes at once,** with the same filters, counts, tables (up to 500,000 genomes each) and sequences.
- The home page has a world map and eight groups (human, animal, food, plant, sea, fresh water, soil, wastewater). Each leads to its genomes. A drawing shows how different wordings become one label.
- Downloads of a filtered table read only the chosen rows: Bangladesh out of all genomes takes half a second instead of 30.
- The table behind the new page is made again with every refresh of the genomes. The earlier one serves until then and is removed afterwards.

## 2026-12-25, night: one app, and job files kept for a week

Code `6f128b6`, live since 03:05. The labels do not change (rule version `sha256:1e075a1e2acabf21`).

- **Files of sequence downloads and quality checks are deleted 7 days after the job finishes.** The pages for starting a job, the job list, the job page, the e-mail and Help say so. The same job can be run again at any time.
- Seven services run instead of 41. The other 34 belonged to the catalogue that was replaced in May or were spare.
- One checked backup is made every Friday at 04:00 on the second disk (`ops/backup.sh`).
- The website and the worker that refreshes the genomes every two weeks now run the same code. They were two branches before.
- Administrators see the day of the last backup, with a warning when it is old or failed.
- The refresh worker locked tables of the genome database every few seconds. It now sets the database up once, so backups no longer break.

## 2026-12-25, night: clearer pages

Code `b6cb828`, live since 01:54. The labels do not change: rule version `sha256:1e075a1e2acabf21`, as in v3 below. Only the website changes.

**Reports**
- Charts show the standardized labels first. A switch on each chart shows the text as submitted.
- New summary "At a glance", with one line each for place, time, host, source, sample, disease, genome type, size and quality.
- Every chart says how many genomes it stands on. Bar charts have a log scale. Images are saved with a title, the taxon and the data date.
- The map colours by powers of ten, so small countries stay visible. Singapore, Hong Kong and other places without a shape on the map are now dots; they were missing before.
- "High, medium and low quality" are now called by what they measure: CheckM completeness.
- The Pearson and Spearman lines over collection year are gone. The yearly median replaces them.

**Explore tab**
- Filter genomes by country, host, source, sample, disease, genome type, assembly level and year. Count them by any field, page through them, and download only those.
- Downloads come in a short version (76 standardized columns) and a full version (115 columns).

**Search and other pages**
- Search finds short names (E. coli), 12,474 earlier names (Clostridium difficile, Firmicutes), names with a typing mistake and GCA numbers.
- New page "What the columns mean" for all 115 columns.
- Home, About, Browse, Downloads and API pages are shorter and say things in plain words. Unknown addresses show an error page instead of the sign-in page.

**Global Insights: corrected numbers and new figures**
- Genera: 5,142, as in the NCBI taxonomy. The page and the home page said 6,821, because family names such as "Lachnospiraceae bacterium" were counted as genera.
- Source groups are now the source categories of the labels: Human 50.3%. The page said 52.3% "Human-associated", because words such as "blood" and "stool" counted as human for animals too.
- Submitted environment fields were reported as 0%. They were looked for under old column names.
- Two cards showed zero species. The current year is marked as incomplete.
- All nine figures were redrawn. Figure 1 is now a real overview with six panels. In figures 3 and 5 labels no longer cover bars.

## 2026-12-24, night: `2026.12-ontology-and-sample-types-v3`

Rule version `sha256:1e075a1e2acabf21`, applied to snapshot `20261221T180038Z_genbank_bacteria_root`, live since 22:47. It replaces v2 below. All 3,832,506 genomes were rewritten.

**Every label has an official term**
- Isolation source, sample type, environment medium and host disease labels carry an ontology number (ENVO, UBERON, FOODON, PO, OBI, GENEPIO, MONDO, NCIt). Only 17 rare diseases have none. `label_ontology_terms.csv` says whether the term is exact, close or broader. Wrong earlier numbers, such as "liquid water" for groundwater, are corrected.

**Labels**

| | v2 | v3 |
|---|---|---|
| Source category | 3,629,397 (94.7%) | 3,663,661 (95.6%) |
| Isolation source label | 2,766,047 (72.2%) | 3,034,031 (79.2%) |
| Sample type | 1,649,487 (43.0%) | 2,441,478 (63.7%) |
| Environment medium | 836,425 (21.8%) | 1,274,817 (33.3%) |
| Genome type (new) | 0 | 3,461,337 (90.3%) |
| Host | 2,585,965 (67.5%) | 2,595,155 (67.7%) |

- Of the 2,904,666 genomes with a usable isolation source text, 99.4% have a label. Most of the remaining category gaps are genomes for which nothing was submitted.
- Sample type and medium hold only materials. Places ("farm"), laboratory forms ("DNA extract", "single cell") and diseases ("urinary tract infection") left them: about 110,700 sample types. Laboratory forms are now in the new field `Genome_Type_SD`.
- Two new categories, "Animal or animal food (not stated)" and "Plant or plant food (not stated)", for text such as "chicken" or "lettuce" alone.

**Hosts**
- About 22,000 genomes get a more exact or corrected host. Teratoscincus przewalskii was filed as Reptilia, Black Tiger Shrimp as tiger, cattle tick as cattle, sweet potato as potato. See `fetchm_webapp/docs/HOST_NAMES.md`.
- About 11,000 genomes get a host that was named only in the isolation source or medium.
- About 1,900 lose a host that was not one: animal feed, sampling sponges, treatment plants, and text such as "Tool" or "Hospital surface".
- One host has one label: "Giant panda" and "Ailuropoda melanoleuca" were counted apart.
- Lichens and algae are no longer in the category Animal.

**Downloads and filters**
- New columns: `Genome_Type_SD`, `Genome_Type_SD_Method`, `Sample_Type_SD_Broad` and eight `*_Ontology_ID` columns. New sequence filters: genome type and sample group.

## 2026-12-24, evening: `2026.12-full-records-v2`

Rule version `sha256:a59e04803e2a52ee`, applied to snapshot `20261221T180038Z_genbank_bacteria_root`, live since 18:40. It replaces v1.1 below. All 3,832,506 genomes were rewritten.

**Details of the wrong sample removed**
- About 47,000 genomes carried the host, place, date or disease of another sample. Older lookups read Japanese and European sample numbers (SAMD, SAMEA) as the American number with the same digits. Every genome now has the details of its own sample.

**Nothing submitted is dropped any more**
- The full NCBI sample record of every genome was read again. About 30 fields are kept, including many that were never stored: metagenome source, food category, source type, sample package, host age and sex, reason for sampling.
- New columns: `Location_Detail_SD` (state, city or site, 1,369,967 genomes), `Collection_Date_SD` with `Collection_Date_Precision` (day, month or year, 3,233,332 genomes), `Source_Text_Field`, and the submitted location and date as written.
- `Fields From Earlier Record` lists values that NCBI showed earlier for the same sample and no longer shows.

**Labels**

| | Before | After |
|---|---|---|
| Source category | 3,005,284 (78.4%) | 3,629,397 (94.7%) |
| Isolation source label | 2,497,966 | 2,766,047 |
| Host | 1,989,544 (51.9%) | 2,585,965 (67.5%) |
| Host disease | 92,207 | 375,695 |
| Host health state | 87,680 | 412,312 |
| Country | 3,296,447 | 3,429,006 |
| Broad environment | 1,450,272 | 1,709,208 |

- When the isolation source is empty, the other submitted fields are used. The method columns say which field a label rests on, so weaker evidence can be filtered out.
- 57 host names pointed to the wrong species number, for example wombat to dugong and squid to flying squirrel.
- "Whole organism", "pure culture" and "single cell" are no longer read as a specimen. This removes about 40,000 general isolation-source labels; the category stays when the host is known.
- "No disease" and "no sepsis" no longer count as a disease.

**Pages**
- Browse lists all 27,261 named species and genera of the current genome set, with pages. It had shown 100 taxa from May 2026. Links to the old May reports lead to the current report of the same taxon.
- Charts in large reports send counts instead of every genome: the Salmonella enterica charts shrink from 78 MB to 0.5 MB. Every genome is still counted. In charts over time, genomes of the same year with a similar value share one square when a taxon has more than 3,000 dated genomes.

## 2026-12-24, later the same day: `2026.12-source-categories-v1.1`

Rule version `sha256:56198aa2ada49be4`, applied to snapshot `20261221T180038Z_genbank_bacteria_root`. It replaces v1 below, which was live for a few hours.

- Host disease: about 17,000 genomes with a named disease that was left blank now have a label, for example gonorrhea, invasive pneumococcal disease, anthrax, typhoid fever and fowl cholera. About 5,000 general labels ("infectious disease") become specific.
- Labels that said the opposite of the text are removed or corrected, for example "non-CF patient" as cystic fibrosis, "no-sepsis" as sepsis, and nontuberculous mycobacteria as tuberculosis.
- Healthy, carrier, colonized, an organism name alone and a symptom alone still have no disease label. A value that names two diseases is left as it was.
- Isolation source: about 3,300 genomes whose label contradicted the submitted text, for example pork chops without a food label, red panda feces under Plant, and bioreactors as host material.

## 2026-12-24: `2026.12-source-categories-v1`

Rule version `sha256:d9dc0afc5af3c155`, applied to snapshot `20261221T180038Z_genbank_bacteria_root`.
The labels before this release (`sha256:d91804be7cc05c8b`) are kept permanently as a file.

**Isolation-source labels**
- New broad level, `Source_Category_SD` (12 groups), with `Source_Category_SD_Method` saying what it rests on. See `fetchm_webapp/docs/ISOLATION_SOURCE_CATEGORIES.md`.
- Human sources are split into clinical, non-clinical and clinical status not stated. Environmental material is split into marine, freshwater, soil, wastewater, groundwater and geothermal.
- Stomach samples are labelled gastric tissue. Wrong labels found across species are corrected, for example foods and places that were called clinical.
- About 2.25 million of 3.83 million genomes change in at least one field, mostly to a new label name. Saved filters that use "clinical/host-associated material" or "environmental material" will return fewer genomes.

**Keeping the previous labels**
- A full re-standardization or full refetch first saves every current label to a file. It stops before any change if that fails.
- One previous version is kept and older ones are deleted after a successful run. `tools/label_archive.py` lists, checks, restores or permanently keeps a saved version.

**Speed**
- Metadata report pages and the home page open faster (report pages about 4 s to 0.3 s). No label or number changed.

## 2026-12-22
- Data refresh: 3,832,506 genomes (`20261221T180038Z_genbank_bacteria_root`).

## 2026-12-18
- Species metadata reports can be filtered by country, and their figures can be exported.
- Refresh workers recover interrupted scans, limit retries and show failures.

## 2026-12-08
- Data refresh: 3,704,577 genomes (`20261207T180035Z_genbank_bacteria_root`).

## 2026-11-24
- Data refresh: 3,547,035 genomes (`20261123T180036Z_genbank_bacteria_root`).

## 2026-11-10
- Data refresh: 3,497,378 genomes (`20261109T180044Z_genbank_bacteria_root`). The refresh due on 27 October failed, so there is no snapshot for that date.

## 2026-10-13
- Automatic refresh every two weeks begins. It adds new genomes and does not re-read ones already present.
- Data refresh: 3,388,828 genomes (`20261012T194443Z_genbank_bacteria_root`).

## 2026-06-16 to 2026-07-07
- Rule version `sha256:d91804be7cc05c8b`, in use since 16 June.
- Two later corrections changed stored labels without changing that rule version: source and environment fields (24 to 25 June) and five semantic rules (7 July). Labels exported between 16 June and 7 July can therefore differ from later ones under the same rule version.

## 2026-06-10
- All genomes re-standardized (rule version `sha256:c8e0c22f61cab63e`).

## 2026-05-25 to 2026-06-02
- The whole of GenBank Bacteria becomes one dated snapshot, replacing separate files per genus and species: 3,126,169 genomes on 25 May, 3,131,699 on 2 June.

## 2026-05-09 and 2026-05-05
- `2026.05-genus-v1.1` and `2026.05-genus-v1`. See `docs/releases/`.
