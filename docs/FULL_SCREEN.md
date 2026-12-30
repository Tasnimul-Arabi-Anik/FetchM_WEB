# AI screen of every sample description (from 29 December 2026)

3.68 million genomes (96%) carry some sample text: 119,836 different descriptions. 155,792 genomes (4%) carry none.

| Part | Descriptions | Read by |
|---|---|---|
| used by 6 genomes or more | 21,660 | GPT-6.3 Astra (Codex), blind to FetchM's labels; every difference is then judged |
| used by 1-5 genomes | 98,176 | Qwen 4 35B, blind; Claude, with FetchM's labels in view |

State on 29 December, 14:15 Dhaka:

- Astra: the 5,875 most used descriptions compared (3,282,617 genomes); the rest is running.
- Claude: 53,914 of the rare descriptions stood in the lists that were read; the others were only matched to their labels by a program.
- Corrections: `screen_corrections.py` (frequent descriptions) and `rare_wordings.py` (rare wordings). A private trial over all genomes changed 57,583 records; a second trial follows when all answers are in.

Differences of definition are not corrected: respiratory samples of people count as clinical, digester sludge as wastewater, soda lakes as inland water, rumen as gut, a duck without a species as *Anas platyrhynchos*.

The germ named in an illness names the illness, as was agreed for salmonellosis: *Shigella* gastroenteritis is shigellosis, *Campylobacter* gastroenteritis campylobacteriosis, "STEC diarrhoeal disease" STEC infection.

## Second part (30 December 2026)

All 174 batches of frequent descriptions are answered (21,660 descriptions). The differences of the last 127 batches were read by pattern. `screen_gaps.py` fills labels that were empty although the record names the thing (host, specimen, illness, setting, body site) and replaces a few wrong ones. The first list of all changes was checked against the blind answers: where the two readers differed, a rule stayed only if the words themselves support it. Trial on all 3,832,506 genomes: 82,473 records differ from 7.5 in any column, none changes again on a second run.
Not changed, because they are definitions: skin-fold swabs stay skin, "meningococcal meningitis" stays meningitis, surveillance swabs of patients stay non-clinical, host-only records keep an empty isolation source.

## Third part: the rare descriptions (30 December 2026)

Qwen has gone through all 98,176 rare descriptions (used by 1-5 genomes, 150,454 genomes). It gave no usable answer for 231; Claude read those with FetchM's labels in view. The disagreements were not judged one by one but by pattern, and one by one where the words of Qwen's label stand in the record. In an earlier test Qwen noticed 77% of known mistakes, so it is a coarse net.
Claude also read a random sample of about 150 of the 44,262 rare descriptions it had not read before, with the labels in view, and found 3 clear mistakes (about 2%; not a blind test). They are corrected.

## Fourth part: Claude's own reading and the countries (30 December 2026, evening)

Claude has now also read the 44,262 rare descriptions that only Qwen had read. They were read in short form, grouped under their labels, so that a wrong neighbour stands out; it is not a blind test. The labels that were filled in were right almost everywhere. What was missing were labels left empty because a word is misspelled ("boold"), foreign ("Mittelohr", "Abstrich"), abbreviated ("HVS", "ABD FLD") or stands in another field. `last_reading.py` fills them and repairs the few wrong ones: a turkey vulture as turkey meat, corned beef as maize, and "river mouth", "foot of the hill" or "table leg" as parts of a body. So every description of the screen has been read by GPT-6.3 Astra or Claude.

**Countries.** All 463 country names that submitters wrote were compared with their 238 labels, and the labels with the region, the text and the coordinates of each record. Spelling variants were all read rightly. `place_corrections.py` changes 15,448 genomes:

- A region with its own entry in the INSDC country list gets it, as NCBI does: Hong Kong, Macau, Puerto Rico, Virgin Islands, Guam, Svalbard, Greenland, Reunion, Martinique, Guadeloupe, French Polynesia, Taiwan, Palestine and others. Before, some of their genomes had this label and others that of a larger country.
- Samples of the open sea, more than 370 km from the country named, get the ocean.
- A country that stands only in the text fills an empty label. A name that is only part of a species or serovar ("Lactobacillus mali", serovar Uganda) names no country.

Not changed: about 11,000 genomes whose coordinates lie on land in another country. Where NCBI's and ENA's records were looked up, the country was right and the coordinates were wrong. About 940 genomes give only the country the food came from, not where it was sampled; they stay without a country.

## Result

Final trial on all 3,832,506 genomes (rule version `sha256:0bb49bd770fcf9b7`): 98,620 genomes get at least one different main label compared with 7.5; for 50,873 only empty labels are filled. None changes again on a second run. This replaces the trial numbers above.

## Limits

- One genome stands for each description. Titles can differ between genomes with the same description.
- 155,792 genomes have no sample text; only their country could be checked. The year of collection was not part of the screen.
- All readers are AI models, and may share blind spots. This screen measures no accuracy; the human review does.
