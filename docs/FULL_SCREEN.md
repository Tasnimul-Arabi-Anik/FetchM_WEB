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

## Result

Final trial on all 3,832,506 genomes (rule version `sha256:0458b9ee93e23a1e`): 80,987 genomes get at least one different main label compared with 7.5; for 48,067 only empty labels are filled. None changes again on a second run. This replaces the trial numbers above.

## Limits

- One genome stands for each description. Titles can differ between genomes with the same description.
- 155,792 genomes have no sample text; there is nothing to check. Country and year were not part of the screen.
- All readers are AI models, and may share blind spots. This screen measures no accuracy; the human review does.
