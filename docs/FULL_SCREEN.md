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
