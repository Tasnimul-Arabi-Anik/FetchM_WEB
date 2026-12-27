# Reading the rare descriptions (labels 7.2)

The 3,832,506 genomes use 124,336 different descriptions (all submitted fields together, digits ignored). 429 of them are used by
more than 1,000 genomes; the other 123,907 were read against their labels on 26-27 December 2026.

| Reader | Descriptions |
| --- | --- |
| Claude, line by line; repeats of the same words and plain ones ("blood" labelled blood) checked by a program | 115,407 |
| Codex (GPT-6.3), answers then judged by Claude | 8,500 |

Both readers are AI models. No microbiologist has checked the result.

## What became of the findings

- **Rules** in `reviewed_labels.py` for mistakes that follow a pattern: discharges, abscess swabs, misspelled and foreign names of specimens,
  farms and slaughterhouses, pet food, the source type a submitter chose, illness and health, body site.
- **`standardization/reviewed_descriptions.csv`** for single phrases that fit no rule. Columns: the submitted words with digits as `#`, the reviewed
  isolation source, sample type and host (`none` = the word is no host), and who read it. It holds no accession numbers.
- Suggestions that were a matter of taste (for example "raw milk" as dairy food or as animal material) were left as they were.

`Isolation_Source_SD_Method` and `Sample_Type_SD_Method` are `reviewed_description` where the file gave the label.

## Second pass (labels 7.3)

The 429 descriptions used by more than 1,000 genomes were read on 27 December 2026. On 28 December a local model (Gemma 4) named the source group of the other
123,907 without seeing the label. It agreed for 102,840 and clearly disagreed for 14,770; the rest were near-synonyms. Claude read the disagreements used by three or
more genomes, except classes where the text plainly supports the label, and then also the 9,569 rarer ones: a program first took out those whose words plainly support the label, and Claude read the other 3,550.

A program then looked for the words of each host, sample type, body site, disease and health state in the submitted text. Those without such words were read by Claude:
4,683 host pairs, about 4,700 sample descriptions, 1,500 body sites, 2,109 disease pairs, 3,976 disease texts without a label and the unusual health states. For long lists the least used
entries were seen in shortened form. 1,944 descriptions (7,601 genomes) were corrected.

In 200 random descriptions read afterwards, about 8 still had a wrong or too general label in one field; the patterns behind most of them were then corrected as well.
A label whose words do appear in the text but mean something else, and a label that both models get wrong, can stay undetected.
