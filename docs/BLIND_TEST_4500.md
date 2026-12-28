# Blind test with 4,500 new genomes (28 December 2026)

Labels tested: the first private version of 7.4 (`sha256:768df14aab795889`), corrected after the test with 10,000 genomes. None of the 4,500 genomes (seed 20261229) was in an earlier test:
3,000 random genomes, 1,000 with rare wording, 500 with a submitted disease.

1. Two AI models (OpenAI `gpt-6.3-astra`, high effort, and Google Gemini 4 Carbon) labelled every genome from the submitted NCBI text, each on its own. They saw no FetchM label, no accession number and not each other's answers. They were told FetchM's conventions (for example: Hong Kong keeps its name, rhizosphere of a named plant counts as plant).
2. Gemini gave no usable answer for 35 genomes. In the other 4,465, FetchM differed from both models in 1,314 of 44,650 values; the two models gave the same answer in 1,108 of these.
3. A third AI model (Claude, which also writes FetchM's rules, so not a neutral judge) read all 1,108 against the submitted text: 459 not right (375 empty, 84 wrong), 260 true but less exact, 389 right or a matter of definition.
4. It also read a random part of the values where only one model differed. Few of FetchM's labels were wrong there; the last column adds an estimate for them.

3,000 random genomes (2,972 with both answers), before the corrections below:

| Field | Same label as gpt-6.3-astra | Not contradicted by both models | Right after reading | 95% interval | Estimate with single differences |
|---|---:|---:|---:|---|---:|
| Year | 99.9% | 99.97% | 100% | 99.9-100 | 99.9% |
| Country | 97.8% | 99.3% | 100% | 99.9-100 | 99.9% |
| Genome type | 99.5% | 99.6% | 99.9% | 99.7-100 | 99.9% |
| Source group | 97.6% | 98.5% | 99.6% | 99.3-99.8 | 99.3% |
| Body site | 98.0% | 98.5% | 99.5% | 99.2-99.7 | 99.3% |
| Host disease | 99.0% | 99.3% | 99.5% | 99.2-99.7 | 99.4% |
| Health state | 99.2% | 99.4% | 99.4% | 99.1-99.6 | 99.3% |
| Host | 97.5% | 98.4% | 99.2% | 98.8-99.4 | 98.9% |
| Isolation source | 94.5% | 95.9% | 98.8% | 98.4-99.2 | 98.4% |
| Sample type | 92.6% | 96.2% | 98.8% | 98.3-99.1 | 97.9% |

Rare wording (997 genomes), right after reading: sample type 93.1%, host 95.5%, host disease 95.8%, health state 96.4%, isolation source 96.7%, body site 97.0%, the others 99% or more.
Submitted disease (496 genomes): host disease 98.2%, health state 98.0%, all others 98.8% or more.

These figures cannot be set beside those of the 10,000 test: there one model judged every difference, here a difference needed both models and a reading. The one measure that is the same, agreement with gpt-6.3-astra on these 3,000 random genomes, rose from 7.3 to 7.4 for body site (95.6 to 98.0%), genome type (98.2 to 99.5%), sample type (92.1 to 92.6%) and isolation source (94.0 to 94.5%), and a little for the rest.

What was corrected afterwards (`second_test_corrections.py`): the species behind a food ("raw almond"), some 35 illnesses without a label, "non healthy" read as healthy, "non-cystic fibrosis" read as ill, and words taken for something else. These 4,500 genomes are therefore no longer an independent test of later versions.

All readers are AI models. A mistake that FetchM and both models share is not seen. A microbiologist has not checked these labels.
