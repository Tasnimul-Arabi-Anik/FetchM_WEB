# Blind test with 10,000 random genomes (28 December 2026)

Labels tested: 7.3 (`sha256:65b0d9f4d3ed9b09`). 10,000 random genomes (seed 20261228), none from an earlier test.

1. An AI model (OpenAI `gpt-6.3-astra`, high effort) labelled every genome from the submitted NCBI text. It did not see FetchM's labels or the accession numbers.
2. 3,072 of 100,000 values differed. A second AI model (Google Gemini 4 Carbon) judged each one, with the two answers in random order and without their origin.
3. "Not right" means that Gemini found FetchM's label wrong, missing, or neither answer right.

| Field | Same label | Right | 95% interval |
|---|---:|---:|---|
| Year | 99.8% | 99.9% | 99.8-99.9 |
| Country | 98.5% | 99.2% | 99.0-99.4 |
| Host disease | 98.0% | 98.8% | 98.5-99.0 |
| Health state | 98.5% | 98.8% | 98.6-99.0 |
| Genome type | 98.4% | 98.4% | 98.1-98.6 |
| Host | 97.2% | 98.2% | 98.0-98.5 |
| Body site | 96.1% | 98.0% | 97.7-98.2 |
| Source group | 96.6% | 97.3% | 97.0-97.6 |
| Isolation source | 93.5% | 95.8% | 95.4-96.2 |
| Sample type | 92.7% | 95.2% | 94.8-95.6 |

Both readers are AI models, not people. A mistake made by FetchM and the first model alike is not seen. More than half of the 2,042 values that were not right were empty.
`stated_elsewhere.py` was written from these mistakes, so these 10,000 genomes are no longer an independent test of later versions.
