# Labels compared with BacDive

BacDive (https://bacdive.dsmz.de, DSMZ, CC BY 4.0; Schober et al. 2025, doi:10.1093/nar/gkae959) holds the origin of strains as its curators and the culture collections wrote it.
Its strains were matched to FetchM genomes by assembly accession and by strain number, and the two sets of labels were compared (25 December 2026).

What it is good for: finding words that a rule read in the wrong sense. When BacDive and NCBI use the same words and the categories differ, one of the two readings is wrong.
What it is not: a measure of accuracy. Many differences are choices (is a mussel food or an animal? is tap water natural?), and about 85% of the genomes have no strain in a collection.

The groups found this way are corrected in `everyday_words.py` (tests: `tests/test_words_in_context.py`). Each group was searched for in all 73,000 different submitted sources, not only in BacDive's.
