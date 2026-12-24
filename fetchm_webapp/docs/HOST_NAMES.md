# Host names

Code: `host_names.py`. Files: `standardization/host_names_from_taxonomy.csv`, `standardization/host_label_names.csv`. Tests: `tests/test_host_names.py`.

The host dictionary runs first. This step then repairs three things.

| Problem | Example before | Now |
|---|---|---|
| A name the dictionary did not know fell back to a broad group | Teratoscincus przewalskii: Reptilia | Teratoscincus przewalskii |
| One word of a name was read as another host | Black Tiger Shrimp: Panthera tigris; cattle tick: Bos taurus | Penaeus monodon; Rhipicephalus microplus |
| One host had two labels | Giant panda and Ailuropoda melanoleuca | Ailuropoda melanoleuca |

## Rules

- **A full name beats a guess.** Only labels that came from one word of the text can be replaced. A direct dictionary match is never replaced.
- **More exact, never less.** A broad label changes only to a name that belongs to that group in NCBI Taxonomy. A species label stays for its subspecies, so "Sus scrofa scrofa" is still counted as Sus scrofa.
- **Two hosts in one text are not decided.** The broad label stays.
- **Near a plant is not the plant.** "Rock nearby Barbacenia macrantha" gets no host. Rhizosphere, roots, nodules and leaves do.
- **Some words are not a host.** Sampling sponges, animal feed, treatment plants, mangrove mud, herbal tea and door seals no longer give a host.
- **Labels are current NCBI names.** Garden pea is therefore Lathyrus oleraceus (earlier Pisum sativum). Reptilia and Crustacea are kept, because the current names of those numbers mean larger groups.
- **A species that NCBI does not list gets its genus.** The submitted name stays in `Host`.
- **A label always has a taxonomy number.** Text that names no known organism ("Tool", "Hospital surface") gives no label; it stays in `Host`.
- **A cross is not one of its parents.** "Eucalyptus urophylla x E. maidenii" is labelled Eucalyptus.

The files hold the names that occur in the submitted text, with numbers from NCBI Taxonomy (April 2026). Common names were read one by one, and misleading ones were left out, for example "white oak" (a river) and "large white" (a butterfly in NCBI, a pig breed or fish elsewhere).
A new scientific name in a later NCBI refresh keeps the broad group until it is added to the file.

## Limits

The rules were written and checked by Claude (AI). No person has validated the labels.
