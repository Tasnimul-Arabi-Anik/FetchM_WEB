# Controlled-category lookup: read-only impact assessment

**Review only, 19 December 2026. Not approved for canonical application.**
Snapshot: `20261207T180035Z_genbank_bacteria_root`. Baseline: `3b13b900f9bf0a16fcfa7fc5193e7325440d4157`.
Candidate policy: `controlled-qualifiers-v1`; rule manifest: `sha256:679d3e940846e283`.
Candidate controlled_categories.csv SHA-256: `133c992668adf8e31811c6858f4c5e2b54ea1164f4c22bb9420b7414037874d1`.

## Reproduced cases

Exact submitted Isolation Source (trimmed, lowercased) and **stored** affected label, not every occurrence of the raw term.
The first three target Environment_Medium_SD; the fourth targets Isolation_Source_SD. These 31,874 records are disjoint.

| Raw | Stored | Rows | Candidate distribution | Example accession |
|---|---|---:|---|---|
| environmental | air | 12,825 | environmental sample 12,702; wastewater 113; soil 7; seawater 2; water 1 | GCA_000314025.1 |
| water | agricultural/food-production water | 11,382 | water 11,382 | GCA_000214825.1 |
| environment | wastewater | 7,010 | environmental sample 6,980; soil 20; environmental water 6; pond water 4 | GCA_000271885.2 |
| food products | seafood/aquatic food product | 657 | food/food product 657 | GCA_004526395.1 |

Independent evidence matters. Of 11,731 raw water rows, 348 keep their medium, including
122 freshwater (example GCA_000194605.1), 18 wastewater and 15 seawater. One additional wastewater label becomes water.
A generic environmental label denotes unspecified context, not evidence for any particular physical medium.

The four withdrawn air rules affect 73 additional exact source/air pairs. All project to blank medium:
Air Sac 41 (GCA_001021635.2), bovine air 22 (GCA_014889135.1), air sac franklin's gull 7
(GCA_018276025.1), air-dried beef 3 (GCA_051906055.1). The raw text is retained.
Three air-conditioner surface swabs were caught during replay; no new air assignments remain.

## Projected distributions

Same membership; no report caches or public pages were rebuilt. Counts are metadata labels, not estimates of biological prevalence.

| Scope | Assemblies | Air before | Air after |
|---|---:|---:|---:|
| All bacteria | 3,704,577 | 35,604 | 1,186 |
| Salmonella enterica | 636,322 | 4,879 | 5 |
| Vibrio cholerae | 16,345 | 429 | 0 |

Across all bacteria, agricultural/food-production water changes from 37,609 to 96 and wastewater
from 53,082 to 26,457. Blank medium changes from 2,925,500 to 2,925,770.
These counts include all eligible source attributes and context matches, not just exact Isolation Source values.

## Full replay and review boundary

126,488 distinct assemblies have 153,173 primary label differences across 574 transitions.
Another 10,486 have method-only differences, giving 136,974 assemblies with any compared difference.
The 347,014 companion-field differences include details, broad labels, methods and ontology IDs.
They are not independent semantic errors. Counts below overlap across columns.

| Primary field | Assignments changed |
|---|---:|
| Environment_Medium_SD | 114,354 |
| Isolation_Source_SD | 26,745 |
| Sample_Type_SD | 10,414 |
| Environment_Broad_Scale_SD | 853 |
| Sample_Material_SD | 375 |
| Host_Anatomical_Material_SD | 361 |
| Environment_Local_Scale_SD | 70 |
| Host_Disease_SD | 1 |

**Do not apply the full replay as a migration.** Review these groups separately:

- 23,946 environmental material to clinical/host-associated material transitions (GCA_045597305.1).
  23,667 contain fec, faec or stool in the raw source. This is a text screen, not confirmation of a clinical subject.
- 37,486 agricultural/food-production water to water transitions include 10,674 raw lake water records.
  Check specificity where a generic submitted medium coexists with a specific source.
- Of 4,787 primary assignments becoming blank, 3,549 are gut content in Sample_Type_SD (GCA_003735845.1).
  Removing an unsupported qualifier does not establish the correct replacement.
- 721 changed nonblank Isolation_Source_SD values exactly echo the submitted source. Review for free-text leakage.
- 1,588 sediment to marine sediment transitions (GCA_058270255.1) and the remaining air/device labels warrant separate review.
  The conflicting marine sediment aliases now agree. Existing generic water ontology IDs for freshwater,
  seawater and groundwater are held unchanged; their alias annotations need separate review.

## Method and validation

- Streamed the snapshot using a PostgreSQL read-only repeatable-read cursor on 18 December.
  Joined membership to standardized payloads by accession, and taxonomy by snapshot and accession.
  Membership and standardized count both reconfirmed on 19 December.
- Grouped nonempty inputs to secondary standardization, host and completion context, stored primary values,
  ontology IDs and comparison species into 140,579 weighted groups. Replayed the baseline and candidate
  `standardize_secondary_metadata` then `apply_managed_semantic_completion` on copies with existing host fields.
  Counted only differences between engines, weighted by group size. Stored primary values agreed with the baseline
  for every changed assignment. Method-only counts compare engines, not full persisted JSON.
  No lineage, date or geography recomputation; protected and raw evidence checks passed. All 6,550
  non-host exclusion keys matched the baseline. This is not a full refresh, provenance rewrite or independent accuracy study.
- Canonical replay used file rules as in the canonical worker. Separately checked the web admin override
  layer read-only: 137 non-host approvals, 115 effective keys, 15 distinct overrides of CSV targets.
  No within-layer conflicts. The four reported generic cases still resolve correctly with these overrides.
- The old CSV loader produced 26 category overwrites in 17 groups. The three updated rule checks agree:
  7,417 eligible entries, 7,207 effective keys, 191 groups with equivalent aliases, zero duplicate rules
  and zero conflicting category keys. The standalone audit still flags 20 heuristic review rows.
- Nine focused tests passed. Full discovery passed 193/193 in 78.802 s on the candidate code with isolated
  PostgreSQL 16 and read-only taxonomy fixtures. Python compilation and Git whitespace checks passed.
- No canonical write, cache invalidation, Global Insights regeneration, deployment or schedule change.
  A later release must deliberately refresh affected payloads and reports; a new fingerprint alone does
  not rewrite already cached accession records.
