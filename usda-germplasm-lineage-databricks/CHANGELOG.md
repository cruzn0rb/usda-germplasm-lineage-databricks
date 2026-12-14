# Version history

How this project evolved from a first-draft deck into a tested, documented Databricks pipeline and portfolio repository.
Dates are December 2026. Deck = presentation; Code = Databricks notebooks, shared module and tests.

## Summary

| Version | Date | Area | Headline change |
|:---:|:---:|---|---|
| **0.1** | Dec 10 | Deck | Starting point: 21-slide outline drafted with ChatGPT |
| **1.0** | Dec 11 | Code | First end-to-end pipeline: edge streaming, lineage, Task 2 verdict, three-wave local tests |
| **1.1** | Dec 11 | Deck | 25 slides: four slides added (KPIs, edge streaming, batch vs streaming, decision defense); slides aligned with the code |
| 1.2 | Dec 11 | Deck | *Experimental 14-slide redesign: rejected and removed* |
| **2.0** | Dec 11 | Deck | Restructured to 15 main slides + appendix; new title slide with original field illustration |
| **2.1** | Dec 11 | Deck | Client story rebuilt: client context, current-state gaps, process reengineering, requirements chain, flexible data model, Jira/CI-CD traceability |
| **2.2** | Dec 11 | Code + Deck | Code extended to the new data model: rules as data, SCD Type 2, VARIANT traits, quarantine and replay, schema evolution, 7-task job with quality gate, five demo stages |
| **2.3** | Dec 11 | Code | Every notebook annotated step by step; `00_START_HERE` landing notebook added |
| **3.0** | Dec 14 | Repository | Portfolio repository: landing page, banner, diagrams, slide gallery, PDF export, this version history |

---

## Details

### 0.1 · Starting outline (Deck)
- 21-slide, Databricks-inspired deck drafted with ChatGPT for a hypothetical USDA engagement: client introduction, current and future
  business process, requirements, data model, medallion architecture, Lakeflow Jobs, delivery plan, roadmap.
- Notebook results on the slides were expected values, not verified.

### 1.0 · First working pipeline (Code)
- `seed_core.py`: shared business rules used by every notebook and the tests.
- Synthetic registry with acceptance scenarios (V01 to V06): depth beats harvest date, the exact 15.0 boundary, a late test,
  two donated roots, a correction that clears a flag, a variety with no descendants, plus orphan, loop and cross-variety defects.
- Edge-device simulator writing JSON files per germination chamber in three waves (originals, corrections with duplicates, a late event).
- Auto Loader into Bronze, `foreachBatch` MERGE into Silver keeping the highest revision, recursive-CTE lineage, Task 2 verdict in Gold.
- Exact integer threshold test, seed-weighted rates, explicit "insufficient data" statuses, `rule_version` and `run_id` on every row.
- Lakeflow Spark Declarative Pipeline version (expectations, AUTO CDC) and an Asset Bundle job definition.
- Local acceptance tests passing for all three waves.

### 1.1 · Deck aligned with the code
- Added: 02A Ambiguity to KPIs · 10A Edge-to-lakehouse streaming · 10B Batch vs streaming · 11A Decision defense.
- Replaced "Python BFS" wording with the recursive CTE actually used.
- Current Databricks names adopted: Lakeflow Jobs, Spark Declarative Pipelines, AUTO CDC, Zerobus Ingest, Declarative Automation Bundles.

### 1.2 · Rejected redesign
- A 14-slide rebuild from scratch was judged a step backwards in fidelity and removed; work resumed from 1.1.

### 2.0 · Restructure and new title slide (Deck)
- 25 slides consolidated to **15 main slides + appendix A1 to A5** (about 30 minutes of presenting, leaving time for questions).
- Title slide: original rendered illustration of field technicians at dusk with data streaming along the crop rows; all-caps title,
  shortened subtitle, name block at the bottom, Databricks features line.

### 2.1 · Client story rebuilt (Deck)
- **01 Client context:** plain-language title and subtitle; the client introduced (NPGS: who, purpose, ~200,000 samples a year, upkeep);
  operational challenge ending in its consequence; stakeholders re-grounded in real NPGS roles (regeneration partner, NLGRP seed lab,
  genebank curator, Crop Germplasm Committee) with process stage, operational success and technology success. Full spoken narrative in the notes.
- **02 Current state and gaps:** today's five-step process, then six gaps with why each blocks the process, the decision needed
  (with a recommendation) and a plain-language measure.
- **03 Business process reengineering:** each step shows today's pain, the Databricks fix, and the data-model table it feeds.
- **04 Requirements:** each business need linked to its technical build and its acceptance test; quality standards as guardrails.
- **05 Data model (Task 1):** core vs derived tables, requirement tags, "built to evolve" panel (new varieties and sites as rows,
  schema evolution, VARIANT traits, SCD Type 2, rules as data).
- **06 Analytical rules:** family-tree example proving depth beats date; corrections table; the four core rules.
- **A1 Full requirements traceability:** mock Jira board (stories per persona), Confluence-to-release flow, team allocation and CI/CD gates.
- Later slides updated for consistent roles, story keys and names.

### 2.2 · Code extended to the new data model (Code + Deck)
- Tables: `variety` and `branch` with **SCD Type 2** history; `variety.attributes` as **VARIANT**; `test_revision` (all revisions) and
  `germination_test` (effective revision); `rule_config` (threshold as data); `quarantine_unknown_batch`.
- New notebooks: `01_registry_sync` (SCD Type 2 merge), `04_replay_quarantine`, `06_validate_results` (quality gate that fails the job),
  `99_run_end_to_end` (creates the 7-task Lakeflow Job with the SDK and runs five stages).
- Two new stages: a new variety arriving before it is registered, carrying a new field (`substrate`, kept in `_rescued_data`), then a
  registry sync that adds the variety and a new site and renames another; held tests replay and are scored.
- What-if parameter `threshold_pp` (for example 10) without changing code.
- Local tests extended to all five stages, the schema-evolution check and the what-if rule.
- Deck: demo slide shows four syncs; code map lists the new notebooks.

### 2.3 · Annotated notebooks (Code)
- Each notebook opens with a card: purpose, value, inputs, outputs, requirements served, position in the job.
- Each step is a markdown cell (what it does, why, the value) followed by commented code, and ends with "what you should see".
- `00_START_HERE`: original instructions mapped to implementation and verification, architecture, design rationale,
  data model, worked Task 2 example, MVP traceability, demo stages, assumptions, AI disclosure, results cell.
- `seed_core.py` reading guide and numbered steps in the Task 2 function.

### 3.0 · Portfolio repository
- Landing page with banner, badges, architecture and data-model diagrams (Mermaid), demo results, slide gallery, run instructions,
  repository map and author profile.
- Deck exported to PDF so it can be read in the browser; slide images in `assets/slides`.
- This version history.

---

## Planned next

See the roadmap slide (13) and [Suggested improvements](#suggested-improvements) below.

### Suggested improvements
| Priority | Improvement | Why it helps |
|:---:|---|---|
| 1 | Run the job in a Databricks workspace and add screenshots of the job graph and results | Proves the code runs where it claims to |
| 2 | GitHub Actions workflow running `tests/test_seed_core.py` on every push, with a status badge | Visible, automatic quality gate |
| 3 | Export notebooks as `.ipynb` with outputs (or HTML) so results show on GitHub without Databricks | Reviewers can see results in one click |
| 4 | Add a `regeneration_partner` table with row filters and column masks for personal data | Completes the model; shows governance in practice |
| 5 | AI/BI dashboard and Genie space definitions checked into the repo | Closes the loop to the curator |
| 6 | Short recorded walkthrough (3 to 5 minutes) linked from the landing page | Easiest way to digest the project |
