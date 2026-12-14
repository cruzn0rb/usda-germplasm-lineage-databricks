# USDA germplasm lineage and viability: Databricks end-to-end

## Run it in Databricks (Free Edition works)
1. Workspace > your home folder > **Import** > upload `usda_germplasm_lineage.zip`.
2. Open **`00_START_HERE`** first: the project overview, architecture, design rationale and requirement traceability.
3. Open `99_run_end_to_end` and click **Run all** (serverless).
   It creates the Lakeflow Job "USDA germplasm lineage - edge to gold" (7 tasks) and runs five stages.
4. Watch Jobs & Pipelines > the job's runs; the last cells show the verdict table and its history.

Expected: stage 1 V01/V05 FLAGGED, V02 OK at exactly 15.0 pp; stage 2 V05 clears; stage 3 V03 FLAGGED;
stage 4 V30 tests quarantined (unregistered variety, new `substrate` field rescued); stage 5 V30 FLAGGED at -22 pp.

What-if: run the job once more with `threshold_pp=10` (V02 then flags).

## Files
| File | Purpose |
|---|---|
| 00_START_HERE | Landing notebook: problem, architecture, why it was chosen, where each instruction and requirement is implemented |
| 00_setup_data_model | Unity Catalog schema, Volume, Task 1 tables (SCD2, VARIANT, rule_config) |
| 01_registry_sync | SCD2 registry sync; registry_wave=1 adds variety V30 and site BR-PUL |
| 02_edge_device_simulator | Writes one gateway sync wave of chamber events to the Volume |
| 03_stream_bronze_silver | Auto Loader to Bronze; foreachBatch quarantine + MERGE to Silver |
| 04_replay_quarantine | Replays tests whose seed lot is now registered |
| 05_gold_lineage_drift | Recursive-CTE lineage, Task 2 verdict, history |
| 06_validate_results | Quality gate: fails the job if expectations are not met |
| 99_run_end_to_end | Creates the Lakeflow Job and runs the five stages |
| seed_core.py | Shared logic (imported by every notebook) |
| pipelines/seed_lineage_pipeline.py | Production path: Spark Declarative Pipeline |
| databricks.yml | Same job as a Declarative Automation Bundle |
| tests/test_seed_core.py | Local five-stage acceptance tests (pure PySpark) |

AI use: ChatGPT drafted the first deck; Claude scaffolded the code, tests and slides; logic reviewed and run by me.

Every notebook explains each step in a markdown cell (what it does, why, the value) followed by commented code.
