# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Replay held tests once their seed lot is registered
# MAGIC **Purpose.** Re-admit tests that arrived before the registry knew their seed lot.
# MAGIC
# MAGIC **Value.** Field data often arrives before paperwork. Instead of losing those tests or scoring them against nothing, they wait,
# MAGIC and are processed automatically through the same idempotent merge once the lot appears. No manual fix, no code change.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Inputs | `quarantine_unknown_batch`, `seed_batch` |
# MAGIC | Outputs | `test_revision`, `germination_test` (merged); `quarantine_unknown_batch.replayed = true` |
# MAGIC | Requirements | NFR integrity · flexibility (new varieties and sites) |
# MAGIC | Job task | 5 of 7: `replay_quarantine` |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Find held tests whose lot now exists, and merge them
# MAGIC **What:** a semi-join keeps only quarantined tests whose `batch_id` is now in `seed_batch`; they go through the same MERGE as
# MAGIC live data. **Why:** reusing `apply_events_to_silver` guarantees replayed data obeys exactly the same rules (revision ordering,
# MAGIC no duplicates).

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc

waiting = spark.table(f"{FQ}.quarantine_unknown_batch").filter("NOT replayed")
ready = waiting.join(spark.table(f"{FQ}.seed_batch").select("batch_id"), "batch_id", "left_semi")
ids = [r.event_id for r in ready.select("event_id").collect()]   # small list: collected before we update the table

if ids:
    sc.apply_events_to_silver(spark, ready.select(*sc.SILVER_COLS), FQ)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Mark them as replayed
# MAGIC **What:** flags each replayed test with `replayed = true` and a timestamp. **Why:** the quarantine table becomes an audit log of
# MAGIC what was held, why, and when it was released, and the same test is never replayed twice.

# COMMAND ----------

if ids:
    spark.createDataFrame([(i,) for i in ids], "event_id string").createOrReplaceTempView("_replayed_ids")
    spark.sql(f"""MERGE INTO {FQ}.quarantine_unknown_batch t USING _replayed_ids s ON t.event_id = s.event_id
                  WHEN MATCHED THEN UPDATE SET replayed = true, replayed_at = current_timestamp()""")
print(f"replayed {len(ids)} quarantined test events")
display(spark.sql(f"""SELECT batch_id, test_id, quarantine_reason, quarantined_at, replayed, replayed_at
                      FROM {FQ}.quarantine_unknown_batch ORDER BY quarantined_at"""))
