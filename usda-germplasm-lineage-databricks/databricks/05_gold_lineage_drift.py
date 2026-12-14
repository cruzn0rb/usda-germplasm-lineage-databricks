# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Task 2: family tree and germination drift verdict (Gold)
# MAGIC **Purpose.** For every variety, compare the germination rate of its donated original with its **latest generation** (the batches
# MAGIC furthest down the family line), and flag it if the rate dropped by **more than 15 percentage points**. Save the result as a table.
# MAGIC
# MAGIC **Value.** Curators get one trusted, explainable answer per variety, with the evidence (rates, batches, generations), the rule
# MAGIC version and the run that produced it. History is kept, so trends and audits are possible.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Inputs | `seed_batch`, `variety` (current), `germination_test`, `rule_config` |
# MAGIC | Outputs | `batch_lineage`, `dq_lineage_issues`, **`variety_drift`** (Task 2 result), `variety_drift_history` |
# MAGIC | Requirements | **Task 2** · BR-01 · BR-03 · BR-04 · BR-05 · TR-02 · TR-04 |
# MAGIC | Job task | 6 of 7: `gold_lineage_drift` |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Load the active rule
# MAGIC **What:** reads the threshold and rule version from `rule_config`. The optional `threshold_pp` widget overrides it for a live
# MAGIC what-if (for example 10), and the override is stamped into `rule_version`.
# MAGIC **Why:** the rule is a business decision owned by the client, so it lives in data, and every verdict says which rule produced it.

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

dbutils.widgets.text("threshold_pp", "0")     # 0 = use rule_config; e.g. 10 for a what-if run

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc

run_id = spark.sql("SELECT uuid()").first()[0]          # stamps every output row of this run

rule = spark.sql(f"SELECT * FROM {FQ}.rule_config WHERE is_active ORDER BY effective_from DESC LIMIT 1").first()
threshold, version = rule.threshold_pp, rule.rule_version
override = int(dbutils.widgets.get("threshold_pp").strip() or 0)
if override > 0:
    threshold, version = override, f"{version}+whatif{override}"
print(f"rule {version}: flag when drop > {threshold} pp")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Build the family tree (generation depth)
# MAGIC **What:** starting from every donated batch (no parent, depth 0), repeatedly attach children (depth + 1), carrying the root and the
# MAGIC path. It uses a recursive SQL query (`WITH RECURSIVE`, Databricks Runtime 17+) and falls back to an equivalent level-by-level
# MAGIC PySpark loop if recursion is unavailable.
# MAGIC **Why:** the brief defines "latest" by family line, not by date. A child must be the same variety as its parent, and the path
# MAGIC check stops loops. Lots that cannot reach a root (missing parent, loop, cross-variety parent) are written to `dq_lineage_issues`:
# MAGIC surfaced for a steward, never scored.

# COMMAND ----------

current_varieties = spark.table(f"{FQ}.variety").filter("is_current")
# Only lots of registered varieties take part (a lot of an unregistered variety cannot be judged yet).
batches = spark.table(f"{FQ}.seed_batch").join(current_varieties.select("variety_id"), "variety_id", "left_semi")

lineage, issues = sc.compute_lineage(spark, batches)     # (batch_id, variety_id, root_batch_id, depth, path)
lineage.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.batch_lineage")
issues.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.dq_lineage_issues")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Compute the Task 2 verdict and save it as a table
# MAGIC **What `seed_core.variety_germination_drift` does, per variety:**
# MAGIC 1. Per batch, add up seeds sown and sprouted over its **effective** tests (corrections already applied).
# MAGIC 2. **Original** = all depth-0 batches, pooled. **Latest** = all batches at the variety's maximum depth, pooled.
# MAGIC 3. Rate = Σ sprouted ÷ Σ sown (seed-weighted). `drop_pp` = original − latest.
# MAGIC 4. `FLAGGED` only if the drop is strictly greater than the threshold, tested with integer arithmetic so 15.0 is never flagged by rounding.
# MAGIC 5. Otherwise a clear status: `OK`, `NO_DESCENDANTS`, `INSUFFICIENT_DATA_LATEST_UNTESTED`, `INSUFFICIENT_DATA_ORIGINAL_UNTESTED`, or `NO_VALID_LINEAGE`.
# MAGIC 6. Every row carries the evidence (batch IDs, seeds), `evidence_quality` (small samples), `rule_version`, `run_id`, `computed_at`.
# MAGIC
# MAGIC **Why two tables:** `variety_drift` is the current answer (overwritten each run); `variety_drift_history` appends every run for trend
# MAGIC and audit, for example to show when a variety first crossed the threshold.

# COMMAND ----------

gold = sc.variety_germination_drift(
    spark.table(f"{FQ}.batch_lineage"),          # who descends from whom, and how deep
    spark.table(f"{FQ}.germination_test"),       # effective test result per test
    current_varieties,                           # names for the report
    run_id=run_id, threshold_pp=threshold, rule_version=version,
    min_sown=rule.min_sown_for_confidence)

gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQ}.variety_drift")      # Task 2 result table
gold.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{FQ}.variety_drift_history")     # audit trail

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should see
# MAGIC The verdict, flagged varieties first, then the lineage issues held aside (expected: one orphan, two lots in a loop, one
# MAGIC cross-variety parent).

# COMMAND ----------

display(spark.sql(f"""
  SELECT variety_id, variety_name, status, flagged, orig_rate_pct, latest_rate_pct, drop_pp,
         max_depth AS generations_deep, latest_batch_ids, evidence_quality, rule_version
  FROM {FQ}.variety_drift ORDER BY flagged DESC, drop_pp DESC"""))
display(spark.table(f"{FQ}.dq_lineage_issues"))
