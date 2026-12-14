# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Structured Streaming: Auto Loader → Bronze → Silver
# MAGIC **Purpose.** Pick up only the new device files, keep them exactly as received (Bronze), then validate and merge them into the
# MAGIC trusted test tables (Silver).
# MAGIC
# MAGIC **Value.** Each file is processed exactly once even if the job retries; bad or early records are held aside instead of being
# MAGIC dropped or scored; and a correction or duplicate can never inflate the results.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Inputs | files in the landing Volume; `seed_batch` (to recognize known lots) |
# MAGIC | Outputs | `bronze_edge_events`, `test_revision`, `germination_test`, `quarantine_dq`, `quarantine_unknown_batch` |
# MAGIC | Requirements | BR-02 · TR-01 · TR-03 · NFR integrity, freshness, reliability · flexibility (schema evolution) |
# MAGIC | Job task | 4 of 7: `stream_bronze_silver` (2 automatic retries; checkpoints make them safe) |
# MAGIC
# MAGIC **Why `Trigger.AvailableNow`:** it processes everything that has arrived since the last checkpoint, then stops. On serverless
# MAGIC compute you pay only for that run, and it is the trigger serverless notebooks and jobs support. For an always-on stream the
# MAGIC production answer is a Lakeflow pipeline in continuous mode.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Parameters

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

VOL = f"/Volumes/{CAT}/{SCH}/raw"        # landing files and checkpoints live in the governed Volume

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc

from pyspark.sql import functions as F
dbutils.fs.mkdirs(f"{VOL}/edge_landing")  # make sure the folder exists even before the first wave

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Bronze: land new files exactly once with Auto Loader
# MAGIC **What:** Auto Loader (`cloudFiles`) discovers only files it has not processed before, reads them against the agreed event
# MAGIC contract, and appends them to `bronze_edge_events` with the source file and load time.
# MAGIC **Why each option matters:**
# MAGIC * `.schema(EDGE_EVENT_SCHEMA)` enforces the agreed contract (types, names).
# MAGIC * `rescuedDataColumn` keeps any **unexpected field** (for example wave 4's `substrate`) in `_rescued_data` instead of failing the load or dropping it: schema evolution without an outage.
# MAGIC * `checkpointLocation` remembers what was processed, so a retry never loads a file twice.
# MAGIC * `_metadata.file_path` records which file each row came from, for audit and replay.

# COMMAND ----------

bronze_q = (spark.readStream.format("cloudFiles")                 # Auto Loader: incremental file discovery
    .option("cloudFiles.format", "json")
    .option("rescuedDataColumn", "_rescued_data")                 # unknown fields are kept, not lost
    .option("cloudFiles.maxFilesPerTrigger", 100)                 # bounded micro-batches, predictable memory
    .schema(sc.EDGE_EVENT_SCHEMA)                                 # the agreed device contract
    .load(f"{VOL}/edge_landing")
    .withColumn("_source_file", F.col("_metadata.file_path"))     # provenance for audit
    .withColumn("_ingested_at", F.current_timestamp())
    .writeStream.trigger(availableNow=True)                       # catch up, then stop (serverless-friendly)
    .option("checkpointLocation", f"{VOL}/_checkpoints/bronze_edge_events")   # exactly-once bookkeeping
    .toTable(f"{FQ}.bronze_edge_events"))
bronze_q.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Silver: validate, hold aside, merge
# MAGIC For each micro-batch of new Bronze rows, `upsert_silver` does four things in order:
# MAGIC 1. **Data-quality rules** (`seed_core.DQ_RULES`): keys present, revision ≥ 1, seeds sown > 0, sprouted between 0 and sown.
# MAGIC    Failing rows go to `quarantine_dq` with the names of the rules they broke.
# MAGIC 2. **Unknown seed lots:** a test for a lot the registry does not know yet goes to `quarantine_unknown_batch`. It is not scored
# MAGIC    (that would be wrong) and not dropped (that would lose it); `04` replays it once the lot is registered.
# MAGIC 3. **History:** every valid revision is merged into `test_revision` on `event_id`; a duplicate replay matches and is ignored.
# MAGIC 4. **Effective result:** the highest revision per test is merged into `germination_test`. Ordering is by revision, then device
# MAGIC    time, never by arrival time, so late or replayed events cannot overwrite a newer correction.
# MAGIC
# MAGIC **Why `foreachBatch`:** it lets a stream run normal batch operations (MERGE, multiple writes) on each micro-batch, while the
# MAGIC checkpoint still guarantees each Bronze row is processed once.

# COMMAND ----------

def upsert_silver(batch_df, batch_id):
    s = batch_df.sparkSession

    # 1) Data-quality rules: bad readings are quarantined with the reasons, never scored.
    valid, invalid = sc.split_valid_invalid(batch_df)
    if not invalid.isEmpty():
        (invalid.withColumn("_microbatch_id", F.lit(batch_id)).write.mode("append")
         .option("mergeSchema", "true").saveAsTable(f"{FQ}.quarantine_dq"))

    # 2) Unknown seed lots: hold until the registry knows them (04 replays them).
    known, unknown = sc.split_known_unknown(valid, s.table(f"{FQ}.seed_batch"))
    if not unknown.isEmpty():
        (sc.to_silver_columns(unknown)
         .withColumn("quarantine_reason", F.lit("UNKNOWN_BATCH"))
         .withColumn("quarantined_at", F.current_timestamp())
         .withColumn("replayed", F.lit(False))
         .withColumn("replayed_at", F.lit(None).cast("timestamp"))
         .write.mode("append").saveAsTable(f"{FQ}.quarantine_unknown_batch"))

    # 3) + 4) History into test_revision, effective revision into germination_test (both idempotent MERGEs).
    sc.apply_events_to_silver(s, known, FQ)

silver_q = (spark.readStream.table(f"{FQ}.bronze_edge_events")   # only Bronze rows not yet processed
    .writeStream.foreachBatch(upsert_silver).trigger(availableNow=True)
    .option("checkpointLocation", f"{VOL}/_checkpoints/silver_tests")
    .start())
silver_q.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should see
# MAGIC Bronze keeps every event received (including duplicates), `test_revision` keeps each distinct revision once, `germination_test`
# MAGIC has one row per test, and `waiting_for_registry` counts tests held for unknown lots (3 after wave 4, 0 after the replay).

# COMMAND ----------

display(spark.sql(f"""SELECT
  (SELECT count(*) FROM {FQ}.bronze_edge_events)                               AS bronze_events,
  (SELECT count(*) FROM {FQ}.test_revision)                                    AS revisions,
  (SELECT count(*) FROM {FQ}.germination_test)                                 AS effective_tests,
  (SELECT count(*) FROM {FQ}.quarantine_unknown_batch WHERE NOT replayed)      AS waiting_for_registry"""))
