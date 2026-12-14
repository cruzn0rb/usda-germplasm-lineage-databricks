# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Registry sync: varieties, genebank sites and seed lots
# MAGIC **Purpose.** Load the reference data the verdict depends on: varieties, sites and every seed lot with its parent.
# MAGIC In production this comes from the genebank system through **Lakeflow Connect**; here a synthetic registry stands in for it.
# MAGIC
# MAGIC **Value.** New varieties and sites are just new rows, so the pipeline needs no code change when the collection grows.
# MAGIC Changes are kept as history (SCD Type 2), so a past verdict can always be explained.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Inputs | synthetic registry from `seed_core.build_reference_data`; widget `registry_wave` |
# MAGIC | Outputs | `variety`, `branch` (SCD Type 2), `seed_batch` (upsert) |
# MAGIC | Requirements | BR-01 · flexibility (new varieties and sites, history through renames) |
# MAGIC | Job task | 2 of 7: `registry_sync` |
# MAGIC
# MAGIC `registry_wave = 0` loads the initial registry. `registry_wave = 1` adds **variety V30** and **site BR-PUL** and renames site BR-DC.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Parameters and source data
# MAGIC **What:** reads the registry wave and builds the registry rows. **Why:** the same notebook serves the first load and every later sync.

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

dbutils.widgets.text("registry_wave", "0")
RW = int(dbutils.widgets.get("registry_wave"))

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc

from pyspark.sql import functions as F

varieties, branches, batches, _ = sc.build_reference_data(registry_wave=RW)

# If the attributes column was created as VARIANT (newer runtimes), parse the JSON text into it;
# otherwise store it as plain JSON text.
attr_is_variant = dict(spark.table(f"{FQ}.variety").dtypes)["attributes"] == "variant"
attr_expr = "parse_json(s.attributes_json)" if attr_is_variant else "s.attributes_json"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · SCD Type 2 merge for varieties and sites
# MAGIC **What:** for each incoming row, compute a hash of its business columns. If a current row exists with a different hash,
# MAGIC close it (`is_current = false`, `valid_to = now`); then insert a new current row for every new or changed key.
# MAGIC **Why:** this keeps a full, queryable history of renames and changes. In a Spark Declarative Pipeline the same result comes from
# MAGIC `AUTO CDC ... STORED AS SCD TYPE 2`.

# COMMAND ----------

def scd2(target, src_df, key, cols, value_exprs):
    """Generic SCD Type 2 upsert: close changed current rows, then insert new current versions."""
    # 1) Fingerprint the business columns so a change is detected with one comparison.
    hashed = src_df.withColumn("_row_hash", F.sha2(F.concat_ws("||", *[
        F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]), 256))
    hashed.createOrReplaceTempView("_scd_src")
    # 2) Close the current version of any key whose fingerprint changed.
    spark.sql(f"""MERGE INTO {target} t USING _scd_src s ON t.{key} = s.{key} AND t.is_current
                  WHEN MATCHED AND t._row_hash <> s._row_hash
                  THEN UPDATE SET is_current = false, valid_to = current_timestamp()""")
    # 3) Insert a new current version for keys that are new, or were just closed in step 2.
    spark.sql(f"""INSERT INTO {target}
                  SELECT {', '.join(value_exprs)}, s._row_hash, current_timestamp(), CAST(NULL AS TIMESTAMP), true
                  FROM _scd_src s
                  LEFT ANTI JOIN (SELECT {key} FROM {target} WHERE is_current) c ON s.{key} = c.{key}""")

scd2(f"{FQ}.variety", spark.createDataFrame(varieties, sc.VARIETY_SRC_SCHEMA), "variety_id",
     ["variety_name", "species", "crop_group", "attributes_json"],
     ["s.variety_id", "s.variety_name", "s.species", "s.crop_group", attr_expr])
scd2(f"{FQ}.branch", spark.createDataFrame(branches, sc.BRANCH_SRC_SCHEMA), "branch_id",
     ["branch_name", "region", "site_type", "is_active"],
     ["s.branch_id", "s.branch_name", "s.region", "s.site_type", "s.is_active"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Upsert seed lots
# MAGIC **What:** inserts new lots and updates a lot only if its parent or variety changed, recording when and from which sync it came.
# MAGIC **Why:** an idempotent upsert means re-running a sync never creates duplicates; the parent link is what Task 2 walks.

# COMMAND ----------

(spark.createDataFrame(batches, sc.BATCH_SCHEMA)
 .withColumn("_ingested_at", F.current_timestamp())              # when we loaded it
 .withColumn("_source", F.lit(f"registry_wave_{RW}"))           # which sync it came from (lineage of the data itself)
 .createOrReplaceTempView("_batch_src"))

spark.sql(f"""MERGE INTO {FQ}.seed_batch t USING _batch_src s ON t.batch_id = s.batch_id
              WHEN MATCHED AND ((t.parent_batch_id <=> s.parent_batch_id) = false OR t.variety_id <> s.variety_id)
                THEN UPDATE SET *
              WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should see
# MAGIC Current rows versus all versions per entity. After `registry_wave = 1`, `branch` shows two versions of **BR-DC** (the rename) and the
# MAGIC new site **BR-PUL**.

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'variety' AS entity, count_if(is_current) AS current_rows, count(*) AS all_versions FROM {FQ}.variety
  UNION ALL SELECT 'branch', count_if(is_current), count(*) FROM {FQ}.branch
  UNION ALL SELECT 'seed_batch', count(*), count(*) FROM {FQ}.seed_batch"""))
display(spark.sql(f"SELECT * FROM {FQ}.branch ORDER BY branch_id, valid_from"))
