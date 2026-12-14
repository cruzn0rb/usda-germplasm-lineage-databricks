# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup: schema, landing zone and the Task 1 data model
# MAGIC **Purpose.** Create everything the pipeline writes to, once, in Unity Catalog: the schema, a Volume for incoming device files,
# MAGIC and the core, quarantine and rule tables from the data model.
# MAGIC
# MAGIC **Value.** The data model is defined up front and documented in the catalog (table comments, informational keys), so analysts,
# MAGIC stewards and auditors can discover it. Every statement is idempotent, so re-running is always safe.
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Inputs | none (parameters only) |
# MAGIC | Outputs | `variety`, `branch`, `seed_batch`, `seed_loan`, `test_revision`, `germination_test`, `quarantine_unknown_batch`, `rule_config`, Volume `raw` |
# MAGIC | Requirements | Task 1 · TR-01 · TR-05 · flexibility (VARIANT, SCD Type 2) |
# MAGIC | Job task | 1 of 7: `setup` |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Parameters and optional reset
# MAGIC **What:** reads the catalog and schema names. If `reset = true`, drops the schema first (tables, Volume and stream checkpoints).
# MAGIC **Why:** the end-to-end demo starts stage 1 from a clean slate, so results are repeatable every time.

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

dbutils.widgets.dropdown("reset", "false", ["false", "true"])

if dbutils.widgets.get("reset") == "true":
    # CASCADE removes tables, the Volume and the streaming checkpoints stored in it -> clean, repeatable demo.
    spark.sql(f"DROP SCHEMA IF EXISTS {FQ} CASCADE")

# IF NOT EXISTS makes every statement safe to re-run (idempotent setup).
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {FQ}")
# A Unity Catalog Volume is governed file storage: the "landing zone" where edge gateways drop files,
# and where the streams keep their checkpoints.
spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.raw COMMENT 'Edge gateway landing zone and stream checkpoints'")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Registry tables: variety and genebank site (history kept)
# MAGIC **What:** creates `variety` and `branch` as **SCD Type 2** tables: each change adds a new row and closes the old one
# MAGIC (`valid_from`, `valid_to`, `is_current`). `variety.attributes` is a **VARIANT** column for crop-specific traits.
# MAGIC **Why:** new varieties and sites keep arriving, and names change. Keeping history means every past verdict can still be explained.
# MAGIC VARIANT lets a new trait (for example a drought score) arrive without a table migration.

# COMMAND ----------

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc


def create(sql_preferred, sql_fallback=None):
    """Try the preferred DDL; if this runtime lacks a feature (e.g. VARIANT), use the fallback."""
    try:
        spark.sql(sql_preferred)
    except Exception as e:
        if sql_fallback is None:
            raise
        print("VARIANT unavailable, using STRING:", str(e)[:120])
        spark.sql(sql_fallback)

variety_ddl = """CREATE TABLE IF NOT EXISTS {fq}.variety (
  variety_id STRING NOT NULL, variety_name STRING, species STRING, crop_group STRING,
  attributes {attr_type} COMMENT 'crop-specific traits; new keys need no migration',
  _row_hash STRING, valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP, is_current BOOLEAN)
  COMMENT 'SCD2 variety registry'"""
create(variety_ddl.format(fq=FQ, attr_type="VARIANT"), variety_ddl.format(fq=FQ, attr_type="STRING"))

spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.branch (
  branch_id STRING NOT NULL, branch_name STRING, region STRING, site_type STRING, is_active BOOLEAN,
  _row_hash STRING, valid_from TIMESTAMP NOT NULL, valid_to TIMESTAMP, is_current BOOLEAN)
  COMMENT 'SCD2 genebank sites and seed testing labs'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Seed lots and the family tree
# MAGIC **What:** creates `seed_batch`, one row per physical lot. `parent_batch_id` points to the lot it was grown from; NULL means a
# MAGIC donated original (the root). `seed_loan` is extended scope (empty in the MVP; `partner_id` is personal data).
# MAGIC **Why:** this single self-referencing column is the whole family tree. Task 2 walks it to find each variety's deepest generation.

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.seed_batch (
  batch_id STRING NOT NULL, variety_id STRING NOT NULL, branch_id STRING NOT NULL,
  parent_batch_id STRING COMMENT 'NULL = donated original (root)', harvest_date DATE, returned_by STRING,
  _ingested_at TIMESTAMP, _source STRING,
  CONSTRAINT pk_seed_batch PRIMARY KEY (batch_id))
  COMMENT 'Physical seed lots; parent_batch_id is the family tree'""")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.seed_loan (
  loan_id STRING NOT NULL, lent_batch_id STRING, returned_batch_id STRING, partner_id STRING,
  lent_on DATE, returned_on DATE, CONSTRAINT pk_seed_loan PRIMARY KEY (loan_id))
  COMMENT 'Extended scope (not populated in the MVP); partner_id is PII'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 4 · Germination tests: history and effective result
# MAGIC **What:** two tables with the same columns (defined once in `seed_core.SILVER_SCHEMA`):
# MAGIC * `test_revision` keeps **every** revision of every test (the audit trail).
# MAGIC * `germination_test` keeps **only the effective** (highest) revision per test, which is what the verdict uses.
# MAGIC * `quarantine_unknown_batch` holds tests whose seed lot is not registered yet, until `04` replays them.
# MAGIC
# MAGIC **Why:** corrections must replace results without destroying history, and early data must wait rather than be lost.
# MAGIC `CLUSTER BY` (liquid clustering) keeps lookups by test and by batch fast as data grows.

# COMMAND ----------

silver_ddl = sc.spark_ddl(sc.SILVER_SCHEMA)   # one column definition shared by all three tables

spark.sql(f"CREATE TABLE IF NOT EXISTS {FQ}.test_revision ({silver_ddl}) CLUSTER BY (test_id) "
          f"COMMENT 'Every revision of every germination test (history)'")
spark.sql(f"CREATE TABLE IF NOT EXISTS {FQ}.germination_test ({silver_ddl}) CLUSTER BY (batch_id) "
          f"COMMENT 'Effective (latest) revision per test'")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.quarantine_unknown_batch ({silver_ddl},
  quarantine_reason STRING, quarantined_at TIMESTAMP, replayed BOOLEAN, replayed_at TIMESTAMP)
  COMMENT 'Tests for lots the registry does not know yet; replayed once registered'""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 5 · Business rules as data
# MAGIC **What:** creates `rule_config` and seeds the active rule: flag when the drop is **> 15** percentage points, rule version `1.2.0`.
# MAGIC **Why:** the threshold is a business decision. Keeping it in a table means changing it is a row update, and every verdict
# MAGIC records which rule version produced it.

# COMMAND ----------

spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.rule_config (
  rule_version STRING, threshold_pp INT, min_sown_for_confidence INT, effective_from TIMESTAMP, is_active BOOLEAN)
  COMMENT 'Business rules as data: changing the threshold is a row update'""")

if spark.table(f"{FQ}.rule_config").count() == 0:     # seed the default rule only once
    spark.sql(f"""INSERT INTO {FQ}.rule_config VALUES
      ('{sc.RULE_VERSION}', {sc.DROP_THRESHOLD_PP}, {sc.MIN_SOWN_FOR_CONFIDENCE}, current_timestamp(), true)""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 6 · Document the relationships (informational keys)
# MAGIC **What:** adds the self-referencing foreign key on `seed_batch` and the primary key on `germination_test`.
# MAGIC **Why:** in Unity Catalog, PK/FK constraints are **informational**: they document the model for people and tools, but are not
# MAGIC enforced. That is why the pipeline enforces integrity in code (quarantine rules and lineage checks).

# COMMAND ----------

for stmt in [
    f"ALTER TABLE {FQ}.seed_batch ADD CONSTRAINT fk_batch_parent FOREIGN KEY (parent_batch_id) REFERENCES {FQ}.seed_batch",
    f"ALTER TABLE {FQ}.germination_test ALTER COLUMN test_id SET NOT NULL",
    f"ALTER TABLE {FQ}.germination_test ADD CONSTRAINT pk_germination_test PRIMARY KEY (test_id)",
]:
    try:
        spark.sql(stmt)
    except Exception as e:      # already present on a re-run, or not supported: safe to continue
        print("skipped (already present or unsupported):", str(e)[:100])

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should see
# MAGIC The list of tables in the schema. Open **Catalog Explorer** to see each table's comment, columns and keys.

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {FQ}"))
