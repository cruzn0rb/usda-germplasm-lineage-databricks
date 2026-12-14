# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Quality gate: acceptance checks for the current stage
# MAGIC **Purpose.** Check the outputs against the expected results for this demo stage, and **fail the job** if anything is off.
# MAGIC
# MAGIC **Value.** Nothing is published unless it is provably right. The same expectations are run locally in
# MAGIC `tests/test_seed_core.py`, so a code change that breaks a business rule is caught before it ships (CI/CD gate).
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Inputs | `variety_drift`, `quarantine_unknown_batch`, `branch`, `test_revision`, `dq_lineage_issues` |
# MAGIC | Outputs | pass, or a failed task listing every miss |
# MAGIC | Requirements | TR-06 · all acceptance criteria on slide 04 |
# MAGIC | Job task | 7 of 7: `validate` |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Expected verdicts so far
# MAGIC **What:** builds the cumulative expectations up to this stage from `seed_core.EXPECTED_STATUS` (for example, stage 2 expects V05 to
# MAGIC have cleared) and compares them with `variety_drift`. A what-if threshold run skips the checks, because its verdicts differ on purpose.

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

dbutils.widgets.text("stage", "1"); dbutils.widgets.text("threshold_pp", "0")
STAGE = int(dbutils.widgets.get("stage"))

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc

if int(dbutils.widgets.get("threshold_pp").strip() or 0) > 0:
    dbutils.notebook.exit("what-if threshold run: acceptance checks skipped")

got = {r.variety_id: r.status for r in spark.table(f"{FQ}.variety_drift").select("variety_id", "status").collect()}
expected = {}
for s in range(1, STAGE + 1):
    expected.update(sc.EXPECTED_STATUS.get(s, {}))       # later stages override earlier expectations
failures = [f"{v}: expected {e}, got {got.get(v)}" for v, e in expected.items() if got.get(v) != e]

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Stage-specific checks
# MAGIC **What:**
# MAGIC * Stage 4: exactly 3 tests for the unregistered variety are waiting in quarantine.
# MAGIC * Stage 5: none are still waiting; site BR-DC has two versions (rename kept as history); the new `substrate` field was rescued.
# MAGIC * Every stage: exactly 4 lineage issues are held aside.
# MAGIC
# MAGIC **Why:** these prove the flexibility claims (new varieties, sites and fields) and the integrity claims, not just the happy path.

# COMMAND ----------

waiting = spark.table(f"{FQ}.quarantine_unknown_batch").filter("NOT replayed").count()
if STAGE == 4 and waiting != 3:
    failures.append(f"expected 3 quarantined tests for the unregistered variety, got {waiting}")
if STAGE >= 5:
    if waiting:
        failures.append(f"{waiting} quarantined tests were not replayed")
    if spark.sql(f"SELECT count(*) c FROM {FQ}.branch WHERE branch_id = 'BR-DC'").first().c < 2:
        failures.append("BR-DC rename did not create SCD2 history")
    if spark.sql(f"SELECT count(*) c FROM {FQ}.test_revision WHERE _rescued_data LIKE '%substrate%'").first().c == 0:
        failures.append("new 'substrate' field was not rescued")
issues = spark.table(f"{FQ}.dq_lineage_issues").count()
if issues != 4:
    failures.append(f"expected 4 lineage issues quarantined, got {issues}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Pass or fail the job
# MAGIC An `assert` failure marks this task (and the job run) as failed, with every miss listed in the output.

# COMMAND ----------

print("\n".join(failures) if failures else f"stage {STAGE}: all acceptance checks passed")
assert not failures, failures
