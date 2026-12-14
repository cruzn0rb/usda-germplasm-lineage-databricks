# Databricks notebook source
# MAGIC %md
# MAGIC # 99 · Create the Lakeflow Job and run the end-to-end demo
# MAGIC **Purpose.** One click: create (or replace) the job **USDA germplasm lineage - edge to gold** and run the five demo stages.
# MAGIC
# MAGIC **Value.** Shows the production operating model, not just notebooks: an orchestrated, parameterized, retry-safe job on serverless
# MAGIC compute, with a quality gate as the last task. The same job is defined as code in `databricks.yml` (Declarative Automation Bundle)
# MAGIC for CI/CD.
# MAGIC
# MAGIC | Stage | registry_wave | wave | What happens |
# MAGIC |---|---|---|---|
# MAGIC | 1 | 0 | 1 | Originals land; V01 and V05 flag; a faulty reading is quarantined |
# MAGIC | 2 | 0 | 2 | Corrections and duplicate replays; V05 clears |
# MAGIC | 3 | 0 | 3 | A late event; V03 flags |
# MAGIC | 4 | 0 | 4 | Tests for unregistered V30 (new field `substrate`) wait in quarantine |
# MAGIC | 5 | 1 | 0 | Registry adds V30 and site BR-PUL; quarantine replays; V30 flags |

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Define the job (7 tasks, serverless)
# MAGIC **What:** uses the Databricks SDK (already authenticated inside the workspace) to create the job. Tasks run in order; the streaming
# MAGIC task gets 2 automatic retries (safe because of checkpoints). Job parameters flow into each notebook's widgets.
# MAGIC **Why:** declaring dependencies, retries and parameters in the job, not in code, is what makes the pipeline operable.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace"); dbutils.widgets.text("schema", "seed_lineage")
dbutils.widgets.dropdown("run_stages", "true", ["true", "false"])
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")

from datetime import timedelta
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()                      # authenticates as you, inside the workspace

# Locate this folder, so the job points at the notebooks that sit next to this one.
try:
    here = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
except Exception:
    import os
    here = "/" + os.getcwd().split("/Workspace/", 1)[-1] + "/99_run_end_to_end"
base = here.rsplit("/", 1)[0]

JOB_NAME = "USDA germplasm lineage - edge to gold"
# (task key, notebook, depends on, automatic retries)
steps = [("setup", "00_setup_data_model", None, 0),
         ("registry_sync", "01_registry_sync", "setup", 0),
         ("simulate_edge_wave", "02_edge_device_simulator", "registry_sync", 0),
         ("stream_bronze_silver", "03_stream_bronze_silver", "simulate_edge_wave", 2),
         ("replay_quarantine", "04_replay_quarantine", "stream_bronze_silver", 0),
         ("gold_lineage_drift", "05_gold_lineage_drift", "replay_quarantine", 0),
         ("validate", "06_validate_results", "gold_lineage_drift", 0)]
params = {"catalog": CAT, "schema": SCH, "reset": "false", "registry_wave": "0", "wave": "1",
          "stage": "1", "threshold_pp": "0"}
settings = dict(
    name=JOB_NAME, max_concurrent_runs=1,
    tasks=[jobs.Task(task_key=k, notebook_task=jobs.NotebookTask(notebook_path=f"{base}/{nb}"),
                     depends_on=[jobs.TaskDependency(task_key=d)] if d else None, max_retries=r)
           for k, nb, d, r in steps],                       # no cluster spec -> serverless compute
    parameters=[jobs.JobParameterDefinition(name=n, default=v) for n, v in params.items()])

for j in w.jobs.list(name=JOB_NAME):                         # replace an earlier version of the demo job
    w.jobs.delete(job_id=j.job_id)
job_id = w.jobs.create(**settings).job_id
print(f"created job {job_id}: {w.config.host}/jobs/{job_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 2 · Run the five stages
# MAGIC **What:** triggers one job run per stage with that stage's parameters and waits for it. Stage 1 resets the schema for a clean demo.
# MAGIC The loop stops at the first failed run, so a failure is easy to find in **Jobs & Pipelines**.

# COMMAND ----------

stages = [dict(stage="1", reset="true", registry_wave="0", wave="1"),
          dict(stage="2", registry_wave="0", wave="2"),
          dict(stage="3", registry_wave="0", wave="3"),
          dict(stage="4", registry_wave="0", wave="4"),
          dict(stage="5", registry_wave="1", wave="0")]
results = []
if dbutils.widgets.get("run_stages") == "true":
    for st in stages:
        p = {**params, "reset": "false", **st}
        try:
            run = w.jobs.run_now(job_id=job_id, job_parameters=p).result(timeout=timedelta(minutes=45))
            state = run.state.result_state.value if run.state and run.state.result_state else "UNKNOWN"
        except Exception as e:                    # a failed run raises; keep the message for the summary
            state = f"FAILED: {str(e)[:200]}"
        results.append((st["stage"], state))
        print(f"stage {st['stage']}: {state}")
        if not state.startswith("SUCCESS"):
            break
    display(spark.createDataFrame(results, "stage string, result string"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 3 · Results
# MAGIC The Task 2 verdict for the scenario varieties, and the history showing V05 clearing (stage 2), V03 flagging (stage 3) and V30
# MAGIC appearing and flagging (stage 5).
# MAGIC
# MAGIC **Live what-if:** in Jobs & Pipelines, choose *Run now with different parameters*, set `threshold_pp = 10`: V02 (−15 pp) then flags.

# COMMAND ----------

FQ = f"{CAT}.{SCH}"
display(spark.sql(f"""SELECT variety_id, variety_name, status, orig_rate_pct, latest_rate_pct, drop_pp, max_depth, rule_version
  FROM {FQ}.variety_drift WHERE variety_id IN ('V01','V02','V03','V04','V05','V06','V30') ORDER BY variety_id"""))
display(spark.sql(f"""SELECT variety_id, status, drop_pp, computed_at FROM {FQ}.variety_drift_history
  WHERE variety_id IN ('V03','V05','V30') ORDER BY variety_id, computed_at"""))
