# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Edge device simulator: germination chambers → gateway → landing zone
# MAGIC **Purpose.** Produce realistic, messy device data: one JSON-lines file per chamber, written to the Unity Catalog Volume,
# MAGIC exactly as a field gateway would sync it.
# MAGIC
# MAGIC **Value.** The demo proves the pipeline copes with what real edge data does: arrive late, arrive twice, get corrected,
# MAGIC contain faulty readings, mention seed lots the registry has not seen, and carry fields nobody planned for.
# MAGIC
# MAGIC | Wave | What the devices send | What it tests |
# MAGIC |---|---|---|
# MAGIC | 1 | Original results + one faulty reading (more sprouted than sown) | Task 2 rules; data-quality quarantine |
# MAGIC | 2 | Corrections + five duplicate replays of wave 1 | Corrections replace results; no double counting |
# MAGIC | 3 | One result with a five-day-old device clock | Late, out-of-order data |
# MAGIC | 4 | Results for an **unregistered** variety, with a **new field** `substrate` | Quarantine and replay; schema evolution |
# MAGIC | 0 | Nothing | Lets a run process registry changes only |
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Outputs | files in `/Volumes/<catalog>/<schema>/raw/edge_landing/` |
# MAGIC | Job task | 3 of 7: `simulate_edge_wave` |
# MAGIC
# MAGIC **Production path:** devices push straight into Delta tables with **Zerobus Ingest** (Lakeflow Connect, MQTT / gRPC / OTLP),
# MAGIC removing the landing zone. The Volume keeps this demo runnable on Free Edition.

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step 1 · Generate and write one gateway sync
# MAGIC **What:** builds the events for the requested wave and writes one file per device.
# MAGIC **Why:** devices know every test they ran, including tests for lots the registry has not registered yet, so the simulator
# MAGIC uses the full test list.

# COMMAND ----------

# ---- Parameters -------------------------------------------------------------------------
# Widgets make the notebook reusable: the Lakeflow Job passes its job parameters into
# widgets with the same names, and a person running it by hand can change them in the UI.
dbutils.widgets.text("catalog", "workspace")      # Unity Catalog catalog (Free Edition default: workspace)
dbutils.widgets.text("schema", "seed_lineage")    # schema that holds every table in this project
CAT, SCH = dbutils.widgets.get("catalog"), dbutils.widgets.get("schema")
FQ = f"{CAT}.{SCH}"                                # fully qualified prefix, e.g. workspace.seed_lineage

dbutils.widgets.text("wave", "1")
WAVE = int(dbutils.widgets.get("wave"))

# ---- Shared logic ----------------------------------------------------------------------
# seed_core.py sits next to this notebook. Putting the business rules in one module means
# the notebooks, the production pipeline and the local tests all run the SAME code.
import os, sys
sys.path.insert(0, os.getcwd())
import seed_core as sc

_, _, _, tests = sc.build_reference_data(registry_wave=1)    # every test the chambers actually ran
events = sc.build_edge_events(tests, WAVE)                   # the subset that syncs in this wave
paths = sc.write_edge_wave(events, f"/Volumes/{CAT}/{SCH}/raw/edge_landing", WAVE) if events else []
print(f"wave {WAVE}: {len(events)} events from {len(paths)} devices")

# COMMAND ----------

# MAGIC %md
# MAGIC ### What you should see
# MAGIC A sample of the events just written. Note `event_id` (`<test>-r<revision>`): the idempotency key that makes replays harmless.

# COMMAND ----------

if events:
    display(spark.createDataFrame([{k: str(v) for k, v in e.items()} for e in events[:10]]))
