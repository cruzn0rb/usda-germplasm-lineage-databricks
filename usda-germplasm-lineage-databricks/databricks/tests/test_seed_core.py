"""Local acceptance tests for the five demo stages (pure PySpark; Delta MERGE runs in Databricks).
Stage 1-3: original, correction, late waves. Stage 4: unknown variety quarantined + new field.
Stage 5: registry sync adds the variety/site; quarantined tests replay and are scored."""
import json, os, shutil, sys, tempfile
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pyspark.sql import SparkSession, functions as F
import seed_core as sc

spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
land = tempfile.mkdtemp()

def registry(rw):
    v, b, bt, tests = sc.build_reference_data(registry_wave=rw)
    return (spark.createDataFrame(v, sc.VARIETY_SRC_SCHEMA), spark.createDataFrame(b, sc.BRANCH_SRC_SCHEMA),
            spark.createDataFrame(bt, sc.BATCH_SCHEMA), tests)

stages = [(1, 0, 1), (2, 0, 2), (3, 0, 3), (4, 0, 4), (5, 1, 0)]   # (stage, registry_wave, edge wave)
for stage, rw, wave in stages:
    vdf, bdf, batch_df, tests = registry(rw)
    sc.write_edge_wave(sc.build_edge_events(tests, wave), land, wave)
    raw = spark.read.schema(sc.EDGE_EVENT_SCHEMA).json(land)           # Auto Loader stand-in
    valid, invalid = sc.split_valid_invalid(raw)
    known, unknown = sc.split_known_unknown(valid, batch_df)           # replay == re-check against registry
    silver = sc.to_silver_columns(known)
    eff = sc.latest_revision(silver)
    lineage, issues = sc.compute_lineage(spark, batch_df, engine="loop")
    gold = sc.variety_germination_drift(lineage, eff, vdf, run_id=f"stage{stage}")
    got = {r.variety_id: r.status for r in gold.collect()}
    print(f"stage {stage}: raw={raw.count()} invalid={invalid.count()} unknown_lot={unknown.count()} "
          f"effective={eff.count()} varieties={len(got)}")
    for v, s in sc.EXPECTED_STATUS[stage].items():
        assert got.get(v) == s, (stage, v, got.get(v), s)
    if stage == 4:
        assert unknown.count() == 3, unknown.count()
    if stage == 5:
        assert unknown.count() == 0
        assert "BR-PUL" in [r.branch_id for r in bdf.collect()]
gold.filter("variety_id IN ('V01','V02','V03','V04','V05','V06','V30')").select(
    "variety_id", "status", "orig_rate_pct", "latest_rate_pct", "drop_pp", "max_depth").orderBy("variety_id").show()

# schema evolution: wave-4 files carry a field the contract does not know
w4 = [json.loads(l) for f in os.listdir(land) if f.startswith("wave004") for l in open(os.path.join(land, f))]
assert all("substrate" in e for e in w4) and "substrate" not in sc.EDGE_EVENT_SCHEMA.fieldNames()
# rule change is data: threshold 10 flags V02 (-15 pp); V05 (-8 pp) stays OK
g10 = {r.variety_id: r.status for r in sc.variety_germination_drift(lineage, eff, vdf, threshold_pp=10, rule_version="test").collect()}
assert g10["V02"] == "FLAGGED" and g10["V05"] == "OK"
assert {r.issue for r in issues.collect()} == {"ORPHAN_PARENT_NOT_FOUND", "CROSS_VARIETY_PARENT",
                                               "NO_PATH_TO_ROOT_CYCLE_OR_BROKEN_ANCESTOR"}
print("ALL ACCEPTANCE TESTS PASSED")
shutil.rmtree(land)
