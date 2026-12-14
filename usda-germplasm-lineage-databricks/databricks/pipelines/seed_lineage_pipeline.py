# Production path: Lakeflow Spark Declarative Pipeline (serverless; continuous or triggered).
# Same rules as the notebooks, declared instead of orchestrated: expectations + AUTO CDC + materialized views.
from pyspark import pipelines as dp
from pyspark.sql import functions as F
import seed_core as sc

CAT, SCH = spark.conf.get("catalog", "workspace"), spark.conf.get("schema", "seed_lineage")

@dp.table(comment="Raw edge-device events (Auto Loader; unknown fields rescued)", cluster_by=["branch_id"])
@dp.expect_all(sc.DQ_RULES)                       # warn + track in the event log
def bronze_edge_events():
    return (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
            .option("rescuedDataColumn", "_rescued_data").schema(sc.EDGE_EVENT_SCHEMA)
            .load(f"/Volumes/{CAT}/{SCH}/raw/edge_landing")
            .withColumn("_ingested_at", F.current_timestamp()))

@dp.temporary_view
@dp.expect_all_or_drop(sc.DQ_RULES)
def valid_edge_events():
    return sc.to_silver_columns(spark.readStream.table("bronze_edge_events"))

@dp.table(comment="Every revision of every germination test")
def test_revision():
    return spark.readStream.table("valid_edge_events")

dp.create_streaming_table("germination_test", comment="Effective revision per test")
dp.create_auto_cdc_flow(target="germination_test", source="valid_edge_events",
                        keys=["test_id"], sequence_by=F.struct("revision", "event_ts"), stored_as_scd_type=1)

@dp.materialized_view(comment="Generation depth from the donated root")
def batch_lineage():
    return spark.sql(sc.LINEAGE_RECURSIVE_SQL.format(batches=f"{CAT}.{SCH}.seed_batch"))

@dp.materialized_view(comment="Task 2 verdict")
def variety_drift():
    rule = spark.read.table(f"{CAT}.{SCH}.rule_config").filter("is_active").orderBy(F.desc("effective_from")).first()
    return sc.variety_germination_drift(spark.read.table("batch_lineage"), spark.read.table("germination_test"),
                                        spark.read.table(f"{CAT}.{SCH}.variety").filter("is_current"), run_id="pipeline",
                                        threshold_pp=rule.threshold_pp, rule_version=rule.rule_version)
