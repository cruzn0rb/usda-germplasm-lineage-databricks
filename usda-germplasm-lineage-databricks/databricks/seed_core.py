"""
seed_core.py - shared logic for the USDA germplasm lineage & viability pipeline.

Pure functions over DataFrames, so the SAME code runs in:
  * Databricks notebooks / Lakeflow Jobs tasks (serverless, Free Edition)
  * a Lakeflow Spark Declarative Pipeline (pipelines/seed_lineage_pipeline.py)
  * local unit tests (tests/test_seed_core.py)

Data model (slide 05):
  core (Silver):    variety (SCD2), branch (SCD2), seed_batch (self-referencing),
                    test_revision (every revision), germination_test (effective revision)
  derived (Gold):   rule_config, batch_lineage, variety_drift (+ history)
  quarantine:       quarantine_dq (failed rules), quarantine_unknown_batch (replayed once registered)

HOW TO READ THIS MODULE (each section maps to a notebook step)
  0. Business rules        RULE_VERSION / DROP_THRESHOLD_PP: defaults seeded into rule_config (00)
  0. Contracts             EDGE_EVENT_SCHEMA (device -> Bronze), SILVER_SCHEMA (Silver tests), registry schemas
  1. Synthetic data        build_reference_data (registry, 01) and build_edge_events (device waves, 02).
                           Scenario varieties V01-V06 and V30 are the acceptance cases; V20+ are realistic noise.
  2. Silver                split_valid_invalid (data-quality rules), split_known_unknown (unregistered lots),
                           latest_revision (corrections replace results), apply_events_to_silver (idempotent MERGEs) (03, 04)
  3. Lineage               compute_lineage: generation depth from the donated root, plus lineage_issues (05)
  4. Gold (Task 2)         variety_germination_drift: original vs deepest generation, flag drop > threshold (05)
  5. Acceptance            EXPECTED_STATUS: the verdict each demo stage must produce (06 and local tests)

Why a shared module: the notebooks, the production Spark Declarative Pipeline and the local tests all import
these functions, so a business rule is written once and tested once.

AI disclosure: ChatGPT drafted the first deck; Claude scaffolded this code, the synthetic
scenarios and the tests; every rule and edge case was reviewed and run by me.
"""
from __future__ import annotations

import json
import os
import random
import uuid
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ----------------------------------------------------------------------------
# Business rules: defaults seeded into RULE_CONFIG (the table is the source of truth)
# ----------------------------------------------------------------------------
RULE_VERSION = "1.2.0"
DROP_THRESHOLD_PP = 15        # flag when drop is STRICTLY greater than this many percentage points
MIN_SOWN_FOR_CONFIDENCE = 50  # sample-adequacy caveat; does not suppress the flag

# ----------------------------------------------------------------------------
# Contracts
# ----------------------------------------------------------------------------
EDGE_EVENT_SCHEMA = T.StructType([          # germination chamber controllers / lab tablets
    T.StructField("event_id", T.StringType()),        # idempotency key (replays reuse it)
    T.StructField("event_type", T.StringType()),      # TEST_RESULT | TEST_CORRECTION
    T.StructField("device_id", T.StringType()),
    T.StructField("branch_id", T.StringType()),       # testing site
    T.StructField("test_id", T.StringType()),
    T.StructField("batch_id", T.StringType()),
    T.StructField("protocol", T.StringType()),
    T.StructField("revision", T.IntegerType()),       # 1 = original, 2+ = correction
    T.StructField("seeds_sown", T.IntegerType()),
    T.StructField("seeds_sprouted", T.IntegerType()),
    T.StructField("chamber_temp_c", T.DoubleType()),
    T.StructField("chamber_rh_pct", T.DoubleType()),
    T.StructField("event_ts", T.TimestampType()),     # device clock (event time)
    T.StructField("firmware", T.StringType()),
])

SILVER_SCHEMA = T.StructType([              # test_revision and germination_test share this shape
    T.StructField("event_id", T.StringType()),
    T.StructField("test_id", T.StringType()),
    T.StructField("batch_id", T.StringType()),
    T.StructField("testing_site_id", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("protocol", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("revision", T.IntegerType()),
    T.StructField("seeds_sown", T.IntegerType()),
    T.StructField("seeds_sprouted", T.IntegerType()),
    T.StructField("chamber_temp_c", T.DoubleType()),
    T.StructField("chamber_rh_pct", T.DoubleType()),
    T.StructField("event_ts", T.TimestampType()),
    T.StructField("firmware", T.StringType()),
    T.StructField("_rescued_data", T.StringType()),   # schema evolution: unknown fields land here
    T.StructField("_ingested_at", T.TimestampType()),
])
SILVER_COLS = [f.name for f in SILVER_SCHEMA.fields]

VARIETY_SRC_SCHEMA = T.StructType([
    T.StructField("variety_id", T.StringType(), False),
    T.StructField("variety_name", T.StringType()),
    T.StructField("species", T.StringType()),
    T.StructField("crop_group", T.StringType()),
    T.StructField("attributes_json", T.StringType()),   # becomes a VARIANT column in Databricks
])
BRANCH_SRC_SCHEMA = T.StructType([
    T.StructField("branch_id", T.StringType(), False),
    T.StructField("branch_name", T.StringType()),
    T.StructField("region", T.StringType()),
    T.StructField("site_type", T.StringType()),
    T.StructField("is_active", T.BooleanType()),
])
BATCH_SCHEMA = T.StructType([
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("variety_id", T.StringType(), False),
    T.StructField("parent_batch_id", T.StringType(), True),  # NULL = donated (root)
    T.StructField("harvest_date", T.DateType(), True),
    T.StructField("branch_id", T.StringType(), False),
    T.StructField("returned_by", T.StringType(), True),      # regeneration partner
])


def spark_ddl(schema: T.StructType) -> str:
    return ", ".join(f"{f.name} {f.dataType.simpleString().upper()}" for f in schema.fields)


# ----------------------------------------------------------------------------
# 1. Synthetic registry + acceptance scenarios
# ----------------------------------------------------------------------------
BRANCHES_V0 = [("BR-DC", "Mid-Atlantic genebank", "Mid-Atlantic", "genebank", True),
               ("BR-DEN", "Mountain West genebank", "Mountain West", "genebank", True),
               ("BR-AMES", "North Central genebank", "North Central", "genebank", True),
               ("BR-FTC", "Seed testing laboratory", "Mountain West", "seed_lab", True)]


class _Builder:
    def __init__(self, seed: int):
        self.rng = random.Random(seed)
        self.varieties, self.batches, self.tests = [], [], []
        self._t = 0

    def variety(self, vid, name, species, crop_group, attrs):
        self.varieties.append((vid, name, species, crop_group, json.dumps(attrs)))

    def batch(self, bid, vid, parent, harvest, branch, results=(), wave=None):
        """results: list of tests; each test = list of (sown, sprouted) revisions."""
        self.batches.append((bid, vid, parent, harvest, branch, f"RP-{(sum(map(ord, bid)) % 9) + 1:02d}"))
        for revs in results:
            self._t += 1
            t = {"test_id": f"T{self._t:05d}", "batch_id": bid, "branch_id": branch, "revisions": list(revs)}
            if wave:
                t["wave"] = wave
            self.tests.append(t)
        return bid


def build_reference_data(seed: int = 7, n_random_varieties: int = 8, registry_wave: int = 0):
    """Returns (varieties, branches, batches, tests).
    registry_wave 0: initial registry.  registry_wave 1: adds variety V30 + site BR-PUL (new data),
    and renames BR-DC (exercises SCD2 history). Tests for V30 exist from the start because the
    chambers report them before the registry knows the lots (they are quarantined, then replayed)."""
    b = _Builder(seed)
    d = date

    # V01 flagged: root 90% -> deepest pooled 70%. Depth-2 B0104 harvested BEFORE depth-1 B0102.
    b.variety("V01", "Cherokee Purple", "Solanum lycopersicum", "vegetable", {"fruit_color": "purple"})
    b.batch("B0101", "V01", None, d(2022, 8, 1), "BR-DC", [[(100, 90)]])
    b.batch("B0102", "V01", "B0101", d(2024, 9, 1), "BR-DC", [[(100, 83)]])
    b.batch("B0103", "V01", "B0101", d(2023, 8, 20), "BR-DEN", [[(100, 85)]])
    b.batch("B0104", "V01", "B0102", d(2023, 7, 15), "BR-DC", [[(100, 60)]])
    b.batch("B0105", "V01", "B0103", d(2025, 8, 5), "BR-DEN", [[(100, 80)]])
    # V02 boundary: exactly 15.0 pp -> NOT flagged.
    b.variety("V02", "Provider Bush", "Phaseolus vulgaris", "legume", {"growth_habit": "bush"})
    b.batch("B0201", "V02", None, d(2022, 7, 1), "BR-AMES", [[(100, 92)]])
    b.batch("B0202", "V02", "B0201", d(2023, 7, 1), "BR-AMES", [[(100, 85)]])
    b.batch("B0203", "V02", "B0202", d(2024, 7, 1), "BR-AMES", [[(100, 77)]])
    # V03 deepest generation untested until a LATE edge event (wave 3).
    b.variety("V03", "Waltham Butternut", "Cucurbita moschata", "vegetable", {"storage_days": 180})
    b.batch("B0301", "V03", None, d(2021, 9, 1), "BR-FTC", [[(60, 54)]])
    b.batch("B0302", "V03", "B0301", d(2023, 9, 1), "BR-FTC", [[(60, 48)]])
    b.batch("B0303", "V03", "B0302", d(2025, 9, 1), "BR-FTC", [])
    late = {"test_id": "T09001", "batch_id": "B0303", "branch_id": "BR-FTC", "revisions": [(60, 33)], "wave": 3}
    # V04 two donated roots pooled; viability improves.
    b.variety("V04", "Lacinato", "Brassica oleracea", "vegetable", {"leaf_type": "savoy"})
    b.batch("B0401", "V04", None, d(2022, 6, 1), "BR-DEN", [[(100, 70)]])
    b.batch("B0402", "V04", None, d(2022, 6, 3), "BR-DC", [[(100, 74)]])
    b.batch("B0403", "V04", "B0401", d(2024, 6, 1), "BR-DEN", [[(100, 81)]])
    # V05 correction: rev1 40/100 would flag; rev2 80/100 clears it.
    b.variety("V05", "Jimmy Nardello", "Capsicum annuum", "vegetable", {"heat": "sweet"})
    b.batch("B0501", "V05", None, d(2022, 8, 1), "BR-AMES", [[(100, 88)]])
    b.batch("B0502", "V05", "B0501", d(2024, 8, 1), "BR-AMES", [[(100, 40), (100, 80)]])
    # V06 donated, never grown out.
    b.variety("V06", "Hopi Blue", "Zea mays", "grain", {"kernel_color": "blue"})
    b.batch("B0601", "V06", None, d(2023, 9, 1), "BR-FTC", [[(100, 91)]])
    # Lineage defects: quarantined, never scored.
    b.batch("B0901", "V01", "B9999", d(2024, 1, 1), "BR-DC", [[(100, 10)]])   # orphan
    b.batch("B0902", "V02", "B0903", d(2024, 1, 1), "BR-AMES", [[(100, 10)]]) # cycle
    b.batch("B0903", "V02", "B0902", d(2024, 1, 1), "BR-AMES", [[(100, 10)]]) # cycle
    b.batch("B0904", "V04", "B0101", d(2024, 1, 1), "BR-DEN", [[(100, 10)]])  # cross-variety
    # Random families
    for i in range(n_random_varieties):
        vid = f"V{20 + i:02d}"
        b.variety(vid, f"Heirloom {vid}", "Mixed", "mixed", {"origin": "heirloom"})
        frontier, n = [], 0
        for _ in range(b.rng.choice([1, 1, 2])):
            n += 1
            bid = f"B{20 + i:02d}{n:02d}"
            rate = b.rng.uniform(0.80, 0.95)
            b.batch(bid, vid, None, d(2021, 5, 1) + timedelta(days=b.rng.randint(0, 300)),
                    b.rng.choice(BRANCHES_V0)[0], [[(100, round(100 * rate))]])
            frontier.append((bid, rate))
        for gen in range(1, b.rng.randint(2, 5)):
            nxt = []
            for parent, prate in frontier:
                for _ in range(b.rng.randint(1, 2)):
                    n += 1
                    bid = f"B{20 + i:02d}{n:02d}"
                    rate = min(0.99, max(0.2, prate + b.rng.gauss(-0.04, 0.05)))
                    sown = b.rng.choice([50, 100, 100])
                    revs = [(sown, round(sown * rate))]
                    if b.rng.random() < 0.15:
                        revs.append((sown, min(sown, revs[0][1] + b.rng.randint(-5, 8))))
                    b.batch(bid, vid, parent, d(2021, 5, 1) + timedelta(days=365 * gen + b.rng.randint(-200, 200)),
                            b.rng.choice(BRANCHES_V0)[0], [revs])
                    nxt.append((bid, rate))
            frontier = nxt

    # V30: a NEW variety at a NEW site. Chambers report its tests in wave 4, before the registry
    # sync (registry_wave 1) registers the lots -> quarantined, then replayed.
    nb = _Builder(seed + 1)
    nb._t = 9100
    nb.variety("V30", "Palouse Lentil", "Lens culinaris", "legume", {"seed_coat": "green", "drought_score": 7})
    nb.batch("B3001", "V30", None, d(2023, 8, 1), "BR-PUL", [[(100, 88)]], wave=4)
    nb.batch("B3002", "V30", "B3001", d(2024, 8, 1), "BR-PUL", [[(100, 80)]], wave=4)
    nb.batch("B3003", "V30", "B3002", d(2025, 8, 1), "BR-PUL", [[(100, 66)]], wave=4)

    varieties, branches, batches = list(b.varieties), list(BRANCHES_V0), list(b.batches)
    if registry_wave >= 1:
        varieties += nb.varieties
        batches += nb.batches
        branches = [("BR-DC", "Mid-Atlantic genebank (relocated)", "Mid-Atlantic", "genebank", True)] + BRANCHES_V0[1:]
        branches.append(("BR-PUL", "Pacific Northwest genebank", "Pacific Northwest", "genebank", True))
    return varieties, branches, batches, b.tests + [late] + nb.tests


def build_edge_events(tests, wave: int, seed: int = 7):
    """Explode tests into edge-device events for one gateway sync wave.
    1: original results + one faulty reading   2: corrections + duplicate replays of wave 1
    3: one late result with an old device clock 4: tests for an unregistered new variety, carrying a
       NEW field ('substrate') the contract does not know yet (schema evolution)."""
    if wave <= 0:
        return []
    rng = random.Random(seed * 100 + wave)
    base = datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)
    events = []

    def ev(t, rev, sown, sprouted, ts, etype):
        e = {"event_id": f"{t['test_id']}-r{rev}", "event_type": etype,
             "device_id": f"GC-{t['branch_id']}-{1 + int(t['test_id'][-1]) % 2:02d}",
             "branch_id": t["branch_id"], "test_id": t["test_id"], "batch_id": t["batch_id"],
             "protocol": "between_paper_7d", "revision": rev, "seeds_sown": sown, "seeds_sprouted": sprouted,
             "chamber_temp_c": round(rng.gauss(21.5, 0.8), 2), "chamber_rh_pct": round(rng.gauss(85, 3), 1),
             "event_ts": ts.isoformat().replace("+00:00", "Z"), "firmware": "gc-fw-3.2.1"}
        if wave == 4:
            e["substrate"] = "rolled_paper"; e["firmware"] = "gc-fw-3.3.0"
        return e

    for i, t in enumerate(tests):
        tw = t.get("wave")
        for r, (sown, sprouted) in enumerate(t["revisions"], start=1):
            ts = base + timedelta(minutes=i * 3 + r * 600)
            etype = "TEST_RESULT" if r == 1 else "TEST_CORRECTION"
            if tw is None:
                if (wave == 1 and r == 1) or (wave == 2 and r >= 2):
                    events.append(ev(t, r, sown, sprouted, ts, etype))
            elif tw == wave:
                ts = base - timedelta(days=5) if wave == 3 else base + timedelta(days=3, minutes=i)
                events.append(ev(t, r, sown, sprouted, ts, etype))
    if wave == 1:  # sensor fault: sprouted > sown -> quarantine
        events.append({**events[0], "event_id": "BAD-0001", "test_id": "T08001", "seeds_sprouted": events[0]["seeds_sown"] + 7})
    if wave == 2:  # at-least-once delivery: replay a few wave-1 events
        events += rng.sample(build_edge_events(tests, 1, seed), 5)
    return events


def write_edge_wave(events, landing_dir: str, wave: int) -> list[str]:
    """One JSON-lines file per device, like gateways syncing to a Unity Catalog Volume."""
    os.makedirs(landing_dir, exist_ok=True)
    by_device: dict[str, list] = {}
    for e in events:
        by_device.setdefault(e["device_id"], []).append(e)
    paths = []
    for dev, evs in by_device.items():
        p = os.path.join(landing_dir, f"wave{wave:03d}_{dev}_{uuid.uuid4().hex[:8]}.jsonl")
        with open(p, "w") as fh:
            fh.write("\n".join(json.dumps(e) for e in evs))
        paths.append(p)
    return paths


# ----------------------------------------------------------------------------
# 2. Silver: data quality, unknown-lot quarantine, effective revision
# ----------------------------------------------------------------------------
DQ_RULES = {  # name -> SQL predicate that must be TRUE (reused as pipeline expectations)
    "valid_keys": "test_id IS NOT NULL AND batch_id IS NOT NULL",
    "valid_revision": "revision >= 1",
    "positive_sown": "seeds_sown > 0",
    "sprouted_in_range": "seeds_sprouted BETWEEN 0 AND seeds_sown",
}


def split_valid_invalid(events: DataFrame) -> tuple[DataFrame, DataFrame]:
    all_ok = " AND ".join(f"coalesce({p}, false)" for p in DQ_RULES.values())
    failed = F.array_compact(F.array(*[
        F.when(~F.coalesce(F.expr(p), F.lit(False)), F.lit(n)) for n, p in DQ_RULES.items()]))
    return events.filter(F.expr(all_ok)), events.filter(~F.expr(all_ok)).withColumn("dq_failures", failed)


def split_known_unknown(events: DataFrame, batch_ids: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Tests for lots the registry does not know yet are held, not dropped (replayed later)."""
    ids = batch_ids.select("batch_id").distinct()
    return events.join(ids, "batch_id", "left_semi"), events.join(ids, "batch_id", "left_anti")


def to_silver_columns(events: DataFrame) -> DataFrame:
    """Raw edge events -> Silver contract (branch_id becomes testing_site_id)."""
    cols = set(events.columns)
    if "testing_site_id" in cols:      # already Silver-shaped (e.g. replayed from quarantine)
        return events.select(*SILVER_COLS)
    rescued = F.col("_rescued_data") if "_rescued_data" in cols else F.lit(None).cast("string")
    ingested = F.col("_ingested_at") if "_ingested_at" in cols else F.current_timestamp()
    return events.select(
        "event_id", "test_id", "batch_id", F.col("branch_id").alias("testing_site_id"), "device_id", "protocol",
        "event_type", "revision", "seeds_sown", "seeds_sprouted", "chamber_temp_c", "chamber_rh_pct",
        "event_ts", "firmware", rescued.alias("_rescued_data"), ingested.alias("_ingested_at"))


def latest_revision(events: DataFrame) -> DataFrame:
    """One effective row per test_id: highest revision, tie-break on latest event_ts.
    Ordered by business version, NOT arrival, so late or replayed events are safe."""
    w = Window.partitionBy("test_id").orderBy(F.col("revision").desc(), F.col("event_ts").desc())
    return (events.dropDuplicates(["event_id"])
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))


TEST_REVISION_MERGE_SQL = """
MERGE INTO {target} t USING {source} s ON t.event_id = s.event_id
WHEN NOT MATCHED THEN INSERT *
"""
GERMINATION_TEST_MERGE_SQL = """
MERGE INTO {target} t USING {source} s ON t.test_id = s.test_id
WHEN MATCHED AND (s.revision > t.revision OR (s.revision = t.revision AND s.event_ts > t.event_ts))
  THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


def apply_events_to_silver(spark: SparkSession, events: DataFrame, fq: str) -> None:
    """Idempotent: history into test_revision, effective revision into germination_test."""
    rows = to_silver_columns(events).dropDuplicates(["event_id"])
    rows.createOrReplaceTempView("_silver_revisions")
    spark.sql(TEST_REVISION_MERGE_SQL.format(target=f"{fq}.test_revision", source="_silver_revisions"))
    latest_revision(rows).createOrReplaceTempView("_silver_effective")
    spark.sql(GERMINATION_TEST_MERGE_SQL.format(target=f"{fq}.germination_test", source="_silver_effective"))


# ----------------------------------------------------------------------------
# 3. Lineage: generation depth from the donated root
# ----------------------------------------------------------------------------
LINEAGE_RECURSIVE_SQL = """
WITH RECURSIVE lineage (batch_id, variety_id, root_batch_id, depth, path) AS (
  SELECT batch_id, variety_id, batch_id, 0, array(batch_id)
  FROM {batches} WHERE parent_batch_id IS NULL
  UNION ALL
  SELECT c.batch_id, c.variety_id, l.root_batch_id, l.depth + 1, concat(l.path, array(c.batch_id))
  FROM {batches} c
  JOIN lineage l
    ON c.parent_batch_id = l.batch_id
   AND c.variety_id = l.variety_id            -- a child must be the same variety
  WHERE NOT array_contains(l.path, c.batch_id) -- defensive cycle guard
)
SELECT batch_id, variety_id, root_batch_id, depth, path FROM lineage
"""


def compute_lineage(spark: SparkSession, batches: DataFrame, max_depth: int = 100,
                    engine: str = "auto") -> tuple[DataFrame, DataFrame]:
    """Returns (lineage, lineage_issues).
    engine='sql'  -> WITH RECURSIVE (Databricks Runtime 17+, Public Preview; 100-level default limit)
    engine='loop' -> level-by-level DataFrame joins (portable; used in local tests and as fallback)"""
    lineage = None
    if engine in ("auto", "sql"):
        try:
            batches.createOrReplaceTempView("_batches_for_lineage")
            lineage = spark.sql(LINEAGE_RECURSIVE_SQL.format(batches="_batches_for_lineage"))
            lineage.limit(1).collect()  # fail fast if unsupported
        except Exception:
            if engine == "sql":
                raise
            lineage = None
    if lineage is None:
        lineage = _lineage_loop(batches, max_depth)
    return lineage, lineage_issues(batches, lineage)


def _lineage_loop(batches: DataFrame, max_depth: int) -> DataFrame:
    b = batches.select("batch_id", "variety_id", "parent_batch_id")
    level = (b.filter("parent_batch_id IS NULL")
             .select("batch_id", "variety_id", F.col("batch_id").alias("root_batch_id"),
                     F.lit(0).alias("depth"), F.array("batch_id").alias("path")))
    out = level
    for depth in range(1, max_depth + 1):
        level = (b.alias("c").join(level.alias("l"),
                                   (F.col("c.parent_batch_id") == F.col("l.batch_id")) &
                                   (F.col("c.variety_id") == F.col("l.variety_id")))
                 .filter(~F.array_contains("l.path", F.col("c.batch_id")))
                 .select("c.batch_id", "c.variety_id", "l.root_batch_id",
                         F.lit(depth).alias("depth"),
                         F.concat("l.path", F.array("c.batch_id")).alias("path")))
        if level.limit(1).count() == 0:
            break
        out = out.unionByName(level)
    return out


def lineage_issues(batches: DataFrame, lineage: DataFrame) -> DataFrame:
    """Batches with no valid path to a donated root - surfaced, never scored."""
    p = batches.select(F.col("batch_id").alias("p_id"), F.col("variety_id").alias("p_variety"))
    unreached = batches.join(lineage.select("batch_id"), "batch_id", "left_anti")
    return (unreached.join(p, unreached.parent_batch_id == p.p_id, "left")
            .withColumn("issue", F.when(F.col("p_id").isNull(), "ORPHAN_PARENT_NOT_FOUND")
                        .when(F.col("p_variety") != F.col("variety_id"), "CROSS_VARIETY_PARENT")
                        .otherwise("NO_PATH_TO_ROOT_CYCLE_OR_BROKEN_ANCESTOR"))
            .select("batch_id", "variety_id", "parent_batch_id", "issue"))


# ----------------------------------------------------------------------------
# 4. Gold: Task 2 - original vs deepest generation, flag drop > threshold
# ----------------------------------------------------------------------------
def variety_germination_drift(lineage: DataFrame, effective_tests: DataFrame, varieties: DataFrame,
                              run_id: str = "local", threshold_pp: int = DROP_THRESHOLD_PP,
                              rule_version: str = RULE_VERSION,
                              min_sown: int = MIN_SOWN_FOR_CONFIDENCE) -> DataFrame:
    """Task 2 verdict, one row per variety.
    Steps: (1) seeds per batch from effective tests -> (2) pool depth-0 batches as 'original' and
    max-depth batches as 'latest' -> (3) seed-weighted rates and drop -> (4) exact threshold test ->
    (5) explicit status when evidence is missing -> (6) evidence, rule_version and run_id on every row."""
    # Step 1 - seed-weighted per batch: sum(sprouted)/sum(sown), never an average of per-test rates.
    per_batch = (effective_tests.groupBy("batch_id")
                 .agg(F.sum("seeds_sown").cast("long").alias("sown"),
                      F.sum("seeds_sprouted").cast("long").alias("sprouted"),
                      F.count("*").alias("n_tests")))
    # Step 2 - attach seeds to every batch in the family tree and find each variety's deepest generation.
    lb = lineage.join(per_batch, "batch_id", "left")
    max_depth = lineage.groupBy("variety_id").agg(F.max("depth").alias("max_depth"))
    lb = lb.join(max_depth, "variety_id")

    def pool(df, prefix):
        return df.groupBy("variety_id").agg(
            F.countDistinct("batch_id").alias(f"{prefix}_batches"),
            F.sum(F.when(F.col("sown").isNotNull(), 1).otherwise(0)).alias(f"{prefix}_tested_batches"),
            F.sum("sown").alias(f"{prefix}_sown"), F.sum("sprouted").alias(f"{prefix}_sprouted"),
            F.sort_array(F.collect_set("batch_id")).alias(f"{prefix}_batch_ids"))

    # "original" = all donated roots (depth 0), pooled; "latest" = all batches at the maximum depth, pooled.
    root = pool(lb.filter("depth = 0"), "orig")
    latest = pool(lb.filter("depth = max_depth AND max_depth > 0"), "latest")

    # Step 3/4 - rates and the threshold test (rs/rn = original sprouted/sown, ls/ln = latest).
    rs, rn, ls, ln = (F.col(c) for c in ("orig_sprouted", "orig_sown", "latest_sprouted", "latest_sown"))
    # Exact integer comparison - no float error at the boundary:
    # (rs/rn - ls/ln)*100 > threshold  <=>  100*(rs*ln - ls*rn) > threshold*rn*ln
    exceeds = (F.lit(100) * (rs * ln - ls * rn)) > (F.lit(int(threshold_pp)) * rn * ln)

    g = (varieties.select("variety_id", "variety_name", "species")
         .join(max_depth, "variety_id", "left")
         .join(root, "variety_id", "left").join(latest, "variety_id", "left")
         .withColumn("orig_rate_pct", F.round(rs * 100.0 / rn, 2))
         .withColumn("latest_rate_pct", F.round(ls * 100.0 / ln, 2))
         .withColumn("drop_pp", F.round(F.col("orig_rate_pct") - F.col("latest_rate_pct"), 2))
         # Step 5 - an explicit status when evidence is missing: never a false 0%.
         .withColumn("status",
                     F.when(F.col("max_depth").isNull(), "NO_VALID_LINEAGE")
                      .when(F.coalesce(rn, F.lit(0)) == 0, "INSUFFICIENT_DATA_ORIGINAL_UNTESTED")
                      .when(F.col("max_depth") == 0, "NO_DESCENDANTS")
                      .when(F.coalesce(ln, F.lit(0)) == 0, "INSUFFICIENT_DATA_LATEST_UNTESTED")
                      .when(exceeds, "FLAGGED").otherwise("OK"))
         .withColumn("flagged", F.col("status") == "FLAGGED")
         # Step 6 - evidence and audit fields on every row.
         .withColumn("evidence_quality",
                     F.when((rn < min_sown) | (ln < min_sown), "LOW_SAMPLE")
                      .when(F.col("status").isin("FLAGGED", "OK"), "ADEQUATE"))
         .withColumn("threshold_pp", F.lit(int(threshold_pp)))
         .withColumn("rule_version", F.lit(rule_version))
         .withColumn("run_id", F.lit(run_id))
         .withColumn("computed_at", F.current_timestamp()))
    return g.select("variety_id", "variety_name", "species", "status", "flagged", "drop_pp",
                    "orig_rate_pct", "latest_rate_pct", "max_depth",
                    "orig_batches", "orig_tested_batches", "orig_sown", "orig_sprouted", "orig_batch_ids",
                    "latest_batches", "latest_tested_batches", "latest_sown", "latest_sprouted",
                    "latest_batch_ids", "evidence_quality", "threshold_pp", "rule_version",
                    "run_id", "computed_at")


# ----------------------------------------------------------------------------
# 5. Acceptance expectations per demo stage (used by 06_validate_results and local tests)
# ----------------------------------------------------------------------------
EXPECTED_STATUS = {
    1: {"V01": "FLAGGED", "V02": "OK", "V03": "INSUFFICIENT_DATA_LATEST_UNTESTED", "V04": "OK",
        "V05": "FLAGGED", "V06": "NO_DESCENDANTS"},
    2: {"V05": "OK"},                         # correction clears the flag; duplicates ignored
    3: {"V03": "FLAGGED"},                    # late edge event completes the deepest generation
    4: {"V30": None},                         # new variety not registered yet: absent, tests quarantined
    5: {"V30": "FLAGGED"},                    # registry sync + replay: new variety scored
}
