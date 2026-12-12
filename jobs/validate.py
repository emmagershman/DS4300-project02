"""Step 6: validate the pipeline end to end (raw -> silver -> gold).

    docker exec -it spark-iceberg spark-submit /home/iceberg/jobs/validate.py

1. Row counts by stage. For each dataset: the count in the source system and in
   bronze (both from the _manifest.json written by extract_to_bronze.py), in
   silver, and in gold. Every difference between two stages must be explained by
   a count the earlier job recorded (silver.cleaning_log, gold.join_report);
   otherwise the check fails.
2. Join keys. Keys in the curated tables are not null, and unique where one row
   per key is expected.

Results go to gold.validation_report (one row per check) and are printed. The job
exits 1 if any check fails, so `docker compose up` stops on a bad pipeline run.
Read-only for every other table; rerun-safe (the report is replaced).
"""

import json
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

KEY = "neighborhood_key"
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
SILVER_DB = os.environ.get("SILVER_DB", "silver")
GOLD_DB = os.environ.get("GOLD_DB", "gold")
DATASETS = ["listings", "crime_incidents", "airbnb_neighbourhoods", "neighborhood_boundaries"]

RESULTS: list[dict] = []


def check(section: str, name: str, expected, actual, explanation: str = "") -> bool:
    ok = expected == actual
    RESULTS.append(dict(section=section, check_name=name, expected=str(expected), actual=str(actual),
                        passed=ok, explanation=explanation))
    print(f"[validate] {'PASS' if ok else 'FAIL'}  {section:<14} {name:<62} expected {str(expected):>9}  "
          f"actual {str(actual):>9}", flush=True)
    return ok


# --------------------------------------------------------------- inputs

def manifests() -> dict[str, dict]:
    """Newest _manifest.json per dataset from s3://lake/raw/<dataset>/<date>/."""
    import boto3
    from botocore.config import Config
    s3 = boto3.client("s3", config=Config(s3={"addressing_style": "path"}))
    out = {}
    for ds in DATASETS:
        prefix = f"raw/{ds}/"
        resp = s3.list_objects_v2(Bucket=LAKE_BUCKET, Prefix=prefix, Delimiter="/")
        dates = sorted(p["Prefix"][len(prefix):].strip("/") for p in resp.get("CommonPrefixes", []))
        if not dates:
            raise SystemExit(f"no bronze data under s3://{LAKE_BUCKET}/{prefix}")
        body = s3.get_object(Bucket=LAKE_BUCKET, Key=f"{prefix}{dates[-1]}/_manifest.json")["Body"].read()
        out[ds] = json.loads(body)
    return out


def logged(cleaning_log: dict, dataset: str, metric: str) -> int:
    """A count recorded by bronze_to_silver.py; fails loudly if the metric is missing."""
    try:
        return cleaning_log[(dataset, metric)]
    except KeyError:
        raise SystemExit(f"silver.cleaning_log has no metric {dataset!r} / {metric!r}") from None


# ---------------------------------------------------------- row counts

def check_counts(spark: SparkSession, t: dict[str, DataFrame]) -> None:
    man = manifests()
    log = {(r["dataset"], r["metric"]): r["value"] for r in t["silver.cleaning_log"].collect()}
    joins = {r["join_name"]: r for r in t["gold.join_report"].collect()}
    n = {name: df.count() for name, df in t.items()}

    # Source system -> bronze: extract_to_bronze.py recorded both counts in the manifest.
    for ds in DATASETS:
        rc = man[ds]["row_counts"]
        check("source->bronze", f"{ds}: rows in bronze = rows in source system",
              rc["source_at_extract"], rc["loaded_to_s3"],
              f"{man[ds]['source_system']}; extracted {man[ds]['load_date']}, no transformation")

    # Bronze -> silver.
    raw = {ds: man[ds]["row_counts"]["loaded_to_s3"] for ds in DATASETS}
    dup_listings = logged(log, "listings", "duplicate listing ids removed")
    check("bronze->silver", "listings: silver = bronze - duplicate ids",
          raw["listings"] - dup_listings, n["silver.listings"],
          f"{dup_listings} duplicate listing ids removed; missing prices are imputed, not dropped")

    no_coords = logged(log, "crime_incidents", "rows dropped: missing coordinates")
    dup_crimes = logged(log, "crime_incidents", "duplicate incident_number rows removed")
    check("bronze->silver", "crime_incidents: silver = bronze - no coordinates - duplicates",
          raw["crime_incidents"] - no_coords - dup_crimes, n["silver.crime_incidents"],
          f"{no_coords} crimes with blank Lat/Long dropped (team decision); {dup_crimes} duplicate incident numbers")

    for ds in ["airbnb_neighbourhoods", "neighborhood_boundaries"]:
        dups = logged(log, ds, "duplicate neighborhood names removed")
        check("bronze->silver", f"{ds}: silver = bronze - duplicate names",
              raw[ds] - dups, n[f"silver.{ds}"], f"{dups} duplicate neighborhood names removed")

    # Silver -> gold.
    check("silver->gold", "listing_safety: one gold row per silver listing",
          n["silver.listings"], n["gold.listing_safety"], "listings are the left side of every join, so none are lost")
    listings_in_nbhd = t["gold.neighborhood_safety"].agg(F.sum("listing_count")).first()[0]
    check("silver->gold", "neighborhood_safety: listing_count adds up to silver listings",
          n["silver.listings"], listings_in_nbhd, "every listing is counted in exactly one neighborhood")
    listings_in_room = t["gold.neighborhood_price_by_room_type"].agg(F.sum("listing_count")).first()[0]
    check("silver->gold", "price_by_room_type: listing_count adds up to silver listings",
          n["silver.listings"], listings_in_room, "every listing is counted in exactly one neighborhood x room type")

    outside = joins["crimes_to_boundaries"]["left_rows_null_key"]
    incidents = t["gold.neighborhood_safety"].agg(F.sum("incident_count")).first()[0]
    check("silver->gold", "neighborhood_safety: incident_count adds up to silver crimes - outside polygons",
          n["silver.crime_incidents"] - outside, incidents,
          f"{outside} crimes have coordinates outside every neighborhood polygon (harbor, city edge) "
          "and are kept in silver with a null key (gold.join_report)")
    check("silver->gold", "neighborhood_safety: one gold row per silver boundary",
          n["silver.neighborhood_boundaries"], n["gold.neighborhood_safety"],
          "Harbor Islands has no listings but is kept (rated 5)")
    matched_abnb = t["gold.neighborhood_safety"].where(F.col("airbnb_neighbourhood").isNotNull()).count()
    check("silver->gold", "neighborhood_safety: every Airbnb neighbourhood is linked",
          n["silver.airbnb_neighbourhoods"], matched_abnb, "same 26 names on both maps after normalizing")


# ---------------------------------------------------------------- keys

def nulls(df: DataFrame, *cols) -> int:
    cond = None
    for c in cols:
        cond = F.col(c).isNull() if cond is None else (cond | F.col(c).isNull())
    return df.where(cond).count()


def dupes(df: DataFrame, *cols) -> int:
    return df.count() - df.select(*cols).distinct().count()


def check_keys(t: dict[str, DataFrame]) -> None:
    ns, room, ls = t["gold.neighborhood_safety"], t["gold.neighborhood_price_by_room_type"], t["gold.listing_safety"]

    check("keys", "gold.neighborhood_safety: neighborhood_key not null", 0, nulls(ns, KEY))
    check("keys", "gold.neighborhood_safety: neighborhood_key unique", 0, dupes(ns, KEY), "one row per neighborhood")
    check("keys", "gold.neighborhood_safety: safety_rating not null", 0, nulls(ns, "safety_rating"))
    check("keys", "gold.neighborhood_safety: safety_rating between 1 and 5", 0,
          ns.where(~F.col("safety_rating").between(1, 5)).count())

    check("keys", "gold.price_by_room_type: neighborhood_key, room_type not null", 0, nulls(room, KEY, "room_type"))
    check("keys", "gold.price_by_room_type: (neighborhood_key, room_type) unique", 0, dupes(room, KEY, "room_type"),
          "one row per neighborhood x room type")

    check("keys", "gold.listing_safety: listing_id not null", 0, nulls(ls, "listing_id"))
    check("keys", "gold.listing_safety: listing_id unique", 0, dupes(ls, "listing_id"), "one row per listing")
    check("keys", "gold.listing_safety: neighborhood_key not null", 0, nulls(ls, KEY),
          "many listings share a neighborhood, so this key is not unique here")
    check("keys", "gold.listing_safety: safety_rating not null", 0, nulls(ls, "safety_rating"),
          "every listing joined to a rated neighborhood")
    check("keys", "gold.listing_safety: price not null", 0, nulls(ls, "price"),
          "missing prices were imputed in silver (flag price_is_imputed)")

    # Upstream keys the gold joins rely on.
    check("keys", "silver.listings: id unique", 0, dupes(t["silver.listings"], "id"))
    check("keys", "silver.crime_incidents: incident_number unique", 0,
          dupes(t["silver.crime_incidents"], "incident_number"), "we count incidents, so one row each")
    check("keys", "silver.neighborhood_boundaries: neighborhood_key unique", 0,
          dupes(t["silver.neighborhood_boundaries"], KEY))
    check("keys", "silver.airbnb_neighbourhoods: neighborhood_key unique", 0,
          dupes(t["silver.airbnb_neighbourhoods"], KEY))


# ---------------------------------------------------------------- main

def main():
    spark = SparkSession.builder.appName("validate").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    names = [f"{SILVER_DB}.{x}" for x in ["listings", "crime_incidents", "airbnb_neighbourhoods",
                                         "neighborhood_boundaries", "cleaning_log"]] + \
            [f"{GOLD_DB}.{x}" for x in ["neighborhood_safety", "neighborhood_price_by_room_type",
                                       "listing_safety", "join_report"]]
    t = {name.replace(f"{SILVER_DB}.", "silver.").replace(f"{GOLD_DB}.", "gold."): spark.table(name).cache()
         for name in names}

    check_counts(spark, t)
    check_keys(t)

    report = spark.createDataFrame(RESULTS).select("section", "check_name", "expected", "actual", "passed",
                                                   "explanation") \
                  .withColumn("checked_at", F.current_timestamp())
    full = f"{GOLD_DB}.validation_report"
    writer = report.writeTo(full).using("iceberg").tableProperty("format-version", "2")
    try:
        writer.createOrReplace()
    except Exception as e:  # catalogs without atomic REPLACE
        print(f"[validate] createOrReplace failed for {full} ({type(e).__name__}); dropping and recreating")
        spark.sql(f"DROP TABLE IF EXISTS {full}")
        writer.create()

    failed = [r for r in RESULTS if not r["passed"]]
    print(f"[validate] {len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed; report in {full}", flush=True)
    spark.stop()
    if failed:
        print("[validate] FAILED: " + "; ".join(r["check_name"] for r in failed), flush=True)
        sys.exit(1)
    print("[validate] done", flush=True)


if __name__ == "__main__":
    main()
