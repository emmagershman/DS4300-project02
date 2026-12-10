"""Step 5: integrate the silver tables into curated gold Iceberg tables.

    docker exec -it spark-iceberg spark-submit /home/iceberg/jobs/silver_to_gold.py

Joins (all on neighborhood_key, built in Step 4):
    1. silver.listings              LEFT JOIN silver.airbnb_neighbourhoods     (by name)
    2. silver.airbnb_neighbourhoods FULL JOIN silver.neighborhood_boundaries   (by name)
    3. silver.crime_incidents       -> silver.neighborhood_boundaries          (key from point-in-polygon)

Gold tables (Glue database `gold`):
    gold.neighborhood_safety              one row per neighborhood (26): incidents, area, density, safety rating,
                                          listing counts, median real nightly price
    gold.neighborhood_price_by_room_type  one row per neighborhood x room type: listing counts, median real price,
                                          safety rating
    gold.listing_safety                   one row per Airbnb listing (4,368): price (+ imputed flag), flags,
                                          neighborhood, safety rating
    gold.join_report                      one row per join: rows on each side, matched, unmatched, and why

Safety rating (team decision, Dec 9):
    incidents per sq mi -> natural log -> min-max to 0..1 over every neighborhood except Harbor Islands
    -> bands 0.2 wide: [0,0.2) 5, [0.2,0.4) 4, [0.4,0.6) 3, [0.6,0.8) 2, [0.8,1] 1  (5 = safest).
    Harbor Islands (16 incidents/sq mi, no listings) is left out of the scaling and rated 5.
    It measures how often incidents happen, not how serious they are.

Medians use real prices only (price_is_imputed = false), so imputed values never affect Q1.
Rerun-safe: every gold table is fully replaced.
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

KEY = "neighborhood_key"
SILVER_DB = os.environ.get("SILVER_DB", "silver")
GOLD_DB = os.environ.get("GOLD_DB", "gold")
SILVER_INPUT = os.environ.get("SILVER_INPUT", "iceberg")  # local test: "parquet:/dir"
GOLD_OUTPUT = os.environ.get("GOLD_OUTPUT", "iceberg")    # local test: "parquet:/dir"

EXCLUDED_FROM_SCALING = ["harbor islands"]  # outlier with almost no incidents; rated 5
BAND_EDGES = [(0.2, 5), (0.4, 4), (0.6, 3), (0.8, 2)]  # normalized score below edge -> rating; else 1


def read_silver(spark, name: str) -> DataFrame:
    if SILVER_INPUT.startswith("parquet:"):
        return spark.read.parquet(os.path.join(SILVER_INPUT[len("parquet:"):], name))
    return spark.table(f"{SILVER_DB}.{name}")


def write_gold(spark, df: DataFrame, name: str) -> None:
    n = df.count()
    if GOLD_OUTPUT.startswith("parquet:"):
        df.write.mode("overwrite").parquet(os.path.join(GOLD_OUTPUT[len("parquet:"):], name))
    else:
        full = f"{GOLD_DB}.{name}"
        writer = df.writeTo(full).using("iceberg").tableProperty("format-version", "2")
        try:
            writer.createOrReplace()
        except Exception as e:  # catalogs without atomic REPLACE
            print(f"[gold] createOrReplace failed for {full} ({type(e).__name__}); dropping and recreating")
            spark.sql(f"DROP TABLE IF EXISTS {full}")
            writer.create()
    print(f"[gold] {name:<34} rows written {n:>8}", flush=True)


# ------------------------------------------------------------------ joins

JOIN_ROWS = []


def report_join(name, left_name, right_name, left: DataFrame, right: DataFrame, how_left, reason):
    """Count matched / unmatched keys on both sides of a join on neighborhood_key."""
    lk = left.select(KEY).distinct()
    rk = right.select(KEY).where(F.col(KEY).isNotNull()).distinct()
    left_rows = left.count()
    left_null = left.where(F.col(KEY).isNull()).count()
    left_unmatched = left.join(rk, KEY, "left_anti").count()  # includes null keys
    right_unmatched_keys = [r[0] for r in rk.join(lk.where(F.col(KEY).isNotNull()), KEY, "left_anti").collect()]
    row = dict(join_name=name, left_table=left_name, right_table=right_name, join_type=how_left,
               left_rows=left_rows, right_rows=right.count(),
               left_rows_matched=left_rows - left_unmatched, left_rows_unmatched=left_unmatched,
               left_rows_null_key=left_null,
               right_keys_unmatched=len(right_unmatched_keys),
               right_unmatched_examples=", ".join(sorted(right_unmatched_keys)[:10]),
               explanation=reason)
    JOIN_ROWS.append(row)
    print(f"[gold] join {name}: {left_name} {left_rows} rows ({left_unmatched} unmatched, {left_null} null key) | "
          f"{right_name} {row['right_rows']} rows ({len(right_unmatched_keys)} keys unmatched: "
          f"{row['right_unmatched_examples'] or '-'})", flush=True)


# ------------------------------------------------------------------ main

def main():
    spark = SparkSession.builder.appName("silver-to-gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if not GOLD_OUTPUT.startswith("parquet:"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {GOLD_DB}")

    listings = read_silver(spark, "listings")
    crimes = read_silver(spark, "crime_incidents")
    bounds = read_silver(spark, "neighborhood_boundaries").select(
        KEY, F.col("name").alias("neighborhood"), "sqmiles", "acres", "neighborhood_id")
    abnb = read_silver(spark, "airbnb_neighbourhoods").select(
        KEY, F.col("neighbourhood").alias("airbnb_neighbourhood"))

    # ---- Join 1: listings -> Airbnb neighbourhoods (by name)
    report_join("listings_to_airbnb_neighbourhoods", "silver.listings", "silver.airbnb_neighbourhoods",
                listings, abnb, "LEFT",
                "Every listing's neighbourhood_cleansed exists in the Inside Airbnb map. The unmatched "
                "neighbourhood (Harbor Islands) simply has no listings.")

    # ---- Join 2: Airbnb neighbourhoods <-> Analyze Boston boundaries (by name)
    report_join("airbnb_neighbourhoods_to_boundaries", "silver.airbnb_neighbourhoods",
                "silver.neighborhood_boundaries", abnb, bounds, "FULL",
                "Both maps use the same 26 neighborhood names once normalized; 'Longwood Medical Area' "
                "matches 'Longwood' through the alias in neighborhood_key.")

    # ---- Join 3: crimes -> boundaries (key assigned by point-in-polygon in Step 4)
    report_join("crimes_to_boundaries", "silver.crime_incidents", "silver.neighborhood_boundaries",
                crimes, bounds, "LEFT",
                "Crimes whose coordinates fall outside every neighborhood polygon (harbor, city edge) have a "
                "null key. The 21,599 crimes with no coordinates were already dropped in Step 4.")

    # ---- Safety rating per neighborhood
    incidents = (crimes.where(F.col(KEY).isNotNull())
                       .groupBy(KEY).agg(F.countDistinct("incident_number").alias("incident_count")))
    safety = (bounds.join(abnb, KEY, "left")
                    .join(incidents, KEY, "left")
                    .fillna({"incident_count": 0})
                    .withColumn("incidents_per_sqmi", F.col("incident_count") / F.col("sqmiles"))
                    .withColumn("log_incidents_per_sqmi", F.log(F.greatest(F.col("incidents_per_sqmi"), F.lit(1.0))))
                    .withColumn("excluded_from_scaling", F.col(KEY).isin(EXCLUDED_FROM_SCALING)))
    mm = safety.where(~F.col("excluded_from_scaling")).agg(
        F.min("log_incidents_per_sqmi").alias("lo"), F.max("log_incidents_per_sqmi").alias("hi")).first()
    norm = F.least(F.greatest((F.col("log_incidents_per_sqmi") - F.lit(mm["lo"])) / F.lit(mm["hi"] - mm["lo"]),
                              F.lit(0.0)), F.lit(1.0))
    rating = F.lit(1)
    for edge, value in reversed(BAND_EDGES):
        rating = F.when(F.col("normalized_score") < edge, value).otherwise(rating)
    safety = (safety
              .withColumn("normalized_score", F.when(F.col("excluded_from_scaling"), None).otherwise(norm))
              .withColumn("safety_rating", F.when(F.col("excluded_from_scaling"), 5).otherwise(rating)))

    # ---- Listing stats per neighborhood (medians: real prices only)
    real = F.col("price_is_imputed") == F.lit(False)
    lst_stats = listings.groupBy(KEY).agg(
        F.count("*").alias("listing_count"),
        F.sum(F.col("is_active").cast("int")).alias("active_listing_count"),
        F.sum(real.cast("int")).alias("priced_listing_count"),
        F.median(F.when(real, F.col("price"))).cast("decimal(10,2)").alias("median_price"))
    neighborhood_safety = (safety.join(lst_stats, KEY, "left")
                                 .fillna({"listing_count": 0, "active_listing_count": 0, "priced_listing_count": 0})
                                 .select(KEY, "neighborhood", "airbnb_neighbourhood", "sqmiles", "incident_count",
                                         F.round("incidents_per_sqmi", 1).alias("incidents_per_sqmi"),
                                         F.round("log_incidents_per_sqmi", 4).alias("log_incidents_per_sqmi"),
                                         F.round("normalized_score", 4).alias("normalized_score"),
                                         "excluded_from_scaling", "safety_rating",
                                         "listing_count", "active_listing_count", "priced_listing_count",
                                         "median_price")
                                 .orderBy("safety_rating", "incidents_per_sqmi"))

    rating_cols = neighborhood_safety.select(KEY, "neighborhood", "safety_rating", "incidents_per_sqmi")

    price_by_room = (listings.groupBy(KEY, "room_type").agg(
                         F.count("*").alias("listing_count"),
                         F.sum(F.col("is_active").cast("int")).alias("active_listing_count"),
                         F.sum(real.cast("int")).alias("priced_listing_count"),
                         F.median(F.when(real, F.col("price"))).cast("decimal(10,2)").alias("median_price"))
                     .join(rating_cols, KEY, "left")
                     .select(KEY, "neighborhood", "room_type", "safety_rating", "incidents_per_sqmi",
                             "listing_count", "active_listing_count", "priced_listing_count", "median_price")
                     .orderBy("neighborhood", "room_type"))

    listing_safety = (listings.join(rating_cols, KEY, "left")   # listings are the left table
                              .select(F.col("id").alias("listing_id"), "name", "listing_url",
                                      "neighborhood", KEY, "room_type", "property_type", "accommodates",
                                      "bedrooms", "price", "price_is_imputed", "price_imputation_source",
                                      "availability_365", "is_available", "last_review", "is_active",
                                      "number_of_reviews", "review_scores_rating", "latitude", "longitude",
                                      "safety_rating", "incidents_per_sqmi"))
    missing = listing_safety.where(F.col("safety_rating").isNull()).count()
    print(f"[gold] listings without a safety rating: {missing}", flush=True)

    write_gold(spark, neighborhood_safety, "neighborhood_safety")
    write_gold(spark, price_by_room, "neighborhood_price_by_room_type")
    write_gold(spark, listing_safety, "listing_safety")
    write_gold(spark, spark.createDataFrame(JOIN_ROWS).select(*JOIN_ROWS[0].keys()), "join_report")

    print("[gold] safety rating bands:", flush=True)
    for r in (neighborhood_safety.groupBy("safety_rating")
                                 .agg(F.count("*").alias("n"), F.sort_array(F.collect_list("neighborhood")).alias("names"))
                                 .orderBy(F.desc("safety_rating")).collect()):
        print(f"[gold]   {r['safety_rating']}: {r['n']:>2}  {', '.join(r['names'])}", flush=True)
    print("[gold] done", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
