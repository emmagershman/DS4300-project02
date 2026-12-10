"""Step 4: clean the bronze (raw) files into typed silver Iceberg tables.

    docker exec -it spark-iceberg spark-submit /home/iceberg/jobs/bronze_to_silver.py

Reads the newest s3a://lake/raw/<dataset>/<date>/ folder of each dataset and
checks the row count against that folder's _manifest.json. It writes these tables
to the Glue database `silver`:

    silver.listings                        one row per Airbnb listing (typed, flattened price quote, imputed price, is_available, is_active, neighborhood_key)
    silver.listing_amenities               child: one row per (listing, amenity)      <- amenities JSON array
    silver.listing_price_line_items        child: one row per (listing, quote line)   <- price_quote_raw.quote.raw_price_line_items
    silver.crime_incidents                 one row per crime incident with coordinates (typed, neighborhood_key via point-in-polygon)
    silver.neighborhood_boundaries         one row per Analyze Boston neighborhood (properties flattened)
    silver.neighborhood_boundary_points    child: one row per polygon vertex           <- geometry.coordinates
    silver.airbnb_neighbourhoods           one row per Inside Airbnb neighbourhood
    silver.airbnb_neighbourhood_points     child: one row per polygon vertex
    silver.cleaning_log                    counts recorded by this job (rows read, cast failures, duplicates, ...)

Rerun-safe: every table is fully replaced on each run.
"""

import json
import os
import shutil
import sys
import tempfile

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = os.environ.get("PROJECT_ROOT", "/home/iceberg")
sys.path.insert(0, PROJECT_ROOT)
from src.transform.neighborhoods import (KEY_COL, assign_neighborhood, load_boundaries,  # noqa: E402
                                         neighborhood_key)

LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
RAW_ROOT = os.environ.get("RAW_ROOT", f"s3a://{LAKE_BUCKET}/raw")  # local test: a directory path
SILVER_DB = os.environ.get("SILVER_DB", "silver")
OUTPUT = os.environ.get("SILVER_OUTPUT", "iceberg")  # local test: "parquet:/some/dir"

# Price imputation (team decision): a missing price gets the median of listings in
# the same neighborhood x room_type; if that group has fewer than this many priced
# listings, the citywide room_type median is used instead (team decision Dec 9:
# a median of 2 or fewer prices just copies individual listings).
MIN_GROUP_FOR_MEDIAN = 3

# is_active (team decision Dec 10): open nights in the next year, OR reviewed in
# the 2 years before the Sept 20, 2026 scrape. "Never reviewed" counts as no reviews.
ACTIVE_REVIEW_SINCE = "2024-09-20"

LOG: list[tuple[str, str, int]] = []


def log(dataset: str, metric: str, value) -> None:
    value = int(value)
    LOG.append((dataset, metric, value))
    print(f"[silver] {dataset:<26} {metric:<44} {value:>9}", flush=True)


# --------------------------------------------------------------------------- IO

def _s3():
    import boto3
    from botocore.config import Config
    return boto3.client("s3", config=Config(s3={"addressing_style": "path"}))


def latest_raw(dataset: str) -> tuple[str, dict]:
    """Return (folder path Spark can read, manifest dict) for the newest load date of a dataset."""
    if RAW_ROOT.startswith("s3a://"):
        bucket, _, root = RAW_ROOT[len("s3a://"):].partition("/")
        prefix = f"{root}/{dataset}/"
        resp = _s3().list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter="/")
        dates = sorted(p["Prefix"][len(prefix):].strip("/") for p in resp.get("CommonPrefixes", []))
        if not dates:
            raise SystemExit(f"no raw data under s3://{bucket}/{prefix} - run extract-bronze first")
        key = f"{prefix}{dates[-1]}/_manifest.json"
        manifest = json.loads(_s3().get_object(Bucket=bucket, Key=key)["Body"].read())
        return f"s3a://{bucket}/{prefix}{dates[-1]}", manifest
    base = os.path.join(RAW_ROOT, dataset)
    folder = os.path.join(base, sorted(os.listdir(base))[-1])
    with open(os.path.join(folder, "_manifest.json")) as fh:
        return folder, json.load(fh)


def data_file(folder: str, manifest: dict) -> str:
    return f"{folder}/{manifest['files'][0]['s3_uri'].rsplit('/', 1)[-1]}"


def read_raw_csv(spark, dataset):
    folder, manifest = latest_raw(dataset)
    df = (spark.read
          .option("header", True)
          .option("multiLine", True)   # descriptions contain line breaks
          .option("quote", '"').option("escape", '"')
          .option("inferSchema", False)  # everything arrives as string; we type it explicitly below
          .option("mode", "FAILFAST")
          .csv(data_file(folder, manifest)))
    check_raw_count(dataset, df, manifest)
    return df


def read_raw_jsonl(spark, dataset):
    folder, manifest = latest_raw(dataset)
    path = data_file(folder, manifest)
    df = spark.read.text(path)  # one GeoJSON Feature per line; parsed with explicit schemas below
    check_raw_count(dataset, df, manifest)
    return df, path


def check_raw_count(dataset, df, manifest):
    n, expected = df.count(), manifest["row_counts"]["loaded_to_s3"]
    log(dataset, "rows read from bronze", n)
    if n != expected:
        raise SystemExit(f"{dataset}: read {n} rows but manifest says {expected}")


def write_table(spark, df: DataFrame, name: str, partition_by: str | None = None) -> None:
    n = df.count()
    if OUTPUT.startswith("parquet:"):  # local testing without a catalog
        df.write.mode("overwrite").parquet(os.path.join(OUTPUT[len("parquet:"):], name))
    else:
        full = f"{SILVER_DB}.{name}"
        writer = df.writeTo(full).using("iceberg").tableProperty("format-version", "2")
        if partition_by:
            writer = writer.partitionedBy(F.col(partition_by))
        try:
            writer.createOrReplace()
        except Exception as e:  # catalogs without atomic REPLACE: drop, then create
            print(f"[silver] createOrReplace failed for {full} ({type(e).__name__}); dropping and recreating")
            spark.sql(f"DROP TABLE IF EXISTS {full}")
            writer.create()
    log(name, "rows written to silver", n)


# ----------------------------------------------------------------- typing

def blank_to_null(c):
    c = F.trim(c)
    return F.when(c == "", None).otherwise(c)


CASTS = {
    "string": lambda c: c,
    "bigint": lambda c: c.cast("bigint"),
    "int": lambda c: c.cast("int"),
    "double": lambda c: c.cast("double"),
    "date": lambda c: F.to_date(c, "yyyy-MM-dd"),
    "timestamp": lambda c: F.to_timestamp(c, "yyyy-MM-dd HH:mm:ssX"),  # e.g. 2023-01-27 22:44:00+00
    "bool_tf": lambda c: F.when(c == "t", True).when(c == "f", False),
    "bool_01": lambda c: F.when(c == "1", True).when(c == "0", False),
    "money": lambda c: F.regexp_replace(c, r"[$,]", "").cast("decimal(10,2)"),  # "$1,234.50"
    "pct": lambda c: (F.regexp_replace(c, "%", "").cast("double") / 100),      # "95%" -> 0.95
}


def cast_expr(kind: str, c):
    if kind.startswith("decimal"):
        return c.cast(kind)
    return CASTS[kind](c)


def apply_types(df: DataFrame, spec: list[tuple[str, str, str]], dataset: str) -> DataFrame:
    """spec = [(source column, output column, kind)]. Blank strings become null first.

    Logs, per column, how many non-blank source values could not be converted
    (they become null). Raw columns missing from the spec are kept as strings.
    """
    known = {src for src, _, _ in spec}
    extra = [c for c in df.columns if c not in known]
    if extra:
        print(f"[silver] {dataset}: {len(extra)} column(s) not in spec, kept as string: {extra}")
        spec = spec + [(c, c.lower(), "string") for c in extra]

    typed = [cast_expr(kind, blank_to_null(F.col(f"`{src}`"))).alias(out) for src, out, kind in spec]
    raws = [blank_to_null(F.col(f"`{src}`")).alias(f"__raw_{out}") for src, out, kind in spec]
    both = df.select(*typed, *raws)

    checks = [F.sum(F.when(F.col(f"__raw_{out}").isNotNull() & F.col(out).isNull(), 1).otherwise(0)).alias(out)
              for _, out, kind in spec if kind != "string"]
    if checks:
        failures = both.agg(*checks).first().asDict()
        bad = {k: v for k, v in failures.items() if v}
        log(dataset, "values that failed type conversion", sum(bad.values()))
        for k, v in bad.items():
            print(f"[silver]   {dataset}.{k}: {v} value(s) could not be converted -> null")
    return both.select(*[out for _, out, _ in spec])


# --------------------------------------------------------------- listings

LISTING_SPEC = [(c, c, k) for c, k in [
    ("id", "bigint"), ("listing_url", "string"), ("scrape_id", "bigint"), ("last_scraped", "date"),
    ("source", "string"), ("name", "string"), ("description", "string"), ("neighborhood_overview", "string"),
    ("picture_url", "string"), ("host_id", "bigint"), ("host_url", "string"), ("host_profile_id", "bigint"),
    ("host_profile_url", "string"), ("host_name", "string"), ("host_since", "date"),
    ("hosts_time_as_user_years", "int"), ("hosts_time_as_user_months", "int"),
    ("hosts_time_as_host_years", "int"), ("hosts_time_as_host_months", "int"),
    ("host_location", "string"), ("host_about", "string"), ("host_response_time", "string"),
    ("host_response_rate", "pct"), ("host_acceptance_rate", "pct"), ("host_is_superhost", "bool_tf"),
    ("host_thumbnail_url", "string"), ("host_picture_url", "string"), ("host_neighbourhood", "string"),
    ("host_listings_count", "int"), ("host_total_listings_count", "int"), ("host_verifications", "string"),
    ("host_has_profile_pic", "bool_tf"), ("host_identity_verified", "bool_tf"), ("neighbourhood", "string"),
    ("neighbourhood_cleansed", "string"), ("neighbourhood_group_cleansed", "string"),
    ("latitude", "double"), ("longitude", "double"), ("property_type", "string"), ("room_type", "string"),
    ("accommodates", "int"), ("bathrooms", "double"), ("bathrooms_text", "string"), ("bedrooms", "int"),
    ("beds", "int"), ("amenities", "string"), ("price", "money"),
    ("price_quote_checkin_date", "date"), ("price_quote_checkout_date", "date"),
    ("price_quote_total_price", "decimal(12,2)"), ("price_quote_price_per_night", "decimal(12,2)"),
    ("price_quote_raw", "string"),
    ("minimum_nights", "int"), ("maximum_nights", "int"), ("minimum_minimum_nights", "int"),
    ("maximum_minimum_nights", "int"), ("minimum_maximum_nights", "int"), ("maximum_maximum_nights", "int"),
    ("minimum_nights_avg_ntm", "double"), ("maximum_nights_avg_ntm", "double"), ("calendar_updated", "string"),
    ("has_availability", "bool_tf"), ("availability_30", "int"), ("availability_60", "int"),
    ("availability_90", "int"), ("availability_365", "int"), ("calendar_last_scraped", "date"),
    ("number_of_reviews", "int"), ("number_of_reviews_ltm", "int"), ("number_of_reviews_l30d", "int"),
    ("availability_eoy", "int"), ("number_of_reviews_ly", "int"), ("estimated_occupancy_l365d", "int"),
    ("estimated_revenue_l365d", "bigint"), ("first_review", "date"), ("last_review", "date"),
    ("review_scores_rating", "double"), ("review_scores_accuracy", "double"),
    ("review_scores_cleanliness", "double"), ("review_scores_checkin", "double"),
    ("review_scores_communication", "double"), ("review_scores_location", "double"),
    ("review_scores_value", "double"), ("license", "string"), ("instant_bookable", "bool_tf"),
    ("calculated_host_listings_count", "int"), ("calculated_host_listings_count_entire_homes", "int"),
    ("calculated_host_listings_count_private_rooms", "int"),
    ("calculated_host_listings_count_shared_rooms", "int"), ("reviews_per_month", "double"),
]]

LINE_ITEM = T.StructType([
    T.StructField("amount", T.StringType()), T.StructField("item_type", T.StringType()),
    T.StructField("description", T.StringType()), T.StructField("price_string", T.StringType()),
])
QUOTE_SCHEMA = T.StructType([T.StructField("quote", T.StructType([
    T.StructField("currency", T.StringType()), T.StructField("total_price", T.StringType()),
    T.StructField("price_per_night", T.StringType()), T.StructField("discount_amount", T.StringType()),
    T.StructField("cleaning_fee", T.StringType()), T.StructField("service_fee", T.StringType()),
    T.StructField("taxes", T.StringType()), T.StructField("nightly_subtotal", T.StringType()),
    T.StructField("discounted_subtotal", T.StringType()), T.StructField("is_available", T.BooleanType()),
    T.StructField("is_monthly_priced", T.BooleanType()),
    T.StructField("requested_checkin_date", T.StringType()), T.StructField("requested_checkout_date", T.StringType()),
    T.StructField("raw_price_line_items", T.ArrayType(LINE_ITEM)),
]))])


def clean_listings(spark):
    raw = read_raw_csv(spark, "listings")
    df = apply_types(raw, LISTING_SPEC, "listings")

    # bathrooms is empty in this scrape; derive a number from bathrooms_text ("1.5 shared baths", "Half-bath").
    bt = F.lower(F.col("bathrooms_text"))
    df = (df
          .withColumn("bathrooms", F.coalesce(
              F.col("bathrooms"),
              F.when(bt.contains("half"), F.lit(0.5)),
              F.regexp_extract(bt, r"(\d+(\.\d+)?)", 1).cast("double")))
          .withColumn("bathrooms_shared", bt.contains("shared")))

    # Duplicates: a listing id should appear once. Keep the most recently scraped row.
    w = Window.partitionBy("id").orderBy(F.col("last_scraped").desc_nulls_last())
    before = df.count()
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    log("listings", "duplicate listing ids removed", before - df.count())

    # Nested JSON 1: amenities '["Wifi", "Kitchen", ...]' -> child table.
    df = df.withColumn("_amen", F.from_json("amenities", T.ArrayType(T.StringType())))
    amenities = (df.select(F.col("id").alias("listing_id"), F.posexplode_outer("_amen").alias("amenity_idx", "amenity"))
                 .where(F.col("amenity").isNotNull())
                 .withColumn("amenity", F.trim("amenity"))
                 .dropDuplicates(["listing_id", "amenity"]))

    # Nested JSON 2: price_quote_raw -> flattened quote_* columns + line-item child table.
    df = df.withColumn("_q", F.from_json("price_quote_raw", QUOTE_SCHEMA).getField("quote"))
    q = F.col("_q")
    line_items = (df.select(F.col("id").alias("listing_id"),
                            F.posexplode(q.getField("raw_price_line_items")).alias("line_no", "li"))
                  .select("listing_id", "line_no",
                          F.col("li.item_type").alias("item_type"),
                          F.col("li.description").alias("description"),
                          F.col("li.amount").cast("decimal(12,2)").alias("amount")))

    listings = (df
                .withColumn("amenities_count", F.size("_amen"))
                .withColumn("quote_currency", q.getField("currency"))
                .withColumn("quote_total_price", q.getField("total_price").cast("decimal(12,2)"))
                .withColumn("quote_price_per_night", q.getField("price_per_night").cast("decimal(12,2)"))
                .withColumn("quote_discount_amount", q.getField("discount_amount").cast("decimal(12,2)"))
                .withColumn("quote_cleaning_fee", q.getField("cleaning_fee").cast("decimal(12,2)"))
                .withColumn("quote_service_fee", q.getField("service_fee").cast("decimal(12,2)"))
                .withColumn("quote_taxes", q.getField("taxes").cast("decimal(12,2)"))
                .withColumn("quote_discounted_subtotal", q.getField("discounted_subtotal").cast("decimal(12,2)"))
                .withColumn("quote_is_available", q.getField("is_available"))
                .withColumn("quote_is_monthly_priced", q.getField("is_monthly_priced"))
                .withColumn(KEY_COL, neighborhood_key("neighbourhood_cleansed"))
                .drop("_amen", "_q", "amenities", "price_quote_raw"))  # nested blobs now live in columns/child tables

    listings = impute_price(listings)
    # Team decision: keep listings with no open nights, but flag them.
    # (has_availability is not used: it is 't' for nearly all of them.)
    listings = listings.withColumn("is_available", F.col("availability_365") > 0)
    log("listings", "listings with is_available = false", listings.where("NOT is_available").count())
    listings = listings.withColumn(
        "is_active",
        F.col("is_available") | F.coalesce(F.col("last_review") >= F.lit(ACTIVE_REVIEW_SINCE).cast("date"), F.lit(False)))
    log("listings", "listings with is_active = false", listings.where("NOT is_active").count())
    log("listings", "listings with null neighborhood_key", listings.where(F.col(KEY_COL).isNull()).count())
    write_table(spark, listings, "listings")
    write_table(spark, amenities, "listing_amenities")
    write_table(spark, line_items, "listing_price_line_items")



def impute_price(df: DataFrame) -> DataFrame:
    """Fill missing prices: median of same neighborhood x room_type, else citywide room_type median.

    Keeps the source value in price_original and marks filled rows with price_is_imputed.
    """
    group = (df.where(F.col("price").isNotNull())
               .groupBy(KEY_COL, "room_type")
               .agg(F.median("price").alias("_grp_median"), F.count("price").alias("_grp_n")))
    city = (df.where(F.col("price").isNotNull())
              .groupBy("room_type").agg(F.median("price").alias("_city_median")))
    out = (df.join(group, [KEY_COL, "room_type"], "left").join(city, "room_type", "left")
             .withColumn("price_original", F.col("price"))
             .withColumn("price_is_imputed", F.col("price").isNull())
             .withColumn("_fill", F.when(F.col("_grp_n") >= MIN_GROUP_FOR_MEDIAN, F.col("_grp_median"))
                                   .otherwise(F.col("_city_median")))
             .withColumn("price_imputation_source",
                         F.when(~F.col("price_is_imputed"), None)
                          .when(F.col("_grp_n") >= MIN_GROUP_FOR_MEDIAN, "neighborhood_x_room_type_median")
                          .otherwise("citywide_room_type_median"))
             .withColumn("price", F.coalesce("price", F.col("_fill")).cast("decimal(10,2)"))
             .drop("_grp_median", "_grp_n", "_city_median", "_fill"))
    log("listings", "listings with a real price", out.where("NOT price_is_imputed").count())
    log("listings", "prices imputed (neighborhood x room_type)",
        out.where(F.col("price_imputation_source") == "neighborhood_x_room_type_median").count())
    log("listings", "prices imputed (citywide room_type fallback)",
        out.where(F.col("price_imputation_source") == "citywide_room_type_median").count())
    log("listings", "listings still without a price", out.where(F.col("price").isNull()).count())
    return out


# ----------------------------------------------------------------- crimes

CRIME_SPEC = [
    # Codes stay strings: incident numbers keep leading zeros ("026033126"), and
    # reporting_area has non-numeric codes ("Extern", "OOJ").
    ("INCIDENT_NUMBER", "incident_number", "string"), ("OFFENSE_CODE", "offense_code", "int"),
    ("OFFENSE_CODE_GROUP", "offense_code_group", "string"), ("OFFENSE_DESCRIPTION", "offense_description", "string"),
    ("DISTRICT", "district", "string"), ("REPORTING_AREA", "reporting_area", "string"),
    ("SHOOTING", "shooting", "bool_01"), ("OCCURRED_ON_DATE", "occurred_on", "timestamp"),
    ("YEAR", "year", "int"), ("MONTH", "month", "int"), ("DAY_OF_WEEK", "day_of_week", "string"),
    ("HOUR", "hour", "int"), ("UCR_PART", "ucr_part", "string"), ("STREET", "street", "string"),
    ("Lat", "latitude", "double"), ("Long", "longitude", "double"), ("Location", "location", "string"),
]


def clean_crimes(spark, boundaries_path):
    raw = read_raw_csv(spark, "crime_incidents")
    df = apply_types(raw, CRIME_SPEC, "crime_incidents")
    df = df.withColumn("incident_number", F.upper("incident_number"))

    # Team decision: drop crimes with blank Lat/Long (6.8%). They cannot be placed
    # in a neighborhood (STREET crosses neighborhoods, DISTRICT is too coarse,
    # REPORTING_AREA 77 looks like a default for reports with no real address).
    before = df.count()
    df = df.where(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    log("crime_incidents", "rows dropped: missing coordinates", before - df.count())

    # Duplicates: one row per incident_number (team decision). Ties are broken
    # deterministically so a rerun keeps the same row.
    before = df.count()
    w = Window.partitionBy("incident_number").orderBy("occurred_on", "offense_code", "street")
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    log("crime_incidents", "duplicate incident_number rows removed", before - df.count())

    # Join key: the Analyze Boston neighborhood polygon that contains the point.
    # Points outside every polygon (harbor, city edge) keep a null key; they stay
    # in silver and are reported as join non-matches in Step 5.
    boundaries = load_boundaries(spark, boundaries_path)
    df = assign_neighborhood(df, boundaries, lat_col="latitude", lon_col="longitude")
    log("crime_incidents", "rows outside every neighborhood (null key)", df.where(F.col(KEY_COL).isNull()).count())
    write_table(spark, df, "crime_incidents", partition_by="year")


# ---------------------------------------------------------- neighborhoods

def explode_polygons(df: DataFrame, key: str) -> DataFrame:
    """geometry.coordinates (Polygon or MultiPolygon) -> one row per vertex.

    Polygons are wrapped as single-part MultiPolygons, so both have the shape
    array<polygon<ring<point[lon, lat]>>> and polygon_idx is always present.
    """
    ring = T.ArrayType(T.ArrayType(T.DoubleType()))
    poly = T.ArrayType(ring)
    multi = T.ArrayType(poly)
    coords = (F.when(F.col("geometry_type") == "Polygon", F.array(F.from_json("_coords", poly)))
              .otherwise(F.from_json("_coords", multi)))
    return (df.select(key, F.posexplode(coords).alias("polygon_idx", "_poly"))
              .select(key, "polygon_idx", F.posexplode("_poly").alias("ring_idx", "_ring"))
              .select(key, "polygon_idx", "ring_idx", F.posexplode("_ring").alias("point_idx", "_pt"))
              .select(key, "polygon_idx", "ring_idx", "point_idx",
                      F.col("_pt")[0].alias("longitude"), F.col("_pt")[1].alias("latitude")))


def parse_features(text_df: DataFrame, props: T.StructType) -> DataFrame:
    """One JSON line per Feature -> columns. coordinates stay a JSON string until explode_polygons."""
    schema = T.StructType([
        T.StructField("_id", T.LongType()), T.StructField("type", T.StringType()),
        T.StructField("properties", props),
        T.StructField("geometry", T.StructType([
            T.StructField("type", T.StringType()), T.StructField("coordinates", T.StringType())])),
    ])
    f = F.from_json("value", schema)
    return text_df.select(f.alias("f"), F.get_json_object("value", "$.geometry").alias("geometry_json")) \
                  .select("f._id", "f.properties.*", F.col("f.geometry.type").alias("geometry_type"),
                          F.col("f.geometry.coordinates").alias("_coords"), "geometry_json")


def dedupe_on_key(df, dataset):
    before = df.count()
    w = Window.partitionBy(KEY_COL).orderBy("_id")
    df = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    log(dataset, "duplicate neighborhood names removed", before - df.count())
    return df


def clean_boundaries(spark):
    text, path = read_raw_jsonl(spark, "neighborhood_boundaries")
    props = T.StructType([
        T.StructField("OBJECTID", T.LongType()), T.StructField("name", T.StringType()),
        T.StructField("acres", T.DoubleType()), T.StructField("neighborhood_id", T.StringType()),
        T.StructField("sqmiles", T.DoubleType()), T.StructField("Shape_Length", T.DoubleType()),
        T.StructField("Shape_Area", T.DoubleType()),
    ])  # shape_wkt is left out on purpose: it repeats geometry as text
    df = (parse_features(text, props)
          .withColumnRenamed("OBJECTID", "objectid").withColumnRenamed("Shape_Length", "shape_length")
          .withColumnRenamed("Shape_Area", "shape_area")
          .withColumn("name", F.trim("name"))
          .withColumn("neighborhood_id", F.trim("neighborhood_id"))
          .withColumn(KEY_COL, neighborhood_key("name")))
    df = dedupe_on_key(df, "neighborhood_boundaries")
    write_table(spark, explode_polygons(df, KEY_COL), "neighborhood_boundary_points")
    write_table(spark, df.drop("_coords").withColumnRenamed("_id", "source_feature_idx"), "neighborhood_boundaries")
    return path


def clean_airbnb_neighbourhoods(spark):
    text, _ = read_raw_jsonl(spark, "airbnb_neighbourhoods")
    props = T.StructType([T.StructField("neighbourhood", T.StringType()),
                          T.StructField("neighbourhood_group", T.StringType())])
    df = (parse_features(text, props)
          .withColumn("neighbourhood", F.trim("neighbourhood"))
          .withColumn(KEY_COL, neighborhood_key("neighbourhood")))
    df = dedupe_on_key(df, "airbnb_neighbourhoods")
    write_table(spark, explode_polygons(df, KEY_COL), "airbnb_neighbourhood_points")
    write_table(spark, df.drop("_coords").withColumnRenamed("_id", "source_feature_idx"), "airbnb_neighbourhoods")


# ------------------------------------------------------------------- main

def ship_src(spark):
    """Make `src.transform.neighborhoods` importable on the Python workers (UDFs, mapInPandas)."""
    tmp = tempfile.mkdtemp()
    shutil.copytree(os.path.join(PROJECT_ROOT, "src"), os.path.join(tmp, "src"),
                    ignore=shutil.ignore_patterns("__pycache__"))
    spark.sparkContext.addPyFile(shutil.make_archive(os.path.join(tmp, "src"), "zip", tmp, "src"))


def main():
    spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    ship_src(spark)
    if not OUTPUT.startswith("parquet:"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_DB}")

    boundaries_path = clean_boundaries(spark)
    clean_airbnb_neighbourhoods(spark)
    clean_listings(spark)
    clean_crimes(spark, boundaries_path)

    log_df = spark.createDataFrame(LOG, "dataset string, metric string, value bigint") \
                  .withColumn("logged_at", F.current_timestamp())
    write_table(spark, log_df, "cleaning_log")
    print("[silver] done", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
