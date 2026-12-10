"""Neighborhood assignment and join-key normalization for Boston datasets.

Crime incident reports carry only Lat/Long, while Airbnb listings carry a
neighborhood name (``neighbourhood_cleansed``). This module:

* assigns each crime to a Boston neighborhood with a point-in-polygon spatial
  join against ``boston_neighborhood_boundaries.json``, and
* builds a normalized ``neighborhood_key`` column for both datasets so that they
  can be joined on it.

Requires on the Spark driver and executors: shapely>=2, pandas, pyarrow.

Example::

    from src.transform.neighborhoods import (
        load_boundaries, assign_neighborhood, with_neighborhood_key)

    boundaries = load_boundaries(spark, "s3a://lake/raw/neighborhood_boundaries/<date>/neighborhood_boundaries.jsonl")
    crimes = assign_neighborhood(crimes, boundaries, lat_col="Lat", lon_col="Long")
    listings = with_neighborhood_key(listings, "neighbourhood_cleansed")
    # crimes now has `neighborhood_key` (null where coordinates are missing or
    # fall outside every neighborhood) -> join to listings on `neighborhood_key`.
"""

from __future__ import annotations

import json
import unicodedata
from typing import Iterator

import numpy as np
import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

KEY_COL = "neighborhood_key"

# Names that differ between sources, mapped (after normalization) to the
# boundary file's normalized name.
#   listings.neighbourhood_cleansed "Longwood Medical Area" -> boundary "Longwood"
NEIGHBORHOOD_ALIASES: dict[str, str] = {
    "longwood medical area": "longwood",
}


def normalize_name(name: str | None) -> str | None:
    """Python version of the key normalization: strip accents, collapse whitespace, lowercase, apply aliases."""
    if name is None:
        return None
    s = unicodedata.normalize("NFKD", name)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = " ".join(s.split()).lower()
    if not s:
        return None
    return NEIGHBORHOOD_ALIASES.get(s, s)


_normalize_udf = F.udf(normalize_name, T.StringType())


def neighborhood_key(col: Column | str) -> Column:
    """Spark column version of :func:`normalize_name`: strip accents (e.g. "Rōxbury" -> "roxbury"),
    collapse/trim whitespace, lowercase, empty -> null, then apply NEIGHBORHOOD_ALIASES.

    Uses a Python UDF because Spark has no built-in accent stripping; the inputs
    are small (one name per listing / neighborhood), so the cost is negligible.
    Neighborhood names have no numeric part, so there are no leading zeros to restore.
    """
    return _normalize_udf(F.col(col) if isinstance(col, str) else col)


def with_neighborhood_key(df: DataFrame, name_col: str) -> DataFrame:
    """Add ``neighborhood_key`` derived from an existing neighborhood-name column."""
    return df.withColumn(KEY_COL, neighborhood_key(name_col))


def load_boundaries(spark: SparkSession, path: str, name_prop: str = "name") -> list[tuple[str, bytes]]:
    """Read neighborhood boundaries (local path or s3a://) into (normalized name, WKB) pairs.

    Accepts the bronze JSON Lines file (one GeoJSON Feature per line, as written
    by pipeline/extract_to_bronze.py) or a whole GeoJSON FeatureCollection.
    """
    from shapely import to_wkb
    from shapely.geometry import shape

    text = spark.read.text(path, wholetext=True).first()[0]
    stripped = text.lstrip()
    if stripped.startswith("{") and '"FeatureCollection"' in stripped[:200]:
        features = json.loads(text)["features"]
    else:
        features = [json.loads(line) for line in text.splitlines() if line.strip()]
    out = []
    for feat in features:
        geom = shape(feat["geometry"])
        if not geom.is_valid:
            geom = geom.buffer(0)
        out.append((normalize_name(feat["properties"][name_prop]), to_wkb(geom)))
    return out


def assign_neighborhood(
    df: DataFrame,
    boundaries: list[tuple[str, bytes]],
    lat_col: str = "Lat",
    lon_col: str = "Long",
    out_col: str = KEY_COL,
) -> DataFrame:
    """Add ``out_col`` with the normalized name of the neighborhood containing each (lon, lat) point.

    Rows with missing/unparseable coordinates, or points outside every
    neighborhood (e.g. 0/-1 placeholders, harbor, outside city limits), get null.
    A point exactly on a shared border is assigned to one of the bordering neighborhoods.
    """
    names = np.array([n for n, _ in boundaries], dtype=object)
    wkbs = [w for _, w in boundaries]
    schema = T.StructType(
        [f for f in df.schema.fields if f.name != out_col] + [T.StructField(out_col, T.StringType(), True)]
    )

    def _assign(batches: Iterator[pd.DataFrame]) -> Iterator[pd.DataFrame]:
        import shapely

        tree = shapely.STRtree(shapely.from_wkb(wkbs))
        for pdf in batches:
            lat = pd.to_numeric(pdf[lat_col], errors="coerce").to_numpy(dtype=float)
            lon = pd.to_numeric(pdf[lon_col], errors="coerce").to_numpy(dtype=float)
            result = np.full(len(pdf), None, dtype=object)
            idx = np.flatnonzero(~np.isnan(lat) & ~np.isnan(lon))
            if len(idx):
                pts = shapely.points(lon[idx], lat[idx])
                pt_i, poly_i = tree.query(pts, predicate="intersects")
                result[idx[pt_i]] = names[poly_i]
            pdf = pdf.drop(columns=[out_col], errors="ignore")
            pdf[out_col] = result
            yield pdf

    return df.mapInPandas(_assign, schema)
