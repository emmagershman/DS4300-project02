# DS4300 Project 02 — Shared Notes

_Running notes for both partners. Last updated: 2026-12-09. Due: **Mon Dec 14, 11:59 pm EST** (no late submissions)._

## Status at a glance

| Step | Status | Where |
|---|---|---|
| 1. Plan | ✅ Done (initial pipeline plan below) | this file |
| 2. Source systems | ✅ Code written + tested locally (needs a real `docker compose up` check) | `pipeline/seed_sources.py` |
| 3. Extract → bronze | ✅ Code written + tested locally (needs a real `docker compose up` check) | `pipeline/extract_to_bronze.py` |
| 4. Clean → silver Iceberg | ⏳ Next. Join-key helper is ready | `src/transform/neighborhoods.py` |
| 5. Integrate → gold Iceberg | ⏳ | |
| 6. Validation + run everything on `docker compose up` | ⏳ | |
| 7. Glue + Athena views | ⏳ | |
| Slide deck | ⏳ (waiting on the template) | |

## Step 1 — Plan

**Dataset pair:** #6, short-term rentals (Inside Airbnb Boston `listings.csv` + `neighbourhoods.geojson`).

**Extra datasets (both from Analyze Boston):**
- Crime Incident Reports (Aug 2015 – to date, new system). Join key: neighborhood, found by a point-in-polygon test on Lat/Long.
- Boston Neighborhood Boundaries. Join key: `name`. These polygons are used to place each crime in a neighborhood.

**Business questions:**
1. How does a neighborhood's safety affect Airbnb prices there?
2. Which rentals can I stay at that have a safety rating of X or above?

**Pipeline configuration (initial plan):**
- Sources: RDS Postgres on Floci holds the CSVs. MongoDB holds the GeoJSON.
- Bronze: raw files go to `s3://lake/raw/<dataset>/<date>/`, each with a `_manifest.json`.
- Silver: Spark builds typed, cleaned Iceberg tables in Glue database `silver`.
- Gold: curated Iceberg tables in Glue database `gold`.
- Serving: Athena views on top of gold.

## Step 2 — Source systems (decisions to put on the slides)

| Dataset | Source system | Object | Baseline count |
|---|---|---|---|
| listings.csv | RDS PostgreSQL (Floci) `boston-db` / db `boston` | table `listings` | 4,368 rows (the file has 7,710 *lines* because descriptions contain newlines) |
| crime_incident_reports.csv | RDS PostgreSQL | table `crime_incidents` | 315,850 rows (2023: 78,065 · 2024: 79,145 · 2025: 81,215 · 2026: 77,425) |
| neighbourhoods.geojson | MongoDB `boston_geo` | collection `airbnb_neighbourhoods` | 26 docs |
| boston_neighborhood_boundaries.json | MongoDB | collection `neighborhood_boundaries` | 26 docs |

**Why Postgres for the CSVs:** the data is flat and tabular with a fixed schema, which is the relational use case. It is also the source system the class lab used (RDS on Floci, read over JDBC/COPY).

**Why MongoDB for the GeoJSON:** each Feature is a nested, self-contained document (properties plus nested coordinate arrays). That is the document model from Lecture 10, and Mongo stores GeoJSON natively. Flattening it into Postgres would mean transforming the data before load, which ELT avoids.

Other design choices:
- **All Postgres columns are TEXT.** The source holds values exactly as published ("$120.00", "95%", "t"/"f", "+00" timestamps). Typing happens in Step 4, so a bad value can't block the load.
- **One Mongo document per Feature.** `_id` is the feature's position in the file, so a reload can't create duplicates.
- **Least privilege:** the extract job connects as the read-only `etluser` (same pattern as the lab).
- **Idempotent seed:** if a table or collection already has the baseline count, it is skipped. Otherwise it is dropped and reloaded.

## Step 3 — Bronze extract

- Layout: `s3://lake/raw/<dataset>/<YYYY-MM-DD>/<dataset>.csv|.jsonl` plus `_manifest.json`.
- **Postgres → CSV** via `COPY ... TO STDOUT CSV HEADER`. It is lossless: NULL and "" stay distinct, and in the local test the listings CSV came out byte-for-byte the same size as the original.
- **Mongo → JSON Lines**, one feature per line. Spark can split the file, and the GeoJSON is kept intact.
- **Manifest fields:** source system, original file, load date, extract start/finish (UTC), S3 URI, bytes, sha256, row count, and baseline vs source vs S3 counts with a `match` flag. A local copy is also written to `./manifests/` for the slides.
- **Count check:** the extracted file is re-read from S3 and its rows counted. The job exits 1 if that count doesn't equal both the source count and the baseline.
- **Same-day rerun safety:** today's prefix is deleted first, then rewritten with fixed file names. Running twice leaves one copy. Earlier dates are never touched.
- Local test (Postgres 16 + moto S3 + mongomock): seed ×2 and extract ×2 gave all counts OK and 2 objects per prefix.

## How to run

```bash
docker compose up --build        # floci + mongo -> seed-sources -> extract-bronze -> spark-iceberg (Jupyter :8888)
docker logs seed-sources         # look for "[seed] done"
docker logs extract-bronze       # count table + "[extract] done"
docker exec -it spark-iceberg aws s3 ls s3://lake/raw/ --recursive
docker compose down -v           # full reset
```

## Next: Step 4 plan (silver)

Write `jobs/bronze_to_silver.py` and run it with `spark-submit` inside spark-iceberg:
- Read the CSVs with `spark.read.option("header",True).option("multiLine",True).option("escape",'"').csv("s3a://lake/raw/listings/<date>/")`. Use the newest date folder, or read it from the manifest.
- Read the JSONL with `spark.read.json(...)`. Flatten `properties.*` into columns. Explode `geometry.coordinates` into a child table (e.g. `silver.neighborhood_boundary_polygons`: name, polygon_idx, ring_idx, point_idx, lon, lat).
- Explicit types, for example: listings `price` → strip `$` and `,` then decimal(10,2); `host_response_rate` "95%" → double; `t`/`f` → boolean; dates → date. Crime `OCCURRED_ON_DATE` → timestamp, `Lat`/`Long` → double, with 0 or -1 treated as null.
- Join keys: `with_neighborhood_key(listings, "neighbourhood_cleansed")` and `assign_neighborhood(crimes, boundaries)` from `src/transform/neighborhoods.py`. The helper already handles trim, case, accents, and the Longwood Medical Area → Longwood alias.
- Duplicates: dedupe listings on `id` and crimes on the full row. Crime `INCIDENT_NUMBER` is unique in this extract, but in general one incident can have several offense rows, so it is safer to dedupe on the full row. Record the counts removed.
- Write `silver.listings`, `silver.crime_incidents`, `silver.neighborhoods` (+ child tables) as Iceberg.

## Open items / decisions to make

- [ ] **Data availability for graders.** Large files are now git-ignored (assignment rule). We need to host `data/` somewhere (Google Drive / OneDrive link in README) or add a one-time download script that caches to `./data`.
- [ ] Define "safety rating" for Q2. Options: crimes per 1,000 residents (needs population), crimes per sq mi (`sqmiles` is in the boundaries file), or a percentile rank 1–10 across neighborhoods. Decide whether to count all offenses or only violent/serious ones.
- [ ] Which crime years to use. 2023–2026 YTD is in the extract; 2026 is partial.
- [ ] Run `docker compose up --build` on a real machine to confirm Floci RDS + Mongo work end to end.
