## Initial Pipeline Configuration

**Datasets:** Inside Airbnb Boston `listings.csv` and `neighbourhoods.geojson` (pair #6), plus two Analyze Boston datasets: Crime Incident Reports (2023 – present) and Boston Neighborhood Boundaries.

**Business questions:**
1. How does a neighborhood's safety affect the prices of Airbnbs there?
2. What rentals can I stay at that have a safety rating of X or above?

### Environment

- The whole pipeline runs in Docker from one `docker compose up`, including setting up and loading the source systems.
- Floci emulates AWS: S3, Glue (Iceberg REST catalog), Athena (DuckDB sidecar), STS and RDS Postgres. MongoDB (`mongo:7`) is added as a second source system.
- Spark 3.5 with Iceberg runs in the `spark-iceberg` container. Each step is a standalone Spark app run with `spark-submit`.
- Startup order: Floci + MongoDB → seed source systems → extract to bronze → Spark jobs. Each step waits for the one before it to finish.
- S3 buckets: `lake` (raw files), `warehouse` (Iceberg tables), `athena-results`. Glue databases: `silver` and `gold`.

### 1. Source Systems

| Input file | Source system | Object | Baseline count |
|---|---|---|---|
| `listings.csv` | Postgres (RDS `boston-db`, db `boston`) | table `listings` | 4,368 rows |
| `crime_incident_reports.csv` | Postgres | table `crime_incidents` | 315,850 rows |
| `neighbourhoods.geojson` | MongoDB `boston_geo` | collection `airbnb_neighbourhoods` | 26 documents |
| `boston_neighborhood_boundaries.json` | MongoDB `boston_geo` | collection `neighborhood_boundaries` | 26 documents |

- **CSVs → Postgres.** They are flat tables with a fixed schema, and Postgres is the relational source we used in the class lab. All columns are loaded as text and typed later in silver. A read-only `etluser` does the extract.
- **GeoJSON → MongoDB**, one document per feature. Each feature is a nested document, and MongoDB stores GeoJSON natively. Flattening it into Postgres would transform the data before loading, which goes against ELT.
- Seeding is safe to rerun. A table or collection that already matches its baseline count is skipped; otherwise it is reloaded.

### 2. Bronze Layer — Raw Data in S3

- Raw extracts go to `s3://lake/raw/<dataset>/<YYYY-MM-DD>/`. Postgres tables become CSV and MongoDB collections become JSON Lines, with no transformation.
- Each dataset gets a `_manifest.json` with the source system, original file, extract start/finish times, file name, size, checksum and row counts.
- The job re-reads each file from S3 and fails if its row count doesn't match the source and the baseline.
- Running twice on the same day deletes and rewrites that day's folder, so nothing is duplicated. Earlier dates are never touched.

### 3. Silver Layer — Cleaned Iceberg Tables

- Spark reads the latest raw files and sets an explicit type for every column. For example:
  - Listings: `price` "$1,234.00" → decimal; percentages → double; `t`/`f` → boolean; dates → date.
  - Crimes: `OCCURRED_ON_DATE` → timestamp; Lat/Long → double.
- **GeoJSON:** `properties` are flattened into columns. Polygon coordinates are exploded into a child table with one row per point.
- **Join key:** `neighborhood_key`, made by trimming, collapsing whitespace, lowercasing and removing accents. One alias: "Longwood Medical Area" → "Longwood".
- **Crimes with no coordinates are dropped:** 21,599 rows (6.8%) have blank Lat/Long and can't be placed in a neighborhood.
- **Duplicates:** listings are checked on `id` and crimes on `INCIDENT_NUMBER`. The counts removed are recorded.
- **Missing prices:** 882 listings (20%) have no price.
  - Each is filled with the median price for its neighborhood × room type.
  - If that group has fewer than 3 priced listings, the citywide median for the room type is used instead.
  - Filled prices are flagged with `price_is_imputed`.
- **Listing flags:**
  - `is_available`: the listing has open nights in the next 365 days.
  - `is_active`: the listing is available, or has been reviewed since Sept 20, 2024.
- **Join key for crimes:** each crime gets its `neighborhood_key` from a point-in-polygon test of its Lat/Long against the Analyze Boston boundary polygons. 118 crimes fall outside every polygon and keep a null key.
- Iceberg tables in `silver`: `listings` (+ child tables `listing_amenities`, `listing_price_line_items`), `crime_incidents`, `neighborhood_boundaries` and `airbnb_neighbourhoods` (each + a `*_points` polygon child table), and `cleaning_log` (every count recorded by the job).

### 4. Gold Layer — Integrated Tables

- **Joins on `neighborhood_key`:** listings ↔ Airbnb neighbourhoods (by name), Airbnb neighbourhoods ↔ Analyze Boston boundaries (by name), and crimes → boundaries (key assigned by point-in-polygon in silver).
- **Safety rating (1–5, 5 = safest):**
  - Incidents per square mile for each neighborhood, over 2023 – present.
  - Take the log, then scale to 0–1 (min-max).
  - Cut into five equal bands of 0.2. Each step down in rating means about 1.7× more incidents per square mile.
  - Harbor Islands (almost no incidents) is left out of the scaling and rated 5.
  - The rating measures how often crimes happen, not how serious they are.
- **Listings LEFT JOIN neighborhood safety** on `neighborhood_key`, with listings on the left.
- Rows that don't join are counted and explained: Harbor Islands has no listings, and some crimes fall outside every neighborhood polygon.
- Curated Iceberg tables in `gold`:

| Table | One row represents |
|---|---|
| `neighborhood_safety` | A neighborhood: incident count, area, incidents per sq mi, safety rating, listing count, median nightly price |
| `neighborhood_price_by_room_type` | A neighborhood × room type: listing count, median nightly price, safety rating |
| `listing_safety` | An Airbnb listing: room type, price (with imputed flag), availability and activity flags, neighborhood, safety rating |

- Median prices use real prices only, so imputed values don't affect the answer to Q1.

### 5. Glue and Athena — Business Questions

- The `silver` and `gold` Iceberg tables are registered in the Glue Data Catalog.
- At least three Athena views:
  - **Q1:** median nightly price by safety rating, overall and by room type.
  - **Q1:** each neighborhood's safety rating next to its median price and listing count.
  - **Q2:** listings with their safety rating, filtered with `WHERE safety_rating >= X`. Users can add `is_active`, `is_available` or `room_type` filters.
