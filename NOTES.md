# DS4300 Project 02 — Shared Notes

_Running notes for both partners. Last updated: 2026-12-10 (Step 4 run on Docker; code aligned with the Dec 9–10 decisions). Due: **Mon Dec 14, 11:59 pm EST** (no late submissions)._

## Status at a glance

| Step | Status | Where |
|---|---|---|
| 1. Plan | ✅ Done (initial pipeline plan below; analysis decisions in "Decisions for Steps 4–7") | this file |
| 2. Source systems | ✅ Done, run on Docker Dec 9 (all 4 counts OK) | `pipeline/seed_sources.py` |
| 3. Extract → bronze | ✅ Done, run on Docker Dec 9, incl. same-day rerun test | `pipeline/extract_to_bronze.py` |
| 4. Clean → silver Iceberg | ✅ Done, run on Docker Dec 10 with threshold 3 + `is_active` (Windows) | `jobs/bronze_to_silver.py`, `notebooks/Step4_read_raw.ipynb` |
| 5. Integrate → gold Iceberg | ✅ Done, run on Docker Dec 10 (same numbers as the local test) | `jobs/silver_to_gold.py` |
| 6. Validation + run everything on `docker compose up` | ✅ Done. Full `docker compose down -v` + `up --build` from scratch on Dec 12 (Windows): seed → extract → silver → gold → validate (29/29) → Jupyter, with no manual steps, in about 3.5 min after the containers start | `jobs/validate.py`, `init/02-run-spark-jobs.sh`, `Report/trace.md` |
| 7. Glue + Athena views | ⏳ | |
| Slide deck | ⏳ (waiting on the template) | |

## Step 1 — Plan

**Dataset pair:** #6, short-term rentals (Inside Airbnb Boston `listings.csv` + `neighbourhoods.geojson`).

**Extra datasets (both from Analyze Boston):**
- Crime Incident Reports (new system; our file covers 2023 – present). Join key: neighborhood, found by a point-in-polygon test on Lat/Long.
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

## Decisions for Steps 4–7 (Dec 9)

### Safety score (one per neighborhood)
- Score = distinct incidents (`INCIDENT_NUMBER`) assigned to the neighborhood ÷ `sqmiles`, over the whole 2023–present file.
  - Every row in this extract has a unique `INCIDENT_NUMBER`, so this equals the row count. Counting distinct incidents keeps it correct if a later extract has several offense rows per incident.
  - 2026 is partial, but every neighborhood gets the same window, so the comparison is fair.
  - Based on 294,133 incidents: 315,850 − 21,599 with no coordinates (dropped in silver) − 118 outside every polygon.
- No severity weighting. The report says the score measures frequency only.
- Normalization: log(incidents per sq mi) → min-max to 0–1 → fixed cutoffs to a 1–5 rating (5 = safest).
  - Min/max are taken over the 25 neighborhoods other than Harbor Islands, which is rated 5 (see Open items).
  - Cutoffs (final): 0–0.2 → 5, 0.2–0.4 → 4, 0.4–0.6 → 3, 0.6–0.8 → 2, 0.8–1.0 → 1.
  - Levels may hold different numbers of neighborhoods.
  - The log keeps tiny, busy areas from dominating min-max. Areas range from 0.02 sq mi (Leather District) and 0.04 (Bay Village) to 7.29 (Dorchester). Check the distribution after loading.
- Harbor Islands is included in the ranking.

### Crimes with no coordinates: drop in silver
- 21,599 rows (6.8%) have blank Lat/Long. `Location` is blank too, because it is just Lat/Long combined. None use 0 or -1 as placeholders.
- Drop them in Step 4 and record the count removed.
- Why not recover them:
  - `STREET` crosses neighborhoods, and `DISTRICT` is larger than a neighborhood.
  - `REPORTING_AREA` could place about 18.5k of them, but area 77 (Downtown) looks like a default for reports with no real address (5,308 with no coordinates vs 1,625 with them), which would distort Downtown's score.
- Caveat for the report: they are mostly non-place-specific offenses (Investigate person 2,297 · Sick assist 1,699 · Lost property 1,420). They are not spread evenly by district, though; A1 (downtown) accounts for 7,019.

### Price
- `price` is text like "$111.62", and 88 values contain commas. Silver strips `$` and `,` and casts to decimal(10,2).
- Room types: Entire home/apt 3,000 · Private room 1,278 · Hotel room 85 · Shared room 5. Keep `room_type` in gold tables and views so users can filter on it.
- **882 of 4,368 listings (20%) have no price.** By room type: Entire home/apt 609 · Private room 271 · Shared room 1 · Hotel room 1.
- **Imputation:**
  - Fill each missing price with the median price for the same neighborhood × room_type.
  - Fall back to the citywide room_type median when that group has fewer than 3 priced listings (6 listings).
  - Median rather than mean, because prices are skewed.
  - Grouping by neighborhood keeps the Q1 comparison intact.
- Add `price_is_imputed` (boolean) and keep `price_original` (nullable).
- Q1 medians use real prices only (`price_is_imputed = false`). Q2 views show the imputed price, labeled as an estimate.
- Record the imputed count in Steps 4 and 6.
- Shared room (5) and Hotel room (85) medians are thin. Show `listing_count` next to every median.

### Availability
- 483 listings have `availability_365 = 0` (no open nights in the next year as of the Sept 20, 2026 scrape). 447 of them have no price.
- It's a mix: some are dead, others booked up or paused. Last review:
  - Within 12 months: 151.
  - 1–2 years before: 43.
  - 2+ years before: 184.
  - Never reviewed: 105.
- Examples:
  - 496022, Private room in Jamaica Plain, no price, last review 2016. Its link was dead on Dec 9, 2026.
  - 578946346482183711, South End, $310, 19 reviews in the last 12 months (probably booked up).
- We did not check the listing links in bulk: automated requests to Airbnb aren't allowed, and a dead link today doesn't prove the listing was inactive on Sept 20.
- **Keep these listings** with `is_available = (availability_365 > 0)`. Don't use `has_availability`: it is `t` for nearly all of them.
- Q2 views include unavailable listings and show the flag; users can filter with `WHERE is_available`.
- **Also add `is_active`** (decided Dec 10) = `availability_365 > 0` OR `last_review >= 2024-09-20`.
  - So a listing is inactive when it has no open nights in the next year **and** no reviews since Sept 20, 2024 (2 years before the scrape). "Never reviewed" counts as no reviews.
  - 4,079 active · 289 inactive. All 289 inactive listings have no price, so they get an imputed price. Q1 is unaffected because it uses real prices only.
  - It is a guess from the data, not a confirmed status. Say so in the report.
  - Q2 views show every listing with both flags. Users filter with `WHERE is_active` (and/or `WHERE is_available`). Quote the Q2 answers on the slides with `WHERE is_active`.

### Joins
- Crimes → `neighborhood_key` via point-in-polygon.
- Listings LEFT JOIN the neighborhood safety table on `neighborhood_key`. Listings are the left table.
- Expected non-matches to document in Step 5:
  - Harbor Islands: on the right side, with no listings.
  - 118 crimes whose coordinates fall outside every polygon (harbor, city edge). Kept in silver with a null key.
- The 21,599 crimes with no coordinates are removed in Step 4, so they are a cleaning count, not a join non-match.

### Draft gold tables
- `gold.neighborhood_safety`: one row per neighborhood (26). Columns: incident_count, sqmiles, incidents_per_sqmi, log score, normalized score, safety_rating, listing_count, priced_listing_count, median_price (real prices only).
- `gold.neighborhood_price_by_room_type`: one row per neighborhood × room_type. Columns: listing_count, priced_listing_count, median_price (real prices only), safety_rating.
- `gold.listing_safety`: one row per listing (4,368). Columns: listing id, name, listing_url, room_type, price, price_is_imputed, availability_365, is_available, last_review, is_active, neighborhood, safety_rating.

### Stack notes for the slides
- Floci provides S3, Glue (with Iceberg REST), Athena (DuckDB sidecar), STS and RDS Postgres. MongoDB (`mongo:7`) is our own addition to the class stack.
- Buckets: `lake` (bronze/raw), `warehouse` (Iceberg), `athena-results`.
- Glue databases: `silver` and `gold` only, at `s3://warehouse/<layer>`. Bronze stays as raw files in `s3://lake/raw/` and is not a Glue database.

## How to run

```bash
docker compose up --build        # floci + mongo -> seed-sources -> extract-bronze -> spark-iceberg:
                                 #   bootstrap -> silver -> gold -> validate -> Jupyter (:8888)
docker logs seed-sources         # look for "[seed] done"
docker logs extract-bronze       # count table + "[extract] done"
docker logs -f spark-iceberg     # "[pipeline] ===== <job> =====" per job, then "[pipeline] done"
docker exec -it spark-iceberg aws s3 ls s3://lake/raw/ --recursive
docker exec -it spark-iceberg sh /opt/init/02-run-spark-jobs.sh   # rerun only the Spark jobs (~2 min)
docker compose down -v           # full reset
```

To start Jupyter without rerunning the Spark jobs: `RUN_PIPELINE=0 docker compose up` (Mac/Linux) or `$env:RUN_PIPELINE=0; docker compose up` (PowerShell; undo with `Remove-Item Env:RUN_PIPELINE`).

## Step 4 — Clean → silver (`jobs/bronze_to_silver.py`)

Run: `docker exec -it spark-iceberg spark-submit /home/iceberg/jobs/bronze_to_silver.py`

| Bullet | How |
|---|---|
| Read raw files in S3 with Spark | Finds the newest `raw/<dataset>/<date>/` folder and reads it through `s3a://` (CSV: `multiLine`, `escape='"'`, `inferSchema=False`; JSONL: `spark.read.text`). Checks that the row count equals the manifest. |
| Explicit types | `LISTING_SPEC` / `CRIME_SPEC` give every column a type (bigint, int, double, decimal, date, timestamp, boolean). "$1,234.50" → decimal, "95%" → 0.95, t/f and 0/1 → boolean, blank → null. Counts values that fail to convert. Codes stay strings: `incident_number` (keeps leading zeros like `026033126`) and `reporting_area` (has "Extern", "OOJ"). |
| Flatten nested JSON / explode arrays | GeoJSON `properties.*` → columns. `geometry.coordinates` → child tables `*_points` (one row per vertex; Polygons wrapped as MultiPolygons). `amenities` JSON array → `listing_amenities`. `price_quote_raw` → flattened `quote_*` columns plus child `listing_price_line_items`. |
| Normalize join keys | `neighborhood_key` = strip accents (NFKD) → trim/collapse spaces → lowercase → aliases (Longwood Medical Area → longwood). Crimes get their key by point-in-polygon against the boundaries. Leading zeros: not applicable to names. |
| Duplicates | Listings: dedupe on `id`, keeping the latest scrape (**0 removed**). Crimes: dedupe on `incident_number` (**0 removed**). Neighborhoods: dedupe on key (**0**). |
| Keep/drop (team decisions) | **Crimes with blank Lat/Long dropped: 21,599.** Missing prices **imputed**: neighborhood × room_type median (876), or the citywide room_type median when the group has fewer than 3 priced listings (6). Adds `price_is_imputed`, `price_original`, `price_imputation_source`. `is_available = availability_365 > 0` (483 false; kept). `is_active = is_available OR last_review >= 2024-09-20` (289 false; kept). |
| Iceberg tables | `writeTo(...).createOrReplace()` into Glue DB `silver`. Crimes are partitioned by `year`. Rerun-safe. |

Silver tables and local-test row counts:
| Table | Rows | One row = |
|---|---|---|
| silver.listings | 4,368 | a listing (3,486 real prices + 882 imputed; flags `is_available`, `is_active`) |
| silver.listing_amenities | 158,484 | a (listing, amenity) pair |
| silver.listing_price_line_items | 10,088 | a line of a listing's price quote |
| silver.crime_incidents | 294,251 | a crime incident with coordinates (315,850 − 21,599 dropped) |
| silver.neighborhood_boundaries | 26 | an Analyze Boston neighborhood |
| silver.neighborhood_boundary_points | 32,111 | a polygon vertex |
| silver.airbnb_neighbourhoods | 26 | an Inside Airbnb neighbourhood |
| silver.airbnb_neighbourhood_points | 32,295 | a polygon vertex |
| silver.cleaning_log | 27 | one metric this job recorded (for the report / Step 6) |

Crimes with coordinates but outside every neighborhood polygon (harbor, city edge): **118**. They are kept with a null key and reported as join non-matches in Step 5. An earlier version also used a rough lat/long box, which wrongly removed about 21 valid harbor-area points; the box is gone and the polygons alone decide now. All 25 listing neighborhoods appear among the crime neighborhoods.

Setup changes made for Step 4: `spark/spark-defaults.conf` adds `-Dio.netty.tryReflectionSetAccessible=true`, which Java 17 + Arrow need for the point-in-polygon step. `neighborhood_key` now strips accents through a UDF. Both scripts use path-style S3 addressing, which Floci needs.

**Silver neighborhoods (decided):** the two boundary files stay as separate tables, `silver.neighborhood_boundaries` (Analyze Boston, used for point-in-polygon and `sqmiles`) and `silver.airbnb_neighbourhoods` (Inside Airbnb), each with a `*_points` child table. Both carry `neighborhood_key`.

## Step 5 — Integrate → gold (`jobs/silver_to_gold.py`)

Run: `docker exec -it spark-iceberg spark-submit /home/iceberg/jobs/silver_to_gold.py`

All inputs decided (see "Decisions for Steps 4–7"). Joins, on `neighborhood_key`:
1. `silver.listings` ↔ `silver.airbnb_neighbourhoods` (by name): every listing should find its Airbnb neighbourhood. Expected non-match: none on the listing side; Harbor Islands on the right (no listings).
2. `silver.airbnb_neighbourhoods` ↔ `silver.neighborhood_boundaries` (by name): links the Airbnb map to the Analyze Boston map. Expected: 26 ↔ 26 with the Longwood alias.
3. `silver.crime_incidents` → `silver.neighborhood_boundaries` (key from point-in-polygon in Step 4): 118 crimes with a null key are the non-matches.

Safety rating: incidents per sq mi → log → min-max over the 25 neighborhoods other than Harbor Islands → bands 0.2 wide (5 = safest); Harbor Islands = 5. Expected bands: 5: 4 + Harbor Islands · 4: 7 · 3: 3 · 2: 6 · 1: 5.

Gold tables: `neighborhood_safety` (26), `neighborhood_price_by_room_type`, `listing_safety` (4,368) — columns as in "Draft gold tables". Medians use real prices only and show `listing_count`. Non-match counts go to a `gold.join_report` table for the slides.


**Local test results (Dec 10, full data):**

| Join | Left rows | Unmatched (left) | Unmatched (right) | Why |
|---|---|---|---|---|
| listings → airbnb_neighbourhoods | 4,368 | 0 | 1 key: Harbor Islands | Harbor Islands has no listings |
| airbnb_neighbourhoods ↔ neighborhood_boundaries | 26 | 0 | 0 | same 26 names after normalizing (Longwood alias) |
| crime_incidents → neighborhood_boundaries | 294,251 | 118 (null key) | 0 | coordinates outside every polygon (harbor, city edge) |

| Gold table | Rows | One row = |
|---|---|---|
| gold.neighborhood_safety | 26 | a neighborhood: incidents, sq mi, incidents/sq mi, normalized score, safety rating, listing counts, median real price |
| gold.neighborhood_price_by_room_type | 59 | a neighborhood × room type: listing counts, median real price, safety rating |
| gold.listing_safety | 4,368 | an Airbnb listing with price (+ imputed flag), `is_available`, `is_active`, neighborhood, safety rating |
| gold.join_report | 3 | one join: rows each side, matched, unmatched, explanation |

Incidents counted: 294,133 (= 294,251 − 118). Every listing gets a rating. Bands: 5: Harbor Islands, Hyde Park, Roslindale, South Boston Waterfront, West Roxbury · 4: Allston, Brighton, Charlestown, East Boston, Jamaica Plain, Longwood, Mattapan · 3: Fenway, Mission Hill, South Boston · 2: Bay Village, Beacon Hill, Chinatown, Dorchester, North End, Roxbury · 1: Back Bay, Downtown, Leather District, South End, West End.

**First look at Q1 (real prices only, all room types):** median price by rating 1: $309.50 (816 listings) · 2: $199.50 (1,137) · 3: $287.02 (407) · 4: $233.00 (841) · 5: $201.26 (285). There's no simple "safer = pricier" pattern: the least safe band (1) is the most expensive, likely because it is downtown/tourist areas, where both incidents and prices are high. Break down by room type in Step 7 before drawing conclusions.

## Step 6 — Validation + full pipeline on `docker compose up`

Run on its own: `docker exec -it spark-iceberg spark-submit /home/iceberg/jobs/validate.py`. It also runs automatically after gold.

| Bullet | How |
|---|---|
| Compare row counts raw → clean → curated | `jobs/validate.py` reads each dataset's newest `_manifest.json` (source + bronze counts), `silver.cleaning_log` and `gold.join_report`. It checks that every difference between stages equals a count an earlier job recorded. |
| Join keys not null, unique where expected | Same job. Gold `neighborhood_safety` key not null + unique, `price_by_room_type` (key, room_type) unique, `listing_safety` `listing_id` not null + unique, its `neighborhood_key`, `safety_rating` and `price` not null. Also the silver keys the joins rely on. |
| By-hand trace of three records | `Report/trace.md`: listings 989163 (real price), 496022 (imputed, inactive) and 1034984412653027516 (Longwood alias), followed from Postgres → bronze CSV → `silver.listings` → `gold.listing_safety`, with the rating math checked by hand. |
| Whole pipeline on `docker compose up` | `spark-iceberg` runs `init/01-bootstrap-lake.sh`, then `init/02-run-spark-jobs.sh` (silver → gold → validate, each with `spark-submit`), then Jupyter. If a job fails, the container stops before Jupyter. `RUN_PIPELINE=0` skips the jobs. |

Results go to `gold.validation_report` (one row per check); the job exits 1 if any check fails. **Dec 10 run on Docker: 29/29 passed.**

| Dataset | Source system | Bronze | Silver | Gold | Differences |
|---|---|---|---|---|---|
| listings | 4,368 | 4,368 | 4,368 | 4,368 (`listing_safety`) | none: 0 duplicate ids; 882 missing prices imputed, not dropped |
| crime_incidents | 315,850 | 315,850 | 294,251 | 294,133 incidents counted in `neighborhood_safety` | −21,599 blank Lat/Long (silver); 0 duplicates; −118 outside every polygon (kept in silver with a null key) |
| airbnb_neighbourhoods | 26 | 26 | 26 | 26 linked in `neighborhood_safety` | none |
| neighborhood_boundaries | 26 | 26 | 26 | 26 (`neighborhood_safety`) | none; Harbor Islands kept (no listings, rated 5) |

Runner time on Docker: about 2 min when rerun in a warm container (silver 69 s, gold 31 s, validate 26 s); about 3.5 min on a fresh `docker compose up` (silver 104 s, gold 57 s, validate 48 s).

## Open items / decisions to make

- [ ] **Data availability for graders.** We need to host `data/` somewhere (Google Drive / OneDrive link in README) or add a one-time download script that caches to `./data`.
- [ ] **Data files are still tracked in git** (deferred until the project is done, but must happen **before making the Gradescope zip**).
  - `.gitignore` excludes them, but all four were committed earlier (`ce41586`, `fe36648`), including the 58 MB crime CSV.
  - Fix: `git rm --cached data/*`, commit, then build the zip with `git archive -o project02.zip HEAD` so history isn't included.
- [x] ~~Safety rating scaling~~ (decided Dec 9):
  - Harbor Islands (16 incidents/sq mi) is left out of the min/max and gets a 5. Otherwise plain min-max puts 25 of 26 neighborhoods at 1 or 2.
  - Keep the even 0.2 cutoffs. On the log scale each band's upper limit is about 1.7× its lower limit, so each step down in rating ≈ 1.7× more incidents per sq mi. Band limits: ~3,070 / ~5,290 / ~9,120 / ~15,720 incidents per sq mi.
  - Result: 5: 4 + Harbor Islands · 4: 7 · 3: 3 · 2: 6 · 1: 5. Chinatown (0.797) sits just under the 2/1 line.
- [x] ~~Imputation group size~~ (decided Dec 9): a neighborhood × room_type group with fewer than 3 priced listings falls back to the citywide room_type median.
  - Affects 6 listings in 5 groups: Chinatown Private room (0 priced, 2 missing), Allston Hotel room (0, 1), North End Private room (2, 1), Longwood Private room (2, 1), West Roxbury Shared room (2, 1).
  - Reason: a median of 2 or fewer prices is just copying individual listings. The other 43 groups with missing prices have 3+ priced listings (41 of them have 10+).
- [x] ~~Step 6 runner~~ (Dec 10): `init/02-run-spark-jobs.sh`, chained in `spark-iceberg`'s command.
- [ ] **Step 7 hook:** add the Athena-views job to the list in `init/02-run-spark-jobs.sh`, after `validate.py`.
- [x] ~~Full test from scratch~~ (Dec 12): `docker compose down -v` + `docker compose up --build` ran the whole pipeline; `[pipeline] done`, then Jupyter. The `TypeError ... 'proxies'` traceback in the Jupyter start-up log is a harmless JupyterLab extension-manager warning (httpx version), not our code.
- [x] ~~Run `docker compose up --build` on a real machine~~ (Dec 9, Mac: Steps 2–4 all OK).
- [x] ~~Define "safety rating"~~: incidents per sq mi → log → min-max → 1–5 (see "Decisions for Steps 4–7").
- [x] ~~Which crime years~~: the whole 2023–present file.
- [x] ~~Activity flag~~: `is_active` = has open nights OR reviewed since 2024-09-20 (see Availability).

**Housekeeping:**
- [ ] `Report/stages.md` was rewritten on Dec 10 for the current plan (it described the old zoning-districts idea). Waiting on yungchi's review.
- [x] ~~Fix the `load_boundaries()` docstring path~~ (done Dec 10).
- [ ] `src/transform/__pycache__/*.pyc` is committed. It's ignored now but still tracked.
