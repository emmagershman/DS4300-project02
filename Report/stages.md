## Initial Pipeline Configuration

We will use Docker Compose to start the source databases and run the ELT pipeline.

### 1. Source Databases

| Input file | Source database | Why we chose it |
|---|---|---|
| `data/listings.csv` | PostgreSQL, `listings` table | The CSV has a tabular structure with one row per Airbnb listing. |
| `data/neighbourhoods.geojson` | MongoDB, `neighbourhoods` collection | Each neighborhood feature can be stored as a document with its polygon geometry. |
| `data/boston_zoning_districts.json` | MongoDB, `zoning_districts` collection | Each zoning district feature can be stored as a document with its polygon geometry and district attributes. |

### 2. Bronze Layer — Raw Data in S3

Export the data from PostgreSQL and MongoDB to `raw/<dataset>/<date_loaded>/`
in S3 without transforming it. Record the source, extraction time, filenames,
and row or document counts for each export. Re-running the load on the same day
should avoid creating duplicate data.

### 3. Silver Layer — Cleaned Iceberg Tables

Use Spark to read the raw exports, set column types, convert listed nightly
prices to numbers, and validate listing coordinates and polygon geometries.
Check for duplicate records and save each cleaned dataset as an Iceberg table.

### 4. Gold Layer — Integrated Tables

Use a spatial join to assign each listing to a neighborhood and zoning district
based on its latitude and longitude. Record listings with zero or multiple matches.
Calculate the area where each neighborhood and zoning district overlap so we can
compare listing density per square mile. Save the integrated results as Iceberg tables.

### 5. Glue and Athena — Business Questions

Register the curated tables in the AWS Glue Data Catalog. Create three Athena
views or saved queries for entire-home listing density, median nightly price by
district and guest capacity, and the listing counts behind those comparisons.