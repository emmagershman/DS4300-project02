## Step 6 — By-hand trace of three records

Three Airbnb listings followed from the source system to the curated gold table, from the Dec 10, 2026 run on Docker/Floci. Each one exercises a different part of the pipeline:

| Listing | Why it was picked |
|---|---|
| **989163**, "The Dalton - The Upton Boston, South End" | An ordinary listing with a real price, in the least safe band |
| **496022**, "Private Floor, Private Bath, City Location" | No price in the source (imputed in silver), and inactive |
| **1034984412653027516**, Longwood Medical Area | Its neighborhood name differs between the two maps and only joins through the alias |

### 1. Source system: RDS Postgres `boston.public.listings`

Every column is stored as text, exactly as published.

| id | neighbourhood_cleansed | room_type | price | availability_365 | last_review |
|---|---|---|---|---|---|
| 989163 | South End | Entire home/apt | `$370.50` | `245` | `2026-09-06` |
| 496022 | Jamaica Plain | Private room | *(null)* | `0` | `2016-06-26` |
| 1034984412653027516 | Longwood Medical Area | Entire home/apt | `$600.30` | `270` | `2024-02-17` |

### 2. Bronze: `s3://lake/raw/listings/2026-12-10/listings.csv`

Extracted with `COPY ... TO STDOUT CSV HEADER`, with no transformation. The three rows are identical to the source: price is still the text `$370.50` / null / `$600.30`. The manifest records 4,368 rows in the source and 4,368 in S3.

### 3. Silver: `silver.listings` (Iceberg)

| id | neighborhood_key | price_original | price | price_is_imputed | price_imputation_source | is_available | is_active |
|---|---|---|---|---|---|---|---|
| 989163 | `south end` | 370.50 | 370.50 | false | – | true | true |
| 496022 | `jamaica plain` | *(null)* | **126.00** | **true** | neighborhood_x_room_type_median | **false** | **false** |
| 1034984412653027516 | **`longwood`** | 600.30 | 600.30 | false | – | true | true |

What changed and why:
- **Types:** `id` → bigint; `price` "$370.50" → decimal(10,2) 370.50; `availability_365` → int; `last_review` → date.
- **Join key:**
  - "South End" → `south end` (lowercased).
  - "Longwood Medical Area" → `longwood` through the alias in `src/transform/neighborhoods.py`. Without the alias, it would not match the boundary named "Longwood".
- **496022 price imputed:** its group (Jamaica Plain × Private room) has 37 listings with a real price, which is more than the minimum of 3, so it gets that group's median: **$126.00**.
- **496022 flags:**
  - `is_available` = false, because `availability_365` = 0.
  - `is_active` = false, because it is not available and its last review (2016-06-26) is before 2024-09-20.

### 4. Gold: `gold.neighborhood_safety` → `gold.listing_safety`

Each listing's neighborhood rating, computed from silver crimes:

| neighborhood | incidents | sq mi | incidents / sq mi | ln | normalized | rating |
|---|---|---|---|---|---|---|
| South End | 19,288 | 0.74 | 26,064.9 | 10.1683 | 0.986 | **1** |
| Jamaica Plain | 16,988 | 3.94 | 4,311.7 | 8.3691 | 0.325 | **4** |
| Longwood | 1,409 | 0.29 | 4,858.6 | 8.4885 | 0.369 | **4** |

Checked by hand:
- **Scaling range:** min ln = 7.4838 (West Roxbury) and max ln = 10.2066 (Downtown), over the 25 neighborhoods other than Harbor Islands.
- **South End:** (10.1683 − 7.4838) / (10.2066 − 7.4838) = 0.986, which is ≥ 0.8, so the rating is **1**.
- **Jamaica Plain:** (8.3691 − 7.4838) / 2.7228 = 0.325, which falls in [0.2, 0.4), so the rating is **4**.
- **Longwood:** (8.4885 − 7.4838) / 2.7228 = 0.369, which falls in [0.2, 0.4), so the rating is **4**.

Final rows in `gold.listing_safety` (listings LEFT JOIN `neighborhood_safety` on `neighborhood_key`):

| listing_id | neighborhood | room_type | price | price_is_imputed | is_available | is_active | safety_rating |
|---|---|---|---|---|---|---|---|
| 989163 | South End | Entire home/apt | 370.50 | false | true | true | 1 |
| 496022 | Jamaica Plain | Private room | 126.00 | true | false | false | 4 |
| 1034984412653027516 | Longwood | Entire home/apt | 600.30 | false | true | true | 4 |

What each listing shows:
- **989163:** a real price passes through unchanged.
- **496022:** it stays in gold with an estimated price and both flags false. A Q2 query with `WHERE is_active` leaves it out.
- **1034984412653027516:** it gets Longwood's rating because of the alias.

The imputed $126 for 496022 is not counted in Jamaica Plain's `median_price` ($235.00), which uses real prices only.
