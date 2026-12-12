-- Q1: How does a neighborhood's safety affect Airbnb prices?
-- One row per safety rating (5 = safest). Real prices only (imputed prices excluded).
SELECT safety_rating,
       COUNT(DISTINCT neighborhood)                                                     AS neighborhoods,
       COUNT(*)                                                                          AS listings_with_real_price,
       ROUND({MEDIAN}, 2)                                                                AS median_price,
       ROUND(AVG(price), 2)                                                              AS avg_price,
       ROUND(AVG(incidents_per_sqmi), 0)                                                 AS avg_incidents_per_sqmi,
       ROUND(100.0 * SUM(CASE WHEN room_type = 'Entire home/apt' THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_entire_home
FROM listing_safety
WHERE NOT price_is_imputed
GROUP BY safety_rating
