-- Q1 (fair comparison): median real price by safety rating within each room type.
-- One row per safety rating x room type (Entire home/apt and Private room).
SELECT safety_rating,
       room_type,
       COUNT(*)            AS listings_with_real_price,
       ROUND({MEDIAN}, 2)  AS median_price
FROM listing_safety
WHERE NOT price_is_imputed
  AND room_type IN ('Entire home/apt', 'Private room')
GROUP BY safety_rating, room_type
