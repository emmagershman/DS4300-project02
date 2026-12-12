-- Q2: What rentals can I stay at that have a safety rating of X or above?
-- One row per active listing (is_active). Query it with: WHERE safety_rating >= X
SELECT listing_id,
       name,
       neighborhood,
       room_type,
       accommodates,
       price,
       price_is_imputed,          -- true = estimated price (neighborhood x room type median)
       is_available,
       review_scores_rating,
       safety_rating,
       listing_url
FROM listing_safety
WHERE is_active
