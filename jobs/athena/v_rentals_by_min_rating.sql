-- Q2 (summary): how many active rentals qualify at each minimum rating X.
-- One row per X (5 down to 1).
SELECT x AS min_safety_rating,
       SUM(CASE WHEN l.safety_rating >= x THEN 1 ELSE 0 END)                                  AS active_listings,
       SUM(CASE WHEN l.safety_rating >= x AND l.room_type = 'Entire home/apt' THEN 1 ELSE 0 END) AS entire_homes
FROM listing_safety l
CROSS JOIN (VALUES (5), (4), (3), (2), (1)) AS t(x)
WHERE l.is_active
GROUP BY x
