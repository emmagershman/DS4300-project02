-- Q1 (per neighborhood): each neighborhood's incident density, safety rating and median real price.
-- One row per neighborhood (26). Harbor Islands has no listings, so its price is empty.
SELECT neighborhood,
       safety_rating,
       incident_count,
       sqmiles,
       incidents_per_sqmi,
       listing_count,
       priced_listing_count,
       median_price
FROM neighborhood_safety
