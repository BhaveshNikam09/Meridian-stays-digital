-- Best rated properties with enough reviews. Deleted reviews do not count.
-- Parameters: min_reviews (Integer, default 2), property_type (Text, default All)
SELECT p.property_id, p.property_title, p.property_type, count(*) AS reviews, round(avg(r.rating), 2) AS average_rating
FROM gold.fct_reviews r JOIN gold.dim_property p ON p.property_id = r.property_id
WHERE NOT r.is_deleted AND (:property_type = 'All' OR p.property_type = :property_type)
GROUP BY ALL
HAVING count(*) >= :min_reviews
ORDER BY average_rating DESC, reviews DESC
LIMIT 50;
