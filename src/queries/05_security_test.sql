-- Phase 4 test. Run USE CATALOG meridian_t07_dev; first, then this query after every change below.
SELECT count(*) AS visible_rows, count(DISTINCT user_country) AS visible_countries,
  min(email) AS sample_email, (SELECT min(review_comment) FROM gold.fct_reviews) AS sample_comment
FROM gold.dim_user;

-- Test 1. In tNN_admins, not in tNN_pii_readers: every row, email masked, comment redacted.

-- Test 2. Give yourself two countries, then leave tNN_admins (Settings > Identity and access > Groups):
INSERT INTO gov.country_entitlements VALUES (session_user(), 'India'), (session_user(), 'Germany');
-- Expected: rows of two countries only.

-- Test 3. Remove the entitlements while you are outside tNN_admins. Expected: no rows.
DELETE FROM gov.country_entitlements WHERE user_email = session_user();

-- Test 4. Join tNN_pii_readers and rejoin tNN_admins. Expected: every row, clear email and comment.

-- Afterwards stay in tNN_admins and leave tNN_pii_readers, or the quality gate will fail on purpose.
-- A membership change can take a few minutes. Open a new SQL Editor session if the result looks unchanged.
