-- Phase 4 test. Run USE CATALOG meridian_t02_dev; first, then this query after every change below.
SELECT count(*) AS visible_rows, count(DISTINCT user_country) AS visible_countries,
  min(email) AS sample_email, (SELECT min(review_comment) FROM gold.fct_reviews) AS sample_comment
FROM gold.dim_user;

-- Test 1. In t02_admins, not in t02_pii_readers: every row, email masked, comment redacted.

-- Test 2. Give yourself two countries, then leave t02_admins (Settings > Identity and access > Groups):
INSERT INTO gov.country_entitlements VALUES (session_user(), 'India'), (session_user(), 'Germany');
-- Expected: rows of two countries only.

-- Test 3. Remove the entitlements while you are outside t02_admins. Expected: no rows.
DELETE FROM gov.country_entitlements WHERE user_email = session_user();

-- Test 4. Join t02_pii_readers and rejoin t02_admins. Expected: every row, clear email and comment.

-- Afterwards stay in t02_admins and leave t02_pii_readers, or the quality gate will fail on purpose.
-- A membership change can take a few minutes. Open a new SQL Editor session if the result looks unchanged.
