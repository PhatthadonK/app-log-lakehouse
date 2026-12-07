-- =====================================================================
-- App Log Lakehouse: analyst questions
-- Sprint 1: questions + expected outputs only.
-- Sprint 3: write the SQL under each question against the gold tables.
-- =====================================================================

-- Q1. Daily and weekly active users (DAU / WAU)
--   Output : date, dau, wau
--   Source : fact_events JOIN dim_date
--   Notes  : count DISTINCT user_key; exclude events with unknown user

-- DAU
SELECT d.date, count(DISTINCT f.user_key) AS dau
FROM lake.gold.fact_events f JOIN lake.gold.dim_date d USING (date_key)
WHERE f.user_key <> '-1'
GROUP BY d.date ORDER BY d.date;

-- WAU
SELECT d.week_start, count(DISTINCT f.user_key) AS wau
FROM lake.gold.fact_events f JOIN lake.gold.dim_date d USING (date_key)
WHERE f.user_key <> '-1'
GROUP BY d.week_start ORDER BY d.week_start;

-- Q2. Conversion funnel by device: view_item -> add_to_cart -> purchase
--   Output : device, sessions_viewed, sessions_added_to_cart, sessions_purchased,
--            view_to_cart_pct, cart_to_purchase_pct, view_to_purchase_pct
--   Source : fact_events (or fct_sessions)
--   Notes  : funnel is per session, not per event

WITH s AS (
  SELECT device,
         count(DISTINCT session_id) FILTER (WHERE event_type = 'view_item')   AS viewed,
         count(DISTINCT session_id) FILTER (WHERE event_type = 'add_to_cart') AS carted,
         count(DISTINCT session_id) FILTER (WHERE event_type = 'purchase')    AS purchased
  FROM lake.gold.fact_events GROUP BY device)
SELECT *, round(100.0 * carted / viewed, 1) AS view_to_cart_pct,
          round(100.0 * purchased / carted, 1) AS cart_to_purchase_pct,
          round(100.0 * purchased / viewed, 1) AS overall_pct
FROM s ORDER BY device;

-- Q3. Top 10 items by revenue per week
--   Output : week, rank, item_id, category, revenue, units
--   Source : fact_events JOIN dim_item JOIN dim_date
--   Notes  : only purchase events; use a window function for rank

WITH weekly AS (
  SELECT d.week_start, i.item_id, sum(f.revenue) AS revenue
  FROM lake.gold.fact_events f
  JOIN lake.gold.dim_date d USING (date_key)
  JOIN lake.gold.dim_item i USING (item_key)
  WHERE f.is_purchase
  GROUP BY d.week_start, i.item_id)
SELECT * FROM weekly
QUALIFY rank() OVER (PARTITION BY week_start ORDER BY revenue DESC) <= 10
ORDER BY week_start, revenue DESC;

-- Q4. Average session length and events per session
--   Output : date, sessions, avg_session_minutes, avg_events_per_session
--   Source : fct_sessions (or fact_events grouped by session_id)

SELECT avg(session_length) AS avg_length,
       round(avg(n_events), 2) AS avg_events,
       round(100.0 * avg(converted::int), 1) AS conversion_pct
FROM lake.gold.fct_sessions;

-- Q5. D7 retention: % of new users who come back within 7 days
--   Output : cohort_date, new_users, retained_d7, d7_retention_pct
--   Source : dim_user (first_seen_date) JOIN fact_events
--   Notes  : "come back" = any event on day 1..7 after first_seen_date

WITH firsts AS (
  SELECT user_key, first_seen_date FROM lake.gold.dim_user WHERE user_key <> '-1'),
activity AS (
  SELECT DISTINCT f.user_key, d.date
  FROM lake.gold.fact_events f JOIN lake.gold.dim_date d USING (date_key)),
max_day AS (SELECT max(date) AS last_date FROM lake.gold.dim_date)
SELECT n AS day_n,
       count(*) FILTER (WHERE first_seen_date + n <= last_date) AS cohort_size,
       count(*) FILTER (WHERE first_seen_date + n <= last_date AND EXISTS (
           SELECT 1 FROM activity a WHERE a.user_key = firsts.user_key
             AND a.date > first_seen_date AND a.date <= first_seen_date + n)) AS retained,
       round(100.0 * retained / nullif(cohort_size, 0), 1) AS retention_pct
FROM firsts, max_day, (VALUES (1), (3), (7)) v(n)
GROUP BY n ORDER BY n;