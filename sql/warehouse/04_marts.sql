-- Marts: one materialized view per analytical question, rebuilt after every load
-- (DROP + CREATE keeps definitions in sync with this file; default privileges re-grant
-- SELECT to the read-only BI role). Power BI's PostgreSQL connector does not list
-- materialized views, so each one is exposed through a plain view without the mv_
-- prefix (bottom of this file); Power BI imports those.

-- Q1/Q2: stop-work hours per location and year, inside vs outside each rule's fixed ban
DROP MATERIALIZED VIEW IF EXISTS marts.mv_coverage_gap_yearly CASCADE;
CREATE MATERIALIZED VIEW marts.mv_coverage_gap_yearly AS
SELECT l.point_id, l.name, l.point_type, l.sector, l.municipality, l.coastal_inland,
       d.local_year,
       count(*) FILTER (WHERE d.complete_day)                  AS complete_days,
       sum(d.stop_work_hours)                                   AS stop_work_hours,
       sum(d.stop_work_in_ban_r2021_hours)                      AS covered_by_ban_r2021_hours,
       sum(d.hazard_outside_ban_r2021_hours)                    AS outside_ban_r2021_hours,
       sum(d.hazard_outside_ban_r2007_hours)                    AS outside_ban_r2007_hours,
       sum(d.hazard_outside_ban_actual_hours)                   AS outside_ban_actual_hours,
       round(100.0 * sum(d.hazard_outside_ban_r2021_hours) / nullif(sum(d.stop_work_hours), 0), 1) AS pct_outside_ban_r2021,
       round(100.0 * sum(d.hazard_outside_ban_r2007_hours) / nullif(sum(d.stop_work_hours), 0), 1) AS pct_outside_ban_r2007,
       max(d.max_wbgt_c)                                        AS max_wbgt_c
FROM core.fact_daily_risk d
JOIN core.dim_location l USING (location_key)
GROUP BY l.point_id, l.name, l.point_type, l.sector, l.municipality, l.coastal_inland, d.local_year;

-- Q1/Q2: when in the day and year the hazard occurs (average stop-work hours per year)
DROP MATERIALIZED VIEW IF EXISTS marts.mv_hour_month_profile CASCADE;
CREATE MATERIALIZED VIEW marts.mv_hour_month_profile AS
WITH years AS (
    SELECT location_key, count(DISTINCT local_year) AS n_years FROM core.fact_daily_risk
    WHERE complete_day GROUP BY location_key
)
SELECT l.point_id, l.name, l.point_type, l.municipality, t.month, t.month_name, t.local_hour,
       round(count(*) FILTER (WHERE f.stop_work)::numeric / max(y.n_years), 2)          AS avg_stop_work_hours_per_year,
       round(avg(f.wbgt_c)::numeric, 2)                                                  AS avg_wbgt_c,
       round(max(f.wbgt_c)::numeric, 2)                                                  AS max_wbgt_c,
       round(avg(f.in_ban_r2021::int)::numeric, 2)                                        AS share_hours_in_ban_r2021
FROM core.fact_hourly_risk f
JOIN core.dim_location l USING (location_key)
JOIN core.dim_datetime t USING (datetime_key)
JOIN years y USING (location_key)
GROUP BY l.point_id, l.name, l.point_type, l.municipality, t.month, t.month_name, t.local_hour;

-- Q4: how much of the stop-work hazard each rule's fixed window covers, per year
DROP MATERIALIZED VIEW IF EXISTS marts.mv_rule_comparison CASCADE;
CREATE MATERIALIZED VIEW marts.mv_rule_comparison AS
SELECT d.local_year, l.point_type,
       sum(d.stop_work_hours)                                                           AS stop_work_hours,
       sum(d.stop_work_hours - d.hazard_outside_ban_r2007_hours)                        AS covered_r2007_hours,
       sum(d.stop_work_hours - d.hazard_outside_ban_r2021_hours)                        AS covered_r2021_hours,
       round(100.0 * sum(d.stop_work_hours - d.hazard_outside_ban_r2007_hours) / nullif(sum(d.stop_work_hours), 0), 1) AS pct_covered_r2007,
       round(100.0 * sum(d.stop_work_hours - d.hazard_outside_ban_r2021_hours) / nullif(sum(d.stop_work_hours), 0), 1) AS pct_covered_r2021
FROM core.fact_daily_risk d
JOIN core.dim_location l USING (location_key)
GROUP BY d.local_year, l.point_type;

-- Q3: WBGT distribution per decade (May-Oct hours, 1 C bins) ...
DROP MATERIALIZED VIEW IF EXISTS marts.mv_decade_psi CASCADE;
DROP MATERIALIZED VIEW IF EXISTS marts.mv_decade_shift CASCADE;
CREATE MATERIALIZED VIEW marts.mv_decade_shift AS
WITH h AS (
    SELECT f.location_key, t.decade, least(greatest(floor(f.wbgt_c), 15), 40)::int AS wbgt_bin_c
    FROM core.fact_hourly_risk f JOIN core.dim_datetime t USING (datetime_key)
    WHERE t.month BETWEEN 5 AND 10 AND f.wbgt_c IS NOT NULL
), c AS (
    SELECT location_key, decade, wbgt_bin_c, count(*) AS n FROM h GROUP BY 1, 2, 3
)
SELECT l.point_id, l.name, l.point_type, c.decade, c.wbgt_bin_c, c.n AS hours,
       c.n::numeric / sum(c.n) OVER (PARTITION BY c.location_key, c.decade) AS share
FROM c JOIN core.dim_location l USING (location_key);

-- ... and its Population Stability Index vs the 1980s (data-shift measure, syllabus Topic 8)
CREATE MATERIALIZED VIEW marts.mv_decade_psi AS
WITH base AS (SELECT point_id, wbgt_bin_c, share FROM marts.mv_decade_shift WHERE decade = 1980),
     cur  AS (SELECT point_id, name, point_type, decade, wbgt_bin_c, share FROM marts.mv_decade_shift),
     pairs AS (
        SELECT c.point_id, c.name, c.point_type, c.decade,
               greatest(coalesce(c.share, 0), 0.0001) AS p, greatest(coalesce(b.share, 0), 0.0001) AS q
        FROM cur c LEFT JOIN base b ON b.point_id = c.point_id AND b.wbgt_bin_c = c.wbgt_bin_c
        UNION ALL   -- bins present in the 1980s but absent in the later decade
        SELECT d.point_id, d.name, d.point_type, d.decade, 0.0001, b.share
        FROM (SELECT DISTINCT point_id, name, point_type, decade FROM cur) d
        JOIN base b ON b.point_id = d.point_id
        WHERE NOT EXISTS (SELECT 1 FROM cur c2 WHERE c2.point_id = d.point_id AND c2.decade = d.decade
                                                AND c2.wbgt_bin_c = b.wbgt_bin_c)
     )
SELECT point_id, name, point_type, decade,
       round(sum((p - q) * ln(p / q))::numeric, 4) AS psi_vs_1980s,
       CASE WHEN sum((p - q) * ln(p / q)) < 0.1 THEN 'stable'
            WHEN sum((p - q) * ln(p / q)) < 0.25 THEN 'moderate shift' ELSE 'major shift' END AS shift_level
FROM pairs GROUP BY point_id, name, point_type, decade;

-- Q5: latest 7-day forecast, hourly, per location
DROP MATERIALIZED VIEW IF EXISTS marts.mv_forecast_next7 CASCADE;
CREATE MATERIALIZED VIEW marts.mv_forecast_next7 AS
SELECT l.point_id, l.name, l.point_type, l.municipality, f.issue_date,
       t.ts_local, t.local_date, t.local_hour, f.temp_c, f.rh_pct, f.wbgt_c,
       r.risk_level, r.colour_hex, f.stop_work, f.in_ban_r2021, f.hazard_outside_ban_r2021
FROM core.fact_forecast_risk f
JOIN core.dim_location l USING (location_key)
JOIN core.dim_datetime t USING (datetime_key)
LEFT JOIN core.dim_risk_level r USING (risk_level_key)
WHERE f.issue_date = (SELECT max(issue_date) FROM core.fact_forecast_risk);

-- Pipeline health page (plain view: always current)
CREATE OR REPLACE VIEW marts.v_pipeline_health AS
SELECT run_id, dag_id, task_id, logical_date, rows_in, rows_out, rows_rejected, status, detail, finished_at
FROM audit.pipeline_runs;

-- Plain views over the materialized views (what Power BI connects to)
CREATE OR REPLACE VIEW marts.coverage_gap_yearly AS SELECT * FROM marts.mv_coverage_gap_yearly;
CREATE OR REPLACE VIEW marts.hour_month_profile  AS SELECT * FROM marts.mv_hour_month_profile;
CREATE OR REPLACE VIEW marts.rule_comparison     AS SELECT * FROM marts.mv_rule_comparison;
CREATE OR REPLACE VIEW marts.decade_shift        AS SELECT * FROM marts.mv_decade_shift;
CREATE OR REPLACE VIEW marts.decade_psi          AS SELECT * FROM marts.mv_decade_psi;
CREATE OR REPLACE VIEW marts.forecast_next7      AS SELECT * FROM marts.mv_forecast_next7;
