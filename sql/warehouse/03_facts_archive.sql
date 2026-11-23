-- Merge staged archive slice into the facts. Delete+insert scoped to exactly the staged
-- location x time span, inside one transaction: re-running a slice never duplicates rows.

BEGIN;

CREATE TEMP TABLE scope_hourly ON COMMIT DROP AS
SELECT l.location_key, min(s.ts_utc) AS ts_min, max(s.ts_utc) AS ts_max
FROM staging.hourly_risk s JOIN core.dim_location l USING (point_id)
GROUP BY l.location_key;

DELETE FROM core.fact_hourly_risk f
USING scope_hourly x
WHERE f.location_key = x.location_key AND f.ts_utc BETWEEN x.ts_min AND x.ts_max;

INSERT INTO core.fact_hourly_risk (
    location_key, datetime_key, local_year, ts_utc, temp_c, rh_pct, dewpoint_c, radiation_wm2, wind_ms,
    wet_bulb_c, wbgt_day_c, wbgt_shade_c, wbgt_c, risk_level_key, stop_work, in_ban_r2007, in_ban_r2021,
    rule_in_force, in_ban_actual, hazard_outside_ban_r2007, hazard_outside_ban_r2021, hazard_outside_ban_actual,
    qc_ok, qc_reason)
SELECT l.location_key, to_char(s.ts_local, 'YYYYMMDDHH24')::int, s.local_year, s.ts_utc,
       s.temp_c, s.rh_pct, s.dewpoint_c, s.radiation_wm2, s.wind_ms,
       s.wet_bulb_c, s.wbgt_day_c, s.wbgt_shade_c, s.wbgt_c, s.risk_level_key, s.stop_work,
       s.in_ban_r2007, s.in_ban_r2021, s.rule_in_force, s.in_ban_actual,
       s.hazard_outside_ban_r2007, s.hazard_outside_ban_r2021, s.hazard_outside_ban_actual,
       s.qc_ok, s.qc_reason
FROM staging.hourly_risk s JOIN core.dim_location l USING (point_id);

CREATE TEMP TABLE scope_daily ON COMMIT DROP AS
SELECT DISTINCT l.location_key, s.local_date
FROM staging.daily_risk s JOIN core.dim_location l USING (point_id);

DELETE FROM core.fact_daily_risk f
USING scope_daily x
WHERE f.location_key = x.location_key AND f.local_date = x.local_date;

INSERT INTO core.fact_daily_risk (
    location_key, local_date, local_year, hours, valid_hours, complete_day, max_temp_c, max_wbgt_c, mean_wbgt_c,
    stop_work_hours, stop_work_in_ban_r2021_hours, hazard_outside_ban_r2021_hours,
    hazard_outside_ban_r2007_hours, hazard_outside_ban_actual_hours)
SELECT l.location_key, s.local_date, s.local_year, s.hours, s.valid_hours, s.complete_day,
       s.max_temp_c, s.max_wbgt_c, s.mean_wbgt_c, s.stop_work_hours, s.stop_work_in_ban_r2021_hours,
       s.hazard_outside_ban_r2021_hours, s.hazard_outside_ban_r2007_hours, s.hazard_outside_ban_actual_hours
FROM staging.daily_risk s JOIN core.dim_location l USING (point_id);

COMMIT;

ANALYZE core.fact_hourly_risk;
ANALYZE core.fact_daily_risk;
