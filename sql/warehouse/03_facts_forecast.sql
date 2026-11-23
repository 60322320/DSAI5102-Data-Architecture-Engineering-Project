-- Merge the staged forecast issue into fact_forecast_risk (replace that issue date only).
BEGIN;

DELETE FROM core.fact_forecast_risk
WHERE issue_date IN (SELECT DISTINCT issue_date::date FROM staging.forecast_risk);

INSERT INTO core.fact_forecast_risk (
    location_key, issue_date, datetime_key, ts_utc, temp_c, rh_pct, radiation_wm2, wind_ms,
    wbgt_c, risk_level_key, stop_work, in_ban_r2021, hazard_outside_ban_r2021)
SELECT l.location_key, s.issue_date::date, to_char(s.ts_local, 'YYYYMMDDHH24')::int, s.ts_utc,
       s.temp_c, s.rh_pct, s.radiation_wm2, s.wind_ms, s.wbgt_c, s.risk_level_key,
       s.stop_work, s.in_ban_r2021, s.hazard_outside_ban_r2021
FROM staging.forecast_risk s JOIN core.dim_location l USING (point_id);

COMMIT;
