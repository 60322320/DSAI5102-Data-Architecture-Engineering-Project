"""Data-quality checks run by Airflow's SQLCheckOperator after each warehouse load.

Each query returns ONE row; the check fails (and stops the DAG before marts are rebuilt)
if any value in that row is false/zero/null. Results appear in the Airflow task logs and Grid;
a failed check marks the whole run as failed (visible on the Power BI pipeline-health page).
"""

ARCHIVE_CHECKS = {
    # every staged row landed in the fact table exactly once (completeness + no duplicates)
    "dq_staging_equals_fact": """
        SELECT (SELECT count(*) FROM staging.hourly_risk) =
               (SELECT count(*) FROM core.fact_hourly_risk f
                JOIN (SELECT l.location_key, min(s.ts_utc) AS mn, max(s.ts_utc) AS mx
                      FROM staging.hourly_risk s JOIN core.dim_location l USING (point_id)
                      GROUP BY l.location_key) x
                  ON f.location_key = x.location_key AND f.ts_utc BETWEEN x.mn AND x.mx)""",
    # physically plausible WBGT (can be slightly negative on rare near-freezing nights;
    # the highest WBGT ever observed worldwide is in the mid-30s)
    "dq_wbgt_in_range": """
        SELECT count(*) = 0 FROM core.fact_hourly_risk
        WHERE wbgt_c IS NOT NULL AND (wbgt_c < -10 OR wbgt_c > 40)""",
    # physics: WBGT (shade) can never exceed air temperature
    "dq_wbgt_not_above_air_temp": """
        SELECT count(*) = 0 FROM core.fact_hourly_risk
        WHERE wbgt_c > temp_c + 0.01""",
    # business rule: stop_work flag agrees with the legal threshold
    "dq_stop_work_consistent": """
        SELECT count(*) = 0 FROM core.fact_hourly_risk
        WHERE stop_work AND wbgt_c <= 32.1""",
    # source quality: at least 99% of hours pass the range checks
    "dq_valid_share_above_99pct": """
        SELECT coalesce(avg(qc_ok::int), 0) > 0.99 FROM core.fact_hourly_risk""",
    # no location-year has more hours than a leap year
    "dq_no_overfull_years": """
        SELECT count(*) = 0 FROM (SELECT location_key, local_year FROM core.fact_hourly_risk
                                  GROUP BY 1, 2 HAVING count(*) > 8784) x""",
    # referential: every staged location exists in the dimension
    "dq_locations_resolved": """
        SELECT count(*) = 0 FROM (SELECT DISTINCT point_id FROM staging.hourly_risk) s
        LEFT JOIN core.dim_location l USING (point_id) WHERE l.location_key IS NULL""",
}

FORECAST_CHECKS = {
    "dq_forecast_loaded": """
        SELECT count(*) > 0 FROM core.fact_forecast_risk
        WHERE issue_date = (SELECT max(issue_date::date) FROM staging.forecast_risk)""",
    "dq_forecast_wbgt_in_range": """
        SELECT count(*) = 0 FROM core.fact_forecast_risk
        WHERE wbgt_c IS NOT NULL AND (wbgt_c < -10 OR wbgt_c > 40)""",
}
