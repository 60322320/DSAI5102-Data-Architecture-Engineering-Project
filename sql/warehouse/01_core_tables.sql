-- Core star schema (idempotent DDL). Grain: one row per location x local hour.
-- Partitioned by local year (range partitions) for faster year filters and maintenance.

CREATE TABLE IF NOT EXISTS core.dim_location (
    location_key      serial PRIMARY KEY,
    point_id          text UNIQUE NOT NULL,
    name              text NOT NULL,
    point_type        text NOT NULL,          -- site | grid
    sector            text,
    lat               double precision NOT NULL,
    lon               double precision NOT NULL,
    municipality      text,
    dist_to_coast_km  double precision,
    coastal_inland    text,
    coord_source      text,
    coord_source_url  text,
    updated_at        timestamptz DEFAULT now()
);

CREATE TABLE IF NOT EXISTS core.dim_rule (
    rule_id                text PRIMARY KEY,   -- R2007 | R2021
    legal_basis            text,
    ban_start_md           text,
    ban_end_md             text,
    ban_start_time         text,
    ban_end_time           text,
    wbgt_stop_threshold_c  double precision,
    valid_from             date,
    valid_to               date,
    source_url             text
);

CREATE TABLE IF NOT EXISTS core.dim_risk_level (
    risk_level_key      int PRIMARY KEY,
    risk_level          text NOT NULL,
    lower_c             double precision,
    upper_c             double precision,
    is_legal_threshold  boolean,
    recommended_action  text,
    colour_hex          text
);

CREATE TABLE IF NOT EXISTS core.dim_datetime (
    datetime_key   int PRIMARY KEY,            -- YYYYMMDDHH in Qatar local time
    ts_local       timestamp NOT NULL,
    local_date     date NOT NULL,
    local_year     int NOT NULL,
    decade         int NOT NULL,
    month          int NOT NULL,
    month_name     text NOT NULL,
    local_hour     int NOT NULL,
    day_of_year    int NOT NULL,
    season         text NOT NULL,
    in_ban_period_2021_dates boolean NOT NULL  -- 1 Jun - 15 Sep (dates only)
);

CREATE TABLE IF NOT EXISTS core.fact_hourly_risk (
    location_key   int NOT NULL REFERENCES core.dim_location(location_key),
    datetime_key   int NOT NULL REFERENCES core.dim_datetime(datetime_key),
    local_year     int NOT NULL,
    ts_utc         timestamp NOT NULL,
    temp_c double precision, rh_pct double precision, dewpoint_c double precision,
    radiation_wm2 double precision, wind_ms double precision,
    wet_bulb_c double precision, wbgt_day_c double precision, wbgt_shade_c double precision,
    wbgt_c double precision,
    risk_level_key int REFERENCES core.dim_risk_level(risk_level_key),
    stop_work boolean,
    in_ban_r2007 boolean, in_ban_r2021 boolean,
    rule_in_force text, in_ban_actual boolean,
    hazard_outside_ban_r2007 boolean, hazard_outside_ban_r2021 boolean, hazard_outside_ban_actual boolean,
    qc_ok boolean, qc_reason text,
    loaded_at timestamptz DEFAULT now(),
    PRIMARY KEY (location_key, datetime_key, local_year)
) PARTITION BY RANGE (local_year);

DO $$
BEGIN
  FOR y IN 1979..2031 LOOP
    EXECUTE format('CREATE TABLE IF NOT EXISTS core.fact_hourly_risk_%s PARTITION OF core.fact_hourly_risk
                    FOR VALUES FROM (%s) TO (%s)', y, y, y + 1);
  END LOOP;
END $$;

CREATE INDEX IF NOT EXISTS ix_fhr_datetime ON core.fact_hourly_risk (datetime_key);
CREATE INDEX IF NOT EXISTS ix_fhr_loc_ts   ON core.fact_hourly_risk (location_key, ts_utc);

CREATE TABLE IF NOT EXISTS core.fact_daily_risk (
    location_key int NOT NULL REFERENCES core.dim_location(location_key),
    local_date   date NOT NULL,
    local_year   int NOT NULL,
    hours int, valid_hours int, complete_day boolean,
    max_temp_c double precision, max_wbgt_c double precision, mean_wbgt_c double precision,
    stop_work_hours int, stop_work_in_ban_r2021_hours int,
    hazard_outside_ban_r2021_hours int, hazard_outside_ban_r2007_hours int, hazard_outside_ban_actual_hours int,
    loaded_at timestamptz DEFAULT now(),
    PRIMARY KEY (location_key, local_date)
);
CREATE INDEX IF NOT EXISTS ix_fdr_year ON core.fact_daily_risk (local_year);

CREATE TABLE IF NOT EXISTS core.fact_forecast_risk (
    location_key int NOT NULL REFERENCES core.dim_location(location_key),
    issue_date   date NOT NULL,
    datetime_key int NOT NULL REFERENCES core.dim_datetime(datetime_key),
    ts_utc timestamp NOT NULL,
    temp_c double precision, rh_pct double precision, radiation_wm2 double precision, wind_ms double precision,
    wbgt_c double precision,
    risk_level_key int REFERENCES core.dim_risk_level(risk_level_key),
    stop_work boolean, in_ban_r2021 boolean, hazard_outside_ban_r2021 boolean,
    loaded_at timestamptz DEFAULT now(),
    PRIMARY KEY (location_key, issue_date, datetime_key)
);
