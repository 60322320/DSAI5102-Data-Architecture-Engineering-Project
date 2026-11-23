-- Dimensions: upsert from staging (locations, rules, risk levels); calendar generated once.

INSERT INTO core.dim_location (point_id, name, point_type, sector, lat, lon, municipality,
                               dist_to_coast_km, coastal_inland, coord_source, coord_source_url, updated_at)
SELECT point_id, name, point_type, sector, lat, lon, municipality,
       dist_to_coast_km, coastal_inland, coord_source, coord_source_url, now()
FROM staging.locations
ON CONFLICT (point_id) DO UPDATE SET
    name = EXCLUDED.name, point_type = EXCLUDED.point_type, sector = EXCLUDED.sector,
    lat = EXCLUDED.lat, lon = EXCLUDED.lon, municipality = EXCLUDED.municipality,
    dist_to_coast_km = EXCLUDED.dist_to_coast_km, coastal_inland = EXCLUDED.coastal_inland,
    coord_source = EXCLUDED.coord_source, coord_source_url = EXCLUDED.coord_source_url, updated_at = now();

INSERT INTO core.dim_rule
SELECT rule_id, legal_basis, ban_start_md::text, ban_end_md::text, ban_start_time::text, ban_end_time::text,
       wbgt_stop_threshold_c::double precision, valid_from::date, valid_to::date, source_url
FROM staging.ref_rules
ON CONFLICT (rule_id) DO UPDATE SET
    legal_basis = EXCLUDED.legal_basis, ban_start_md = EXCLUDED.ban_start_md, ban_end_md = EXCLUDED.ban_end_md,
    ban_start_time = EXCLUDED.ban_start_time, ban_end_time = EXCLUDED.ban_end_time,
    wbgt_stop_threshold_c = EXCLUDED.wbgt_stop_threshold_c, valid_from = EXCLUDED.valid_from,
    valid_to = EXCLUDED.valid_to, source_url = EXCLUDED.source_url;

INSERT INTO core.dim_risk_level
SELECT risk_level_key::int, risk_level, lower_c::double precision, upper_c::double precision,
       is_legal_threshold::boolean, recommended_action, colour_hex
FROM staging.ref_risk_levels
ON CONFLICT (risk_level_key) DO UPDATE SET
    risk_level = EXCLUDED.risk_level, lower_c = EXCLUDED.lower_c, upper_c = EXCLUDED.upper_c,
    is_legal_threshold = EXCLUDED.is_legal_threshold, recommended_action = EXCLUDED.recommended_action,
    colour_hex = EXCLUDED.colour_hex;

-- Hourly calendar 1979-2031 in Qatar local time (no daylight saving in Qatar)
INSERT INTO core.dim_datetime
SELECT to_char(ts, 'YYYYMMDDHH24')::int,
       ts, ts::date, extract(year FROM ts)::int, (extract(year FROM ts)::int / 10) * 10,
       extract(month FROM ts)::int, to_char(ts, 'Mon'), extract(hour FROM ts)::int,
       extract(doy FROM ts)::int,
       CASE WHEN extract(month FROM ts) IN (12, 1, 2) THEN 'Winter'
            WHEN extract(month FROM ts) IN (3, 4, 5) THEN 'Spring'
            WHEN extract(month FROM ts) IN (6, 7, 8) THEN 'Summer' ELSE 'Autumn' END,
       to_char(ts, 'MM-DD') BETWEEN '06-01' AND '09-15'
FROM generate_series('1979-01-01 00:00'::timestamp, '2031-12-31 23:00'::timestamp, interval '1 hour') AS ts
ON CONFLICT (datetime_key) DO NOTHING;
