-- Q1. Where are stations and sockets concentrated, and which are public?
WITH latest_snapshot AS (
    SELECT MAX(snapshot_date) AS snapshot_date
    FROM fact_station_daily
)
SELECT
    network.snapshot_date,
    network.province,
    SUM(network.station_count) AS all_stations,
    COALESCE(SUM(network.station_count) FILTER (WHERE network.is_public), 0) AS public_stations,
    SUM(network.ac_socket_count) AS all_ac_sockets,
    SUM(network.dc_socket_count) AS all_dc_sockets,
    COALESCE(SUM(network.ac_socket_count) FILTER (WHERE network.is_public), 0) AS public_ac_sockets,
    COALESCE(SUM(network.dc_socket_count) FILTER (WHERE network.is_public), 0) AS public_dc_sockets,
    SUM(network.dc_150_station_count) AS all_dc_150_stations,
    COALESCE(SUM(network.dc_150_station_count) FILTER (WHERE network.is_public), 0) AS public_dc_150_stations
FROM mart_daily_network AS network
JOIN latest_snapshot USING (snapshot_date)
GROUP BY network.snapshot_date, network.province
ORDER BY public_dc_150_stations DESC, network.province;

-- Q2. Which operators gained or lost observed stations in the latest month
-- of the expanded feed? The first month covers only the post-change dates.
WITH expanded_feed AS (
    SELECT *
    FROM mart_observed_operator_changes
    WHERE coverage_epoch = 'post_2026-11-11'
)
SELECT
    coverage_epoch, month_start, operator_label, added, removed, updated, net_observed_change
FROM expanded_feed
WHERE month_start = (SELECT MAX(month_start) FROM expanded_feed)
ORDER BY net_observed_change DESC, operator_label;

-- Q3. What is the indicative energy cost of 30 kWh on each published band?
SELECT
    operator_name, current_type, band_number, upper_power_kw,
    min_energy_cost_tl, max_energy_cost_tl, vat_included, occupation_fee_terms, source_updated_on
FROM mart_tariff_cost_30kwh
WHERE min_energy_cost_tl IS NOT NULL
ORDER BY current_type, min_energy_cost_tl, operator_name, band_number;
