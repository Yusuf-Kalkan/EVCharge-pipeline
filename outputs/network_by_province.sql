CREATE OR REPLACE VIEW mart_network_by_province AS
WITH socket_counts AS (
    SELECT
        station_id,
        SUM(socket_quantity) FILTER (WHERE current_type = 'AC') AS ac_sockets,
        SUM(socket_quantity) FILTER (WHERE current_type = 'DC') AS dc_sockets,
        SUM(socket_quantity) FILTER (
            WHERE current_type IS NULL OR current_type NOT IN ('AC', 'DC')
        ) AS unclassified_sockets,
        BOOL_OR(current_type = 'DC' AND power_kw >= 150 AND socket_quantity > 0) AS has_dc_150
    FROM stg_socket
    GROUP BY station_id
),
station_metrics AS (
    SELECT
        COALESCE(NULLIF(TRIM(s.province), ''), 'Bilinmiyor') AS province,
        s.access_class = 'herkese_acik' AS is_public,
        COALESCE(c.ac_sockets, 0) AS ac_sockets,
        COALESCE(c.dc_sockets, 0) AS dc_sockets,
        COALESCE(c.unclassified_sockets, 0) AS unclassified_sockets,
        COALESCE(c.has_dc_150, FALSE) AS has_dc_150
    FROM stg_station AS s
    LEFT JOIN socket_counts AS c USING (station_id)
)
SELECT
    province,
    COUNT(*) AS all_stations,
    COUNT(*) FILTER (WHERE is_public) AS public_stations,
    SUM(ac_sockets) AS all_ac_sockets,
    SUM(dc_sockets) AS all_dc_sockets,
    SUM(unclassified_sockets) AS all_unclassified_sockets,
    COALESCE(SUM(ac_sockets) FILTER (WHERE is_public), 0) AS public_ac_sockets,
    COALESCE(SUM(dc_sockets) FILTER (WHERE is_public), 0) AS public_dc_sockets,
    COALESCE(SUM(unclassified_sockets) FILTER (WHERE is_public), 0) AS public_unclassified_sockets,
    COUNT(*) FILTER (WHERE has_dc_150) AS all_dc_150_stations,
    COUNT(*) FILTER (WHERE is_public AND has_dc_150) AS public_dc_150_stations
FROM station_metrics
GROUP BY province;
