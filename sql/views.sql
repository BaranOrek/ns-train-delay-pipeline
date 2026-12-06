-- BigQuery views for the Looker Studio dashboard (serving layer on top of the gold tables).
-- Run once in the BigQuery console (SQL workspace) AFTER the stream pipeline has written ns_stream_station_window.
-- Project and dataset: replace de-ns-trains / ns_trains if yours differ (PROJECT_ID, BQ_DATASET in .env).
--
-- Why views: stream_pipeline.py writes in 'update' mode and appends, so one (window_start, station_code) can appear
-- several times while its window is still being updated. The views keep only the newest row per window and station.

-- 1. One row per 5 minute window and station: the latest state of that window.
CREATE OR REPLACE VIEW `de-ns-trains.ns_trains.ns_stream_station_latest` AS
SELECT
  window_start,                                                        -- TIMESTAMP, UTC
  DATETIME(window_start, 'Europe/Amsterdam') AS window_start_local,   -- Amsterdam wall-clock time (for dashboards)
  window_end,
  station_code,
  station_name,
  station_type,
  lat,
  lng,
  CONCAT(CAST(lat AS STRING), ',', CAST(lng AS STRING)) AS location,   -- Looker Studio map: "Latitude, Longitude"
  stops,
  cancelled_stops,
  avg_delay_min,
  max_delay_min,
  alert,
  processed_at
FROM `de-ns-trains.ns_trains.ns_stream_station_window`
QUALIFY ROW_NUMBER() OVER (PARTITION BY window_start, station_code ORDER BY processed_at DESC) = 1;

-- 2. One row per window for the whole network (time series on the dashboard).
--    Average delay is weighted by the number of stops that actually ran (cancelled stops have no delay).
CREATE OR REPLACE VIEW `de-ns-trains.ns_trains.ns_stream_network_window` AS
SELECT
  window_start,
  window_start_local,
  COUNT(*)                                                         AS stations,
  SUM(stops)                                                       AS stops,
  SUM(cancelled_stops)                                             AS cancelled_stops,
  ROUND(SAFE_DIVIDE(SUM(COALESCE(avg_delay_min, 0) * (stops - cancelled_stops)),
                    SUM(stops - cancelled_stops)), 2)              AS avg_delay_min,
  MAX(max_delay_min)                                               AS max_delay_min,
  COUNTIF(alert)                                                   AS alert_stations
FROM `de-ns-trains.ns_trains.ns_stream_station_latest`
GROUP BY window_start, window_start_local;
