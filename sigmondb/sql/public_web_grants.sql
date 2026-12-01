-- public_web: the anonymous, read-only ClickHouse user behind wd30's public HTTP endpoint
-- (nginx `location /` sets X-ClickHouse-User public_web).  This file narrows it to the
-- public sigmondb tables and to WD's own public databases.
--
-- APPLY ONLY AFTER THE PAGE CHANGES ARE LIVE.  It revokes the raw sigmondb and fleet reads
-- that some pages still make; applied early, those pages go blank.  Preconditions, in order:
--   1. wd30 runs a publish that has built sigmondb_public.hfdl_heard and
--      sigmondb_public.station_names (wsprdaemon-server commit "hfdl_heard and station_names").
--   2. The live HFDL map (~/hamsci/tasks/hfdl-map/live, built to dist/hfdl-map-live.html) is
--      rebuilt and pasted into its Google Sites embed: it then reads only sigmondb_public and
--      web.receiver_grid.
--   3. The live CODAR map (~/hamsci/tasks/codar-map/live) is moved off raw sigmondb, or
--      retired.  On 2026-12-01 it still reads sigmondb.arrival, attribution, capture,
--      set_aside, solution, transmitter, waveform and fleet.station_map.
--   4. The check below returns no rows for at least 24 h after steps 2 and 3.
--
-- CHECK (run as an admin; read-only).  Who still reads the raw tables as public_web:
--   SELECT normalized_query_hash, count(), max(event_time),
--          groupUniqArray(3)(http_referer), any(substring(query, 1, 160))
--   FROM system.query_log
--   WHERE user = 'public_web' AND event_date >= today() - 1 AND type = 'QueryFinish'
--     AND arrayExists(t -> startsWith(t, 'sigmondb.') OR startsWith(t, 'fleet.'), tables)
--   GROUP BY normalized_query_hash ORDER BY count() DESC;
--
-- APPLY (as an admin; public_web lives in local_directory storage, so GRANT and REVOKE work):
--   clickhouse-client --multiquery < sigmondb/sql/public_web_grants.sql
--   clickhouse-client -q "SHOW GRANTS FOR public_web"
-- Expect exactly the four GRANT lines at the end of this file.  Idempotent: a second run
-- changes nothing.  To undo, re-grant the eight revoked tables.
--
-- The export (sigmondb export, as public_web) reads only sigmondb_public and keeps working.

REVOKE SELECT ON sigmondb.arrival FROM public_web;
REVOKE SELECT ON sigmondb.attribution FROM public_web;
REVOKE SELECT ON sigmondb.capture FROM public_web;
REVOKE SELECT ON sigmondb.set_aside FROM public_web;
REVOKE SELECT ON sigmondb.solution FROM public_web;
REVOKE SELECT ON sigmondb.transmitter FROM public_web;
REVOKE SELECT ON sigmondb.waveform FROM public_web;
REVOKE SELECT ON fleet.station_map FROM public_web;

-- What stays: the public sigmondb tables, and WD's public data the pages and wspr.live
-- users read.  Re-granting an existing grant is a no-op.  sigmondb_public.* covers every table
-- there, those a later job adds included (iono_model_hourly, sigmondb/iono_model.py).
GRANT SELECT ON sigmondb_public.* TO public_web;
GRANT SELECT ON web.* TO public_web;
GRANT SELECT ON wspr.* TO public_web;
GRANT SELECT ON wsprdaemon.* TO public_web;
