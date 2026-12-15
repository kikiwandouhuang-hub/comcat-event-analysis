SELECT event_id, time_utc, latitude, longitude, depth, mag, net
FROM quake.ods_quake_event
ORDER BY time_utc, event_id LIMIT 5;
