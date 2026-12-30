-- Input includes affected-date activity plus package context for dispatched shipments.
-- Context from other dates contributes latency, never activity in the target dates.
WITH events AS (
    SELECT *, event_timestamp::TIMESTAMPTZ AS event_at, payload_json::JSON AS payload
    FROM selected_events
), packages AS (
    SELECT package_id, event_at AS created_at FROM events WHERE event_type = 'PACKAGE_CREATED'
), dispatches AS (
    SELECT shipment_id, event_at AS dispatched_at, payload FROM events
    WHERE event_type = 'SHIPMENT_DISPATCHED'
), membership AS (
    SELECT d.shipment_id, json_extract_string(j.value, '$') AS package_id
    FROM dispatches d, json_each(d.payload, '$.package_ids') j
), latency AS (
    SELECT d.shipment_id,
           date_diff('microsecond', min(p.created_at), d.dispatched_at) / 1000000.0 AS seconds
    FROM dispatches d LEFT JOIN membership m USING (shipment_id)
    LEFT JOIN packages p USING (package_id)
    GROUP BY d.shipment_id, d.dispatched_at
)
SELECT e.facility_id, f.country, f.region,
       date_trunc('hour', e.event_at) AS window_start,
       date_trunc('hour', e.event_at) + INTERVAL 1 HOUR AS window_end,
       count(*)::BIGINT AS facility_volume_1h,
       coalesce(sum(json_extract_string(e.payload, '$.quantity')::BIGINT)
           FILTER (WHERE e.event_type = 'INVENTORY_RESERVED'), 0)::BIGINT AS reserved_units,
       coalesce(sum(json_extract_string(e.payload, '$.quantity')::BIGINT)
           FILTER (WHERE e.event_type = 'INVENTORY_RELEASED'), 0)::BIGINT AS released_units,
       count(*) FILTER (WHERE e.event_type = 'PACKAGE_CREATED')::BIGINT AS packages_created,
       count(*) FILTER (WHERE e.event_type = 'SHIPMENT_DISPATCHED')::BIGINT AS shipments_dispatched,
       avg(l.seconds) FILTER (WHERE e.event_type = 'SHIPMENT_DISPATCHED') AS avg_dispatch_latency_seconds
FROM events e JOIN reference_facilities f USING (facility_id)
LEFT JOIN latency l USING (shipment_id)
WHERE e.event_type IN ('INVENTORY_RESERVED','INVENTORY_RELEASED','PACKAGE_CREATED','SHIPMENT_DISPATCHED')
  AND e.event_at::DATE IN (SELECT day::DATE FROM affected_dates)
GROUP BY e.facility_id, f.country, f.region, window_start, window_end
ORDER BY e.facility_id, window_start;
