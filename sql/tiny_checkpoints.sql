-- Bounded proof for the fixed tiny source only. No conflicting IDs in this fixture.
-- Each checkpoint sees its own prefix of the arrival stream.
WITH arrivals AS (
    SELECT *, CASE batch_id
        WHEN 'tiny-base' THEN 1
        WHEN 'tiny-replay' THEN 2
        WHEN 'tiny-late' THEN 3
        ELSE raise_error('Unexpected tiny batch')
    END AS arrived
    FROM {events}
),
unique_events AS (
    SELECT DISTINCT checkpoint, event_id, sku, warehouse_id, destination_id,
           kind, quantity, channel, event_ts
    FROM arrivals
    LATERAL VIEW explode(sequence(arrived, 3)) stages AS checkpoint
),
movements AS (
    SELECT checkpoint, sku, to_date(to_timestamp(event_ts)) AS event_day,
           leg.site AS warehouse_id, leg.units AS delta
    FROM unique_events
    LATERAL VIEW explode(
        CASE WHEN kind = 'transfer' THEN array(
            named_struct('site', warehouse_id, 'units', -quantity),
            named_struct('site', destination_id, 'units', quantity)
        ) ELSE array(named_struct('site', warehouse_id, 'units',
            CASE WHEN kind = 'sale' THEN -quantity
                 WHEN kind IN ('receipt', 'return') THEN quantity
                 ELSE raise_error('Unexpected tiny event kind') END
        )) END
    ) legs AS leg
),
grid AS (
    SELECT checkpoint, sku, warehouse_id, event_day
    FROM {policies}
    CROSS JOIN (VALUES (1), (2), (3)) AS stages(checkpoint)
    CROSS JOIN (VALUES (DATE '2026-01-01'), (DATE '2026-01-02')) AS days(event_day)
),
daily AS (
    SELECT checkpoint, sku, warehouse_id, event_day,
           coalesce(sum(delta), 0) AS net_change
    FROM grid LEFT JOIN movements USING (checkpoint, sku, warehouse_id, event_day)
    GROUP BY checkpoint, sku, warehouse_id, event_day
)
SELECT checkpoint, sku, event_day, warehouse_id, net_change,
       sum(net_change) OVER (
           PARTITION BY checkpoint, sku, warehouse_id ORDER BY event_day
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS closing
FROM daily
ORDER BY checkpoint, event_day, warehouse_id
