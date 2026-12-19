-- Bind validated Silver DataFrames and two inclusive UTC dates through daily_inventory.
WITH calendar AS (
    SELECT explode(sequence(:first_day, :last_day, INTERVAL 1 DAY)) AS event_date
),
totals AS (
    -- Prior postings seed the first opening, never the first day's activity.
    SELECT sku, warehouse_id, greatest(event_date, :first_day) AS event_date,
           sum(CASE WHEN event_date < :first_day THEN delta ELSE 0 END) AS prior,
           sum(CASE WHEN event_date >= :first_day THEN delta ELSE 0 END) AS net_change,
           count_if(event_date >= :first_day) AS movement_count,
           sum(CASE WHEN event_date >= :first_day AND leg = 'receipt' THEN delta ELSE 0 END) AS receipts,
           sum(CASE WHEN event_date >= :first_day AND leg = 'sale' THEN -delta ELSE 0 END) AS sales,
           sum(CASE WHEN event_date >= :first_day AND leg = 'return' THEN delta ELSE 0 END) AS returns,
           sum(CASE WHEN event_date >= :first_day AND leg = 'adjustment' THEN delta ELSE 0 END) AS adjustments,
           sum(CASE WHEN event_date >= :first_day AND leg = 'transfer_in' THEN delta ELSE 0 END) AS transfer_in,
           sum(CASE WHEN event_date >= :first_day AND leg = 'transfer_out' THEN -delta ELSE 0 END) AS transfer_out
    FROM {legs}
    WHERE event_date <= :last_day
    GROUP BY sku, warehouse_id, greatest(event_date, :first_day)
),
spine AS (
    SELECT sku, warehouse_id, event_date, reorder_point, target_stock, max_stock,
           coalesce(prior, 0) AS prior, coalesce(net_change, 0) AS net_change,
           coalesce(movement_count, 0) AS movement_count,
           coalesce(receipts, 0) AS receipts, coalesce(sales, 0) AS sales,
           coalesce(returns, 0) AS returns, coalesce(adjustments, 0) AS adjustments,
           coalesce(transfer_in, 0) AS transfer_in, coalesce(transfer_out, 0) AS transfer_out
    FROM {policies} CROSS JOIN calendar
    LEFT JOIN totals USING (sku, warehouse_id, event_date)
),
balances AS (
    SELECT *, sum(prior + net_change) OVER (
        PARTITION BY sku, warehouse_id ORDER BY event_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS closing
    FROM spine
)
SELECT event_date, sku, warehouse_id, closing - net_change AS opening,
       receipts, sales, returns, adjustments, transfer_in, transfer_out,
       movement_count, net_change, closing,
       closing <= 0 AS stockout, closing < 0 AS negative,
       reorder_point, target_stock, max_stock, closing <= reorder_point AS reorder,
       CASE WHEN closing <= reorder_point THEN target_stock - closing ELSE 0 END AS reorder_units,
       CASE WHEN closing > max_stock THEN closing - max_stock ELSE 0 END AS excess_units
FROM balances
