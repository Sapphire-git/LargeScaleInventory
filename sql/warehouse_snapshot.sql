-- One row per site for one closing date. Never add closing balances across dates.
SELECT event_date, warehouse_id, count(*) AS eligible_skus,
       sum(closing) AS on_hand_units,
       count_if(stockout) AS stockout_skus,
       count_if(negative) AS negative_skus,
       count_if(reorder) AS reorder_skus,
       sum(reorder_units) AS reorder_units,
       sum(excess_units) AS excess_units
FROM {daily}
WHERE event_date = :as_of
GROUP BY event_date, warehouse_id
ORDER BY excess_units DESC, warehouse_id
