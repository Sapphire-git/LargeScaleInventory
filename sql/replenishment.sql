-- A negative close needs investigation even if a purchase is recommended.
SELECT event_date, warehouse_id, sku, closing, reorder_point, target_stock,
       reorder_units, stockout, negative
FROM {daily}
WHERE event_date = :as_of AND reorder
ORDER BY negative DESC, stockout DESC, reorder_units DESC, warehouse_id, sku
