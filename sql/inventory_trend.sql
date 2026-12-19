-- Network stock and flow. Internal transfers must cancel on every date.
SELECT event_date, sum(opening) AS opening_units,
       sum(receipts) AS receipts, sum(sales) AS sales,
       sum(returns) AS returns, sum(adjustments) AS adjustments,
       sum(transfer_in) - sum(transfer_out) AS transfer_net,
       sum(net_change) AS net_change, sum(closing) AS closing_units,
       count_if(stockout) AS stockout_pairs
FROM {daily}
GROUP BY event_date
ORDER BY event_date
