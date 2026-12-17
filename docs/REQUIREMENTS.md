# Inventory at daily close

A fictional international retailer tracks sellable units across warehouses and distribution centres. All inputs are synthetic. One unit has the same meaning at both ends of a transfer. Daily reporting uses UTC across sales channels. No reservations, damaged returns, in-transit delay, currency valuation or demand forecasts are modelled. Available units equal closing on-hand units.

## People and decisions

| User story | Acceptance condition | Check |
|---|---|---|
| As a warehouse lead I need stock by item and site, including quiet days, so I can investigate shortages. | Exactly one row per eligible SKU, warehouse and UTC date. Carry the previous close forward and expose negative quantities. | 01, 11 |
| As a buyer I need actionable low and high stock by site. | Compare each close with its unique policy. Sum excess units by site. Never sum stock across dates. | 11 |
| As an analyst I need a history of movement and corrections. | Break out receipts, sales, returns, signed adjustments and both transfer directions. Revise every affected day following a late sale. | 03, 11, 12 |
| As an auditor I need an explanation for every input. | Classify each source occurrence once and relate all movement legs to accepted event IDs. | 08–10 |
| As an operator I need a retry to be safe and measurable. | A failed write leaves the last good version available. Retry and rebuild produce the same rows. | 12–17 |

## Calculation contract

Start at zero for the first day of full history. A backfill needs the preceding valid close or a rebuild from inception. Policy keys define the reporting population, including inactive days. Limit the calendar to the requested inclusive interval. Use UTC event date for accounting and ingestion time for arrival. A sale with an earlier event date than its arrival date is late. Use whole units, 64-bit sums and fail on overflow.

- Opening equals yesterday's closing. Net change equals receipts + returns + transfer in − sales − transfer out + signed adjustments. Closing equals opening + net change. A sale is outgoing stock. Do not subtract transfers twice.
- Stockout means closing ≤ 0. Negative means closing < 0 and requires investigation. Never clip closing. Reorder when closing ≤ reorder_point, recommending target_stock − closing units, otherwise zero. Excess units equal max(0, closing − max_stock). Policies must satisfy 0 ≤ reorder_point < target_stock ≤ max_stock.
- Example policy (3, 8, 12) recommends 5 at a close of 3. A close of −1 recommends 9 and raises both flags. A close of 14 has 2 excess units. Compare daily net change and end-of-day snapshots for trends.
- Across sites, internal transfers sum to zero per event and SKU. Source occurrences = accepted events + identical duplicates + quarantined occurrences. A replay of an already ingested batch does not create new occurrences. Movement rows = accepted events + accepted transfers. Check uniqueness before joining and match row counts afterwards.

## Worked example for SKU-1

| Arrivals so far | Day 1 A | Day 1 B | Day 2 A | Day 2 B |
|---|---:|---:|---:|---:|
| Receive 10 at A, sell 3 at A, transfer 2 from A to B, return 1 at B on day 2 | 5 | 2 | 5 | 3 |
| Same transfer ID and business payload delivered again | 5 | 2 | 5 | 3 |
| Additional day 1 sale of 1 at A arrives after day 2 | 4 | 2 | 4 | 3 |

Day 1 starts with 10 − 3 − 2 = 5 at A and 0 + 2 = 2 at B. Day 2 opens with those balances. The return raises B to 3. After correction A carries 4 into day 2. Network totals change from 7 and 8 to 6 and 7.

## Source dictionary and planned mapping

Inputs use UTF-8 identifiers, UTC timestamps with Z and integer quantities. Required unless specified. Preserve original source and record position before parsing. The mapping describes intended Spark outputs.

| Source and grain | Fields and checks | Target |
|---|---|---|
| Categories, one per category | category_id, category_name strings | Product lookup |
| Suppliers, one per supplier | supplier_id, supplier_name, country strings | Supplier dimension |
| Products, one per SKU | sku, product_name, category_id, supplier_id strings with valid references | Product dimension enriched with category |
| Facilities, one per site | warehouse_id, country, facility_type strings | Warehouse dimension |
| Policy, one per SKU and site | sku, warehouse_id strings, reorder_point, target_stock, max_stock integers | Eligible daily keys and Gold thresholds |
| Events, one occurrence per source row | event_id, sku, warehouse_id, kind strings, quantity long, event_ts, ingested_at timestamps, destination_id nullable string, channel nullable string | Bronze original plus batch_id, source path, row position, load time and content digest. Silver accepted events or reason-coded exclusions. |
| Silver legs, one per event_id and leg | warehouse_id, sku, event_date date, kind, leg string, delta signed long | Daily totals by SKU and site, joined to the policy calendar |
| Gold daily, one per date, SKU and site | opening, receipts, sales, returns, transfer_in, transfer_out, adjustments, net_change, closing, reorder_units, excess_units longs, stockout, negative, reorder booleans | Stock snapshots, trend and exception queries |

Receipt and return add positive quantities. Sale subtracts a positive quantity and requires a channel. Adjustment adds a signed nonzero quantity. Transfer requires positive units and a different eligible destination. Emit a negative source leg and positive destination leg as one validated pair. Other kinds forbid a destination. Reject unknown kinds, malformed or missing required fields, invalid keys and future event times relative to arrival. Stop publication for duplicate dimension keys or invalid policy bounds.

## Operating constraints

Use a single offline machine after setup. Default to tiny data, bound parallelism and require explicit opt-in for scale. Check free memory and disk before large runs. Do not bring large rows to the Python driver. Track source counts, latency, rejections and run outcomes. Keep generated data, credentials and runtime files outside Git. No external service dependencies or cluster performance claims.
