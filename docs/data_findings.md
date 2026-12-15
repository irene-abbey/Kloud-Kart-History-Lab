# Data findings: Kloud Kart raw exports

Every count below comes from the full two-year history generated for cohort `cohort_1` (107,493,893 events reported by the generator; 2.16 GB of Parquet). The checks were first written and run on a 2% development copy (`--scale 0.02`), then rerun on the full history. Evidence for each finding is in `work/notebooks/explore.ipynb`, under the question named in **How found**.

## Summary

- **The three problems that would most change Nana's decision:** November 2025 was exported twice, so 220,811 order lines would count double (finding 1); the platform switch in July 2025 renamed views and cart adds, so a script looking for the old names sees none after it (finding 2); and 1,884 app order lines in flash sale FS2603A recorded a 0.00 discount (finding 4).
- **15 problems in all,** ranked below by how much they would distort the promotion results. Each has the count, how it was found, its effect if missed, and the fix the pipeline applies.
- **7 things that looked wrong but aren't,** with the reason each is correct.
- **5 things the data cannot settle,** each with who holds the answer.
- **Every raw row is accounted for:** 5,310,290 order lines and 107,923,388 events are each either in a curated table or rejected with a reason (Row reconciliation).

## Sources examined

- **Orders:** 25 monthly Parquet exports, `export_date=YYYY-MM-02`, one row per order line. 5,310,290 rows, with order times from 1 October 2024 00:01 to 30 September 2026 23:59.
- **Old clickstream:** the storefront before the platform switch, one file per month in `year=/month=` folders, up to 12 July 2025. 35,338,244 rows.
- **New clickstream:** the storefront after the switch, in `ingest_date=` folders with 96 small files a day, from 13 July 2025. 72,585,144 rows.
- **Products:** one Parquet file, one row per product.
- **Promotions:** marketing's calendar, CSV, 74 rows: 72 two-hour flash sales (`FS`) and 2 Black Fridays (`BLACKFRI24`, `BLACKFRI25`).
- **Corrections:** Finance's list, CSV, 1,891 rows.

## Findings, ranked by danger to the promotion decision

### 1. November 2025 was exported twice

- **What:** a second export dated 5 January 2026 holds all of November 2025's order lines again. Both exports have 220,811 rows, and every order line appears in both. The only column that differs is `status`, on 31,012 lines: all changed from `pending` to a final status (28,123 `delivered`, 1,751 `cancelled`, 1,138 `returned`).
- **How found:** the 25th order export had no month of its own. Its `order_ts` range (1 November to 1 December 2025) showed it was November, and a join on `order_id` and `line_no` showed every line in both exports. (Notebook: *the 5 January 2026 export holds November's orders*, and the two cells after it.)
- **Effect if uncaught:** every November order line counts twice, including Black Friday 2025 (`BLACKFRI25`, 28 November). Black Friday's orders and revenue would look twice as large, and its lift over ordinary days would be overstated. Using the first export instead of the second would also count 31,012 lines as pending that were later delivered, cancelled or returned.
- **Fix:** keep one row per order line: the one with the latest `exported_at`.

### 2. The two platforms name events differently

- **What:** the old platform records `page_view` (26,462,803) and `cart_add` (3,610,649); the new one records `view` (54,353,439) and `add_to_cart` (7,415,279). `search`, `purchase` and `wishlist` are the same on both.
- **How found:** counting the values of `event_type` on each platform. (Notebook: *what values do the text columns hold*.)
- **Effect if uncaught:** any count of views or cart adds by event name misses one platform entirely. Every promotion before the switch (October 2024 to July 2025, including Black Friday 2024) would show no views or cart adds, or would be compared with ordinary days counted under different names.
- **Fix:** map both platforms to one set of names, recorded in one place in the pipeline.

### 3. The new platform re-sent batches of events

- **What:** 429,495 rows in the new clickstream repeat an `event_id` already present. Every repeat is an exact copy; only the `ingest_date` folder differs (for example, events from 10 February 2026 appear again in the 16 February 2026 folder). All 429,495 repeats are events dated February 2026: one re-sent batch, not a problem spread across the year. The old platform has no repeats, and no event id appears on both platforms.
- **How found:** the event files hold 107,923,388 rows, but the generator reported 107,493,893 events; the difference, 429,495, equals the repeated ids. Comparing distinct full rows showed one version per repeated id. (Notebook: *where are the extra event rows* and *are the repeats exact copies*.) The month of every repeat comes from the pipeline's `rejected_rows` table after the full run.
- **Effect if uncaught:** views, cart adds and purchases on the re-sent days count twice, inflating any promotion or ordinary day that falls in them. Here that can only be February 2026: its three flash sales (FS2602A, FS2602B, FS2602C) and any baseline hours on the re-sent days. Counting by folder date would also put the copies on the wrong day.
- **Fix:** keep one row per `event_id`, and date events by `event_ts`, never by folder.

### 4. A flash sale's app discounts were not recorded

- **What:** 1,884 order lines used a promotion but recorded a discount of 0.00, all on the app and all in one flash sale, `FS2603A` (March 2026). Finance's 1,886 promo corrections cover all 1,884 lines with corrected discounts.
- **How found:** joining the promo corrections to the orders, then counting promotion lines with a 0.00 discount and checking none were left without a correction. (Notebook: *are the promo discount corrections what Finance says* and *do other promotion lines have a 0.00 discount*.)
- **Effect if uncaught:** revenue net of discount for `FS2603A` is overstated by the missing discounts, so that sale looks more profitable than it was. This is exactly the Marketing against Finance disagreement Nana has to settle.
- **Fix:** apply Finance's corrections with a MERGE, keeping the before and after figures through table history.

### 5. Orders are recorded up to an hour after the purchase

- **What:** on both platforms, the order's `order_ts` comes between 5 seconds and 61 minutes after the purchase event's `event_ts`; on average 13.0 minutes (old) and 16.8 minutes (new).
- **How found:** joining purchase events to their orders on `order_id` and comparing the two times. (Notebook: *do both platforms record time on the same clock as the orders*.)
- **Effect if uncaught:** a flash sale lasts two hours. A purchase made inside the window can have an order time after it ends, so using `order_ts` alone would move late purchases out of the sale and understate it.
- **Fix:** a decision to record in an ADR: which time decides whether a sale happened inside a promotion window.

### 6. Most months' pending orders are never updated

- **What:** 585,104 order lines, 11% of all lines, are `pending`. Each month was exported once, on the 2nd of the next month, so a line pending then stays pending. Only November got a second export, where 28,123 of the 31,012 changed lines (91%) turned out delivered.
- **How found:** counting `status` values, and comparing the two November exports. (Notebook: *how did the statuses change* and *what values do the text columns hold*.)
- **Effect if uncaught:** if pending counts as revenue, some cancelled and returned orders count as sales; if it doesn't, real sales are missed. Late-month orders, and so late-month promotions, are affected most.
- **Fix:** a decision to record in an ADR, using the November evidence, and listed in the memo as something that couldn't be verified.

### 7. Customer ids changed type and format in July 2025

- **What:** in order exports up to 2 July 2025, `customer_id` is a whole number. From the 2 August 2025 export (July's orders), it is text: `C` followed by 7 digits, for example `C0228277`. All 3,715,518 text ids follow that format.
- **How found:** reading `customer_id` from all exports together failed. Reading each export alone showed the type change, and a pattern check showed the format. (Notebook: *which exports store customer_id as a whole number and which as text* and the two cells after it.)
- **Effect if uncaught:** the orders can't be read together at all. If read separately and combined as text, the same customer appears as two people before and after July, so repeat customers and distinct-customer counts are wrong.
- **Fix:** remove the `C` and convert to a whole number. Confirmed: after this, the customer on all 1,943,332 matching orders equals the customer on the purchase event.

### 8. The two platforms mark guests differently

- **What:** the old platform leaves `customer_id` empty for guests (11,048,623 events); the new platform uses `0` (22,725,749 events).
- **How found:** counting missing values, then the most common customer ids on the new platform. (Notebook: *who are the old events with no customer*.)
- **Effect if uncaught:** all new-platform guests would count as one customer with id 0, distorting any count of distinct shoppers in a promotion.
- **Fix:** turn `0` into empty, so guests are marked the same way on both platforms.

### 9. Almost no activity on 12 and 13 July 2025

- **What:** the old platform's last event is 12 July 2025 at 00:35 and the new platform's first is 13 July 2025 at 23:16, so the clickstream is almost empty for two days. Only 71 order lines were placed on 12 and 13 July, against an average of about 6,970 a day.
- **How found:** the first and last event time on each platform, then counting orders on the gap days. (Notebook: *where are the extra event rows*, *what happened on 12 and 13 July 2025* and *events outside each platform's dates*.)
- **Effect if uncaught:** if those days were used as ordinary days to compare a promotion against, the comparison would be against near-zero activity, making promotions look far better than they were. The nearest promotion is `FS2507C` on 11 July 2025.
- **Fix:** exclude 12 and 13 July 2025 from comparison days.

### 10. Events dated outside the history period

- **What:** 583 events fall outside 1 October 2024 to 30 September 2026: 113 old events on 30 September 2024 (from 23:19) and 470 new events on 1 October 2026 (to 00:25). The earliest are guest page views. Orders stay exactly inside the period. Both platforms also have events up to about 45 minutes either side of the switch (258 old events on 12 July, 87 new events on 13 July); those are inside the period and are kept.
- **How found:** the first and last event time on each platform, then counting events past each boundary. Times are in UTC, which is Ghana time, so this is not a time zone shift. (Notebook: *events outside each platform's dates*.)
- **Effect if uncaught:** small, but the totals would include activity from outside the period Nana asked about.
- **Fix:** keep events from 1 October 2024 to 30 September 2026 and count the rest as rejected, with the reason.

### 11. Refund corrections point to orders that don't exist

- **What:** 5 of Finance's 1,891 corrections have the reason `customer complaint refund` and an 11-character order id (8 digits, like `KK-94277295`). Every one of the 5,310,290 order lines has a 10-character order id.
- **How found:** the corrections-to-orders link check, then counting order id lengths. (Notebook: *what are the broken rows* and *do the refund order ids exist in any form*.)
- **Effect if uncaught:** applying them silently does nothing; dropping them silently loses Finance's records. A refund is also not a missing promotion discount, so applying it as a discount would wrongly reduce a promotion's revenue.
- **Fix:** don't apply them; keep them as rejected corrections with the reason, and list them for Finance.

### 12. Two corrections are listed twice

- **What:** 2 order lines appear twice in Finance's list (`KK-2978437` line 1 and `KK-2978815` line 1), so 1,886 promo corrections cover 1,884 lines. The copies are identical.
- **How found:** counting corrections per order line. (Notebook: *why are there more promo corrections than zero-discount lines* and the cell after it.)
- **Effect if uncaught:** a MERGE fails when one row matches two corrections, or applies the same correction twice.
- **Fix:** keep one correction per order line before merging.

### 13. The new platform writes thousands of small files

- **What:** about 96 files a day. The whole history is 9,255 Parquet files in 2.16 GB, an average of about 230 KB per file.
- **How found:** listing and counting the files, and the generator's own summary. (Folder exploration in the terminal.)
- **Effect if uncaught:** no effect on the numbers, but reading many small files is slow. This matters for the runtime targets.
- **Fix:** write the curated tables as fewer, larger files, and compact them in the maintenance job.

### 14. Two price units

- **What:** old events store `price_ghs` in cedis; new events store `price_pesewas` in pesewas. Divided by 100, new prices match the old prices and the list prices.
- **How found:** comparing average prices per product on both platforms with `list_price_ghs`. (Notebook: *is dividing pesewas by 100 right*.)
- **Effect if uncaught:** any measure built on event prices would be 100 times too large after the switch. Revenue comes from the orders, so Nana's revenue figures are not affected directly.
- **Fix:** divide `price_pesewas` by 100.

### 15. Monthly exports do not end exactly at midnight

- **What:** for the orders of May 2025 to March 2026 (export dates 2025-06-02 to 2026-04-02), each export also holds orders placed up to about one hour after midnight on the first day of the next month (for example, the October 2025 export ends at 2025-11-01 00:20:22). Every other export ends before midnight. No order line appears in two neighbouring exports, so nothing is double counted at these edges.
- **How found:** the first and last `order_ts` of each `export_date` in the loaded order lines table, after the order lines job ran on the dev sample. On dev, 2 November order lines sit in the October export, and 1 order line dated 1 December sits in both November exports.
- **Effect if uncaught:** a job that rebuilds one month by reading only that month's export folder would miss the orders placed just after midnight on the 1st, and would wrongly include the first hour of the next month.
- **Fix:** decide the month from `order_ts`, not from the export folder, and read every export when rebuilding one month. The order lines job already does both.

## What looked wrong but isn't

- **`FREEGIFT` is not in the promotion calendar.** All 11,637 order lines with a promo code missing from the calendar use `FREEGIFT`. They are free items at 0.00 price and 0.00 discount, used throughout the two years. They change no revenue or discount totals. They are not flash sale results, and are left out of item counts.
- **Missing event prices.** Missing prices exactly equal the number of `search` events on both platforms (2,210,237 old, 4,541,088 new). A search isn't about one product, so it has no price.
- **Missing customer ids on the old platform.** They are views, searches, cart adds and wishlists only, never purchases: guests browsing before logging in.
- **Time with and without a time zone.** The old events and orders store times without a time zone, the new events with one. Purchase-to-order gaps show no whole-hour shift, so all sources use the same clock (UTC, which is Ghana time).
- **Category `ALL`.** It matches no product category because it means the whole store. Both Black Fridays use it.
- **A suspected overlap between the platforms in July 2025.** There is none: no shared event ids, and the old platform ends before the new one starts.
- **Black Friday lasts 24 hours.** Unlike the two-hour flash sales, `BLACKFRI24` and `BLACKFRI25` run all day, so their comparison window is 24 hours.

## Could not verify

- **What pending orders finally became.** 585,104 order lines (11%) are still pending in the only export of their month. Holder: the order system team, which has today's status of every order. We cannot get it from the exports because each month was exported once, two days after it ended. Cost: 66 million cedis of promotion takings is reported separately as pending, and Black Friday 2024's result cannot be judged (10.4 million cedis pending).
- **Which orders the 5 refunds belong to.** Their order ids have 11 characters and match no order (finding 11). Holder: Finance, who raised them. Cost: small; the 5 refunds are applied nowhere and listed for Finance.
- **Why 12 and 13 July 2025 have almost no activity** (finding 9): a planned switch-over, an outage, or lost data. Holder: the platform team. Cost: the two days are left out of every baseline. If sales happened but were not recorded, July 2025's figures are too low.
- **Margins by category.** The exports hold prices and discounts, not costs. Holder: Finance. Cost: the memo can say which promotions brought in more takings than the discounts given away, not which made a profit.
- **Why the monthly order exports run up to an hour past midnight** (finding 15). Holder: the order system team, which schedules the export. Cost: none to the results, because the pipeline dates every order by its own time, but it suggests the export runs on a different clock or a delay.

## Row reconciliation

From the full-history pipeline run `20261214T145519Z` (14 December 2026), checked by the `reconcile` stage: every raw row is either in a curated table or in `rejected_rows` with its reason.

- **Orders:** 5,310,290 raw rows = 5,089,479 curated order lines + 220,811 rejected. All 220,811 rejected are November 2025's first export, superseded by the later export (finding 1). The curated count is exactly the one predicted before the pipeline was built.
- **Events:** 107,923,388 raw rows = 107,493,310 curated events + 430,078 rejected.
  - 429,495 rejected as repeated copies (finding 3).
  - 583 rejected as outside the history period: 113 old-platform events on 30 September 2024 and 470 new-platform events on 1 October 2026 (finding 10). None of them was also a repeat, so the two reasons add up exactly.
  - Old platform: 35,338,244 − 113 = 35,338,131 curated. New platform: 72,585,144 − 429,495 − 470 = 72,155,179 curated. Together, 107,493,310.
  - The generator reported 107,493,893 events; the curated table holds exactly that number minus the 583 outside the period.
- **Corrections:** 1,891 rows = 1,884 applied + 7 rejected: 5 refunds whose order ids don't exist (finding 11) and 2 copies of corrections listed twice (finding 12). No promotion line is left with a 0.00 discount (finding 4).
- **`rejected_rows` holds 650,896 rows:** 220,811 + 430,078 + 7.
- **Orders and the clickstream agree:** every purchase event has a matching order line, and every order has a purchase event.
