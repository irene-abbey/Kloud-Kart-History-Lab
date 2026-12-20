# Data findings: Kloud Kart raw exports

Every count below comes from the full two-year history generated for cohort `cohort_1` (107,493,893 events reported by the generator; 2.16 GB of Parquet). The checks were first written and run on a 2% development copy (`--scale 0.02`), then rerun on the full history. Evidence for each finding is in `work/notebooks/explore.ipynb`, under the question named in **How found**.

## Summary

- **The problems that would most change Nana's decision:** November 2025 was exported twice, so 220,811 order lines would count double (finding 1); the platform switch in July 2025 renamed views and cart adds, so a script looking for the old names sees none after it (finding 2); one reseller account is 35.4% of all order value and up to 60% of a single promotion's revenue (finding 16); and 1,884 app order lines in flash sale FS2603A recorded a 0.00 discount (finding 4).
- **17 problems in all.** Findings 1 to 15 are ranked by how much they would distort the promotion results. Findings 16 and 17 were found later, in a second round of checks, and are numbered after them so that the numbers quoted in the code and the decision notes stay the same; by size, finding 16 belongs with the first three. Each has the count, how it was found, its effect if missed, and the fix the pipeline applies.
- **8 things that looked wrong but aren't,** with the reason each is correct.
- **8 things the data cannot settle,** each with who holds the answer.
- **Every raw row is accounted for:** 5,310,290 order lines and 107,923,388 events are each either in a curated table or rejected with a reason (Row reconciliation).

## Sources examined

- **Orders:** 25 Parquet exports, 24 of them monthly (`export_date=YYYY-MM-02`) and one extra dated `2026-01-05` (finding 1), one row per order line. 5,310,290 rows, with order times from 1 October 2024 00:01 to 30 September 2026 23:59.
- **Old clickstream:** the storefront before the platform switch, one file per month in `year=/month=` folders, up to 12 July 2025. 35,338,244 rows.
- **New clickstream:** the storefront after the switch, in `ingest_date=` folders from 13 July 2025: 96 small files a day until 13 October 2025, then about one a day. 72,585,144 rows.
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

### 5. App orders were stamped an hour late for 14 months

- **What:** for app orders placed from March 2025 to April 2026, `order_ts` is 60.1 to 61.0 minutes after the purchase event (median 60.7). Every other channel and month, and the app before and after, is 0.1 to 1.0 minutes after (median 0.7). The app's clock was put right during May 2026 (May's median 0.7, its largest gap 61.0). The gap is a whole hour plus the usual delay, so the app's order clock ran an hour ahead; the event clock agrees with the other channels.
- **How found:** joining purchase events to their orders on `order_id`, then the gap by channel and month. (Notebook: *split by channel and month, is the gap between the purchase event and the order time the same everywhere*.) A first check over all orders together showed only an average of 13 to 17 minutes, which hid that the gap is two separate groups.
- **Effect if uncaught:** a flash sale lasts two hours. Timed by `order_ts`, about half of each sale's app orders fall outside it, and app orders from the hour before a sale fall inside. The sale is understated and its baseline hours are shifted.
- **Fix:** every sale is timed by its purchase event (ADR-001), so the pipeline's results are not affected. Orders with no purchase event would fall back to `order_ts`; there are none (Row reconciliation).

### 6. Most months' pending orders are never updated

- **What:** 554,092 curated order lines, 11% of all lines, are `pending` (585,104 in the raw exports, which also hold the 31,012 November lines the second export replaced). Each month was exported once, on the 2nd of the next month, so a line pending then stays pending. Only November got a second export, where 28,123 of the 31,012 changed lines (91%) turned out delivered.
- **How found:** counting `status` values, and comparing the two November exports. (Notebook: *how did the statuses change* and *what values do the text columns hold*.)
- **Effect if uncaught:** if pending counts as revenue, some cancelled and returned orders count as sales; if it doesn't, real sales are missed. Late-month orders, and so late-month promotions, are affected most.
- **Fix:** decided in ADR-001 (revenue is delivered lines only; pending is shown beside it), using the November evidence, and listed in the memo as something that couldn't be verified.

### 7. Customer ids changed type and format in July 2025

- **What:** in order exports up to 2 July 2025, `customer_id` is a whole number. From the 2 August 2025 export (July's orders), it is text: `C` followed by 7 digits (for example `C0123456`, a made-up id). All 3,715,518 text ids follow that format.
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

- **What:** from 13 July to 13 October 2025 the new platform wrote 96 small files a day; after that, about one a day. The whole history is 9,255 Parquet files in 2.16 GB (the generator's count), an average of about 230 KB per file; 9,229 of them are clickstream files, the count `load_events` lists.
- **How found:** listing and counting the files, and the generator's own summary. (Folder exploration in the terminal.)
- **Effect if uncaught:** no effect on the numbers, but reading many small files is slow. This matters for the runtime targets.
- **Fix:** write the curated tables as fewer, larger files, and compact them in the maintenance job.

### 14. Two price units

- **What:** old events store `price_ghs` in cedis; new events store `price_pesewas` in pesewas. Divided by 100, new prices match the old prices and the list prices.
- **How found:** comparing average prices per product on both platforms with `list_price_ghs`. (Notebook: *is dividing pesewas by 100 right*.)
- **Effect if uncaught:** any measure built on event prices would be 100 times too large after the switch. Revenue comes from the orders, so Nana's revenue figures are not affected directly.
- **Fix:** divide `price_pesewas` by 100.

### 15. Monthly exports do not end exactly at midnight

- **What:** for the orders of May 2025 to March 2026 (export dates 2025-06-02 to 2026-04-02), each export also holds orders stamped up to about one hour after midnight on the first day of the next month (for example, the October 2025 export ends at 2025-11-01 00:20:22). Every other export ends before midnight. No order line appears in two neighbouring exports, so nothing is double counted at these edges. These are the months of the app's hour-late clock (finding 5): an app order placed in the last hour of a month is stamped after midnight but exported with its own month, which is the most likely cause.
- **How found:** the first and last `order_ts` of each `export_date` in the loaded order lines table, after the order lines job ran on the dev sample. On dev, 2 November order lines sit in the October export, and 1 order line dated 1 December sits in both November exports.
- **Effect if uncaught:** a job that rebuilds one month by reading only that month's export folder would miss the orders placed just after midnight on the 1st, and would wrongly include the first hour of the next month.
- **Fix:** decide the month from `order_ts`, not from the export folder, and read every export when rebuilding one month. The order lines job already does both.

### 16. One reseller account is a third of all order value

- **What:** one customer account (its id is in `RESELLER_CUSTOMER_IDS`, `schemas.py`) has 35,637 order lines, 29,668 of them with 50 or more units (up to 200), worth GHS 2,251,787,242: 35.4% of the value of all order lines. The next largest customers are 0.1% each, and no one else has a line of 50 units or more. Inside promotion hours the account bought 842 orders worth GHS 134.0 million delivered, 35.4% of all delivered revenue in those hours, during all 74 promotions; it was most of the revenue in some sales (60.5% of FS2506C, 56.9% of FS2602A, 52.2% of FS2605B). It buys inside promotion windows at the same rate as everyone else: 7.4% of its delivered value, and 7.4% of everyone else's.
- **How found:** order value by customer, then the share of each promotion's delivered revenue, timed by the purchase event as in the pipeline. (Notebook: *do a few customers make up a large share of what was sold*, and the follow-up in the same cell.)
- **Effect if uncaught:** a promotion's lift compares its hours with the same hours in earlier weeks. A few bulk orders landing in a sale, or in one baseline week, can move its revenue lift more than every ordinary shopper together, so many lifts would describe one buyer's timing. Since the account buys inside promotions no more often than outside them, its orders there are not a response to the promotion.
- **Fix:** the rows stay in `order_lines`; `promo_performance` leaves the account out of its orders, revenue, discounts and lifts and reports what it left out in `reseller_orders` and `reseller_revenue_ghs` (ADR-001).

### 17. Lines bought at a sale price with no discount recorded

- **What:** 55,568 order lines have no promo code and a 0.00 discount, yet the purchase event shows a lower price than the order line's unit price. 55,313 of them (99.5%) were bought inside a promotion window, and every figure that follows is for those 55,313: most are in Black Friday 2025 (2,716) and 2024 (1,956), then flash sales such as FS2512A (1,189) and FS2512B (1,092); the difference between the two prices adds up to GHS 20,614,293; they are on every channel (app 23,950, web 25,884, WhatsApp 5,479) and in every status (43,701 delivered, 6,999 pending, 2,875 cancelled, 1,738 returned).
- **How found:** joining each order line to its purchase event and comparing the event's price with the line's unit price, for lines with no code and no discount, then which promotion window each falls in. (Notebook: *apart from the flash sale Finance corrected, are there order lines bought inside a promotion at a lower price*.)
- **Effect if uncaught:** if these shoppers paid the purchase-event price, the orders overstate revenue inside promotions and understate discounts by up to GHS 20.6 million, about 16 million of it on delivered lines if the difference is spread like the line counts. Promotions would look more profitable than they were. Unlike finding 4, this is not one channel or one sale, so it is not the same fault.
- **Fix:** none in the pipeline: the order line is the record of what was charged, and the data cannot say which price is right. Reported to Finance (Could not verify), and shown in the memo as the range it puts on the takings per cedi of discount.

## What looked wrong but isn't

- **`FREEGIFT` is not in the promotion calendar.** All 11,637 order lines with a promo code missing from the calendar use `FREEGIFT` (10,773 once November's second export is set aside). They are free items at 0.00 price and 0.00 discount, used throughout the two years. Every order line with a price of zero is one of them (Notebook: *do any order lines hold impossible or extreme values*), so a zero price is never a broken price. They change no revenue or discount totals, because their price and discount are 0.00. `promo_performance` counts orders and money, not items, so they add nothing to it except as part of the order they belong to.
- **Cancellations and returns.** Of the 4,535,387 settled lines, 6.0% were cancelled and 3.49% returned. The rates are the same by category, channel and month, and inside promotions as outside (6.05% and 3.49% against 6.00% and 3.49%). The products with the highest return rates (5.25% to 5.69%, on 510 to 1,086 lines) are within what chance gives across 1,200 products. Promotions do not bring more returns, so `promo_performance` needs no return columns. (Notebook: *is there a pattern in cancelled and returned lines*.)
- **Missing event prices.** Missing prices exactly equal the number of `search` events on both platforms (2,210,237 old, 4,541,088 new). A search isn't about one product, so it has no price.
- **Missing customer ids on the old platform.** They are views, searches, cart adds and wishlists only, never purchases: guests browsing before logging in.
- **Time with and without a time zone.** The old events and orders store times without a time zone, the new events with one. Purchase-to-order gaps show no whole-hour shift, so all sources use the same clock (UTC, which is Ghana time).
- **Category `ALL`.** It matches no product category because it means the whole store. Both Black Fridays use it.
- **A suspected overlap between the platforms in July 2025.** There is none: no shared event ids, and the old platform ends before the new one starts.
- **Black Friday lasts 24 hours.** Unlike the two-hour flash sales, `BLACKFRI24` and `BLACKFRI25` run all day, so their comparison window is 24 hours.

## Could not verify

- **What pending orders finally became.** 554,092 curated order lines (11%) are still pending in the latest export of their month; for every month except November that is the only export. Holder: the order system team, which has today's status of every order. We cannot get it from the exports because each month was exported once, two days after it ended. Cost: 45.3 million cedis of promotion takings is reported separately as pending, and Black Friday 2024's result cannot be judged (7.6 million cedis pending).
- **Which orders the 5 refunds belong to.** Their order ids have 11 characters and match no order (finding 11). Holder: Finance, who raised them. Cost: small; the 5 refunds are applied nowhere and listed for Finance.
- **Why 12 and 13 July 2025 have almost no activity** (finding 9): a planned switch-over, an outage, or lost data. Holder: the platform team. Cost: the two days are left out of every baseline. If sales happened but were not recorded, July 2025's figures are too low.
- **Margins by category.** The exports hold prices and discounts, not costs. Holder: Finance. Cost: the memo can say which promotions brought in more takings than the discounts given away, not which made a profit.
- **Why the app's order clock ran an hour ahead from March 2025 to April 2026** (findings 5 and 15). Holder: the app team. Cost: none to the results, because the pipeline times sales by the purchase event, but any other report built on `order_ts` for those months is off by an hour.
- **Which price the shoppers in finding 17 paid.** Holder: Finance, with the payment records. Cost: up to GHS 20.6 million of revenue inside promotions, and the same amount of discount, is uncertain; the memo gives the range.
- **Whether the reseller account is a reseller on agreed terms** (finding 16). Holder: the sales team. Cost: if the account does respond to promotions, the lifts leave out some real effect; its purchases in each window are kept in their own columns.
- **Product launch dates.** 403 order lines and 1,864 events are for products before their `launched_on` date (for example, product 11188 was first ordered on 14 October 2024 but is listed as launched on 11 January 2026). Holder: the catalogue team. Cost: none to the results, because the pipeline does not use `launched_on`; it should not be used to filter sales until it is corrected. (Notebook: *are any order lines or events dated before their product was launched*.)

## Row reconciliation

From the full-history runs listed in the README (Tested on), each checked by the `reconcile` stage, and the same in every earlier run since 14 December: every raw row is either in a curated table or in `rejected_rows` with its reason.

- **Orders:** 5,310,290 raw rows = 5,089,479 curated order lines + 220,811 rejected. All 220,811 rejected are November 2025's first export, superseded by the later export (finding 1). The curated count is exactly the one predicted before the pipeline was built.
- **Events:** 107,923,388 raw rows = 107,493,310 curated events + 430,078 rejected.
  - 429,495 rejected as repeated copies (finding 3).
  - 583 rejected as outside the history period: 113 old-platform events on 30 September 2024 and 470 new-platform events on 1 October 2026 (finding 10). None of them was also a repeat, so the two reasons add up exactly.
  - Old platform: 35,338,244 − 113 = 35,338,131 curated. New platform: 72,585,144 − 429,495 − 470 = 72,155,179 curated. Together, 107,493,310.
  - The generator reported 107,493,893 events; the curated table holds exactly that number minus the 583 outside the period.
- **Corrections:** 1,891 rows = 1,884 applied + 7 rejected: 5 refunds whose order ids don't exist (finding 11) and 2 copies of corrections listed twice (finding 12). No promotion line is left with a 0.00 discount (finding 4).
- **`rejected_rows` holds 650,896 rows:** 220,811 + 430,078 + 7.
- **Orders and the clickstream agree:** every purchase event has a matching order line, and every order has a purchase event.
