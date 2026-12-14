# Memo: what two years of promotions did

**To:** Nana Adjei
**From:** Irene Djagbley Abbey, data engineering
**Date:** 14 December 2026
**About:** Kloud Kart's 74 promotions, October 2024 to September 2026, for next quarter's promotion budget

## The short answer

Flash sales bring in far more than they give away. Across the 72 promotions with enough data to judge, the sales took 347 million cedis more than the same hours on ordinary weeks, after discounts, against 88 million cedis given away in discounts. That is about 4 cedis of extra takings for every cedi of discount. Whether that is profit depends on your margins, which this data does not include.

## What the two years show

- **Every flash sale beat an ordinary week, in every category.** In its two hours, a typical flash sale had between 10 and 32 times the orders of the same hours in an ordinary week, depending on the category.
- **Appliances gain the most.** About 32 times the usual orders, and 254 million cedis of extra takings for 57 million in discounts, over 18 sales.
- **Phones and accessories gain the least.** About 10 times the usual orders, and the most discount per cedi of extra takings: 19 million in discounts for 59 million extra, over 13 sales. If any category's budget is cut, this is the one to look at first.
- **Fashion and groceries sit between them.** Groceries bring small sums (6 million cedis extra over 22 sales) because grocery orders are small.
- **Black Friday is the weakest promotion for its size.** Over a whole day, it brings about 2.5 times an ordinary Friday's orders, against 10 to 32 times for a two-hour flash sale. Black Friday 2025 took about twice an ordinary Friday's takings.

## What could not be checked

- **Black Friday 2024's result is not known.** 10.4 million cedis of its orders were still marked "pending" when November's data was exported, and the data was never updated. Counting only orders known to be delivered, it looks worse than an ordinary Friday; that is a gap in the records, not a result. In the one month where we can see what pending orders became, 9 in 10 were delivered.
- **Pending orders in general.** 66 million cedis across the promotions is still pending. The figures above count delivered orders only, so they are the cautious figure.
- **Whether sales only move purchases earlier.** Shoppers may wait for a sale and buy less in the days around it. This analysis compares the sale hours with ordinary weeks, not the days before and after.
- **Two promotions in October 2024** (FS2410A and FS2410B) are left out: there is not enough history before them to compare against.

## What was corrected before these figures were made

The same November 2025 orders had been sent twice, the website change in July 2025 renamed the shopping activity, a batch of February 2026 website activity was sent twice, and one March 2026 flash sale's app discounts were recorded as zero. All of these are fixed, using Finance's corrections for the discounts, so the figures above count each order once. The previous report counted November twice and showed no page views or basket additions after July 2025.

## Decisions for you

1. Keep flash sales; review the phones and accessories budget first.
2. Ask Finance for margins by category, so the next report can say which sales made a profit, not only which brought in more.
3. Ask for each month's orders to be exported again a month later, as November 2025 was, so pending orders are settled before anyone judges a promotion.

The full table, one row per promotion, is `promo_performance` in the data lake, and Adwoa can query it directly.
