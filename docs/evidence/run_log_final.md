# Run log, exported

Rows of `lake.kloudkart.run_log` for runs from 2026-12-18 (UTC), written by `export_run_log.py`.
Seconds are each stage's own time; a run's wall-clock time adds Spark's start-up (docs/runtime_report.md).

## 20261218T143847Z: dataset history, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 82 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}

## 20261218T152542Z: dataset history, all months

- 1. load_reference: succeeded, 9 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 125 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 33 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 1240 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 210 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 150 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 20 s, {'files_after': 63, 'files_before': 146, 'snapshots_expired': 0}

## 20261218T155658Z: dataset history, all months

- 1. load_reference: succeeded, 10 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 148 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 34 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 1168 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 199 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 99 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 14 s, {'files_after': 63, 'files_before': 143, 'snapshots_expired': 0}

## 20261218T162515Z: dataset history, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 108 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}

## 20261219T114127Z: dataset history, all months

- 1. load_reference: succeeded, 11 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 94 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 24 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 788 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 152 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 103 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 13 s, {'files_after': 63, 'files_before': 145, 'snapshots_expired': 0}

## 20261219T120130Z: dataset history, all months

- 1. load_reference: succeeded, 7 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 113 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 26 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 841 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 172 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 97 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 14 s, {'files_after': 63, 'files_before': 143, 'snapshots_expired': 0}

## 20261219T122300Z: dataset history, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 79 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 25 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 854 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 208 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 116 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 20 s, {'files_after': 63, 'files_before': 143, 'snapshots_expired': 0}

## 20261219T124507Z: dataset history, all months

- 1. load_reference: succeeded, 11 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 105 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 26 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 834 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 148 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 107 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 17 s, {'files_after': 63, 'files_before': 143, 'snapshots_expired': 0}

## 20261219T130627Z: dataset history, 2025-11

- 1. load_reference: succeeded, 8 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 37 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 28 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 55 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: succeeded, 16 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 28 s, {'promotions': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)

## 20261219T130935Z: dataset history, 2025-11

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 33 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 52 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: succeeded, 16 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 27 s, {'promotions': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)

## 20261219T141547Z: dataset history, all months

- 1. load_reference: succeeded, 5 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 86 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 798 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: skipped (--to-stage)
- 6. build_promo_performance: skipped (--to-stage)
- 7. maintain_tables: skipped (--to-stage)

## 20261219T143114Z: dataset history, all months

- 1. load_reference: skipped (--from-stage)
- 2. load_order_lines: skipped (--from-stage)
- 3. apply_corrections: skipped (--from-stage)
- 4. load_events: skipped (--from-stage)
- 5. reconcile: succeeded, 158 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 116 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 21 s, {'files_after': 63, 'files_before': 164, 'snapshots_expired': 0}

## 20261219T143628Z: dataset history, 2025-11

- 1. load_reference: succeeded, 7 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 38 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 51 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: skipped (--to-stage)
- 6. build_promo_performance: skipped (--to-stage)
- 7. maintain_tables: skipped (--to-stage)

## 20261219T143841Z: dataset history, 2025-11

- 1. load_reference: skipped (--from-stage)
- 2. load_order_lines: skipped (--from-stage)
- 3. apply_corrections: skipped (--from-stage)
- 4. load_events: skipped (--from-stage)
- 5. reconcile: succeeded, 22 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 30 s, {'promotions': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)

## 20261219T185113Z: dataset history, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 77 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 826 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 171 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 106 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 21 s, {'files_after': 63, 'files_before': 157, 'snapshots_expired': 0}

## 20261219T191158Z: dataset history, 2025-11

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 35 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 47 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: succeeded, 16 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 27 s, {'promotions_rebuilt': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)
