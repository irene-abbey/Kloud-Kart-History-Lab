# Run log, exported

Rows of `lake.kloudkart_dev.run_log` for runs from 2026-12-19 (UTC), written by `export_run_log.py`.
Seconds are each stage's own time; a run's wall-clock time adds Spark's start-up (docs/runtime_report.md).

## 20261219T135922Z: dataset dev, all months

- 1. load_reference: skipped (--from-stage)
- 2. load_order_lines: skipped (--from-stage)
- 3. apply_corrections: skipped (--from-stage)
- 4. load_events: skipped (--from-stage)
- 5. reconcile: failed, 18 s, error: ValueError: Reconciliation failed: applied_corrections_not_in_order_lines is 28, expected 0; promo_lines_zero_discount is 28, expected 0.
- 6. build_promo_performance: not run (earlier stage failed)
- 7. maintain_tables: not run (earlier stage failed)

## 20261219T140121Z: dataset dev, all months

- 1. load_reference: skipped (--from-stage)
- 2. load_order_lines: skipped (--from-stage)
- 3. apply_corrections: succeeded, 12 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 83 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 8 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 20 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 15 s, {'files_after': 58, 'files_before': 152, 'snapshots_expired': 0}

## 20261219T141011Z: dataset dev, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 20 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 7 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 79 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: skipped (--to-stage)
- 6. build_promo_performance: skipped (--to-stage)
- 7. maintain_tables: skipped (--to-stage)

## 20261219T141221Z: dataset dev, all months

- 1. load_reference: skipped (--from-stage)
- 2. load_order_lines: skipped (--from-stage)
- 3. apply_corrections: skipped (--from-stage)
- 4. load_events: skipped (--from-stage)
- 5. reconcile: succeeded, 15 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 24 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 18 s, {'files_after': 58, 'files_before': 145, 'snapshots_expired': 0}

## 20261219T174452Z: dataset dev, all months

- 1. load_reference: succeeded, 10 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 33 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 9 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 90 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 7 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 18 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 14 s, {'files_after': 58, 'files_before': 138, 'snapshots_expired': 0}

## 20261219T175023Z: dataset dev, 2025-11

- 1. load_reference: succeeded, 5 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 16 s, {'loaded': 4297, 'raw': 8592, 'rejected': 4295}
- 3. apply_corrections: succeeded, 7 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 12 s, {'loaded': 93531, 'raw': 93531, 'rejected': 0}
- 5. reconcile: succeeded, 4 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 8 s, {'promotions_rebuilt': 7, 'reliable': 1, 'unreliable': 6}
- 7. maintain_tables: skipped (month run)

## 20261219T183958Z: dataset dev, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 22 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 8 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 78 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 7 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 17 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 13 s, {'files_after': 58, 'files_before': 145, 'snapshots_expired': 0}

## 20261219T184736Z: dataset dev, 2025-11

- 1. load_reference: succeeded, 8 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 23 s, {'loaded': 4297, 'raw': 8592, 'rejected': 4295}
- 3. apply_corrections: succeeded, 11 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 13 s, {'loaded': 93531, 'raw': 93531, 'rejected': 0}
- 5. reconcile: succeeded, 7 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 13 s, {'promotions_rebuilt': 7, 'reliable': 1, 'unreliable': 6}
- 7. maintain_tables: skipped (month run)

## 20261219T194537Z: dataset dev, all months

- 1. load_reference: succeeded, 7 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 28 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 8 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 84 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 8 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 19 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 15 s, {'files_after': 58, 'files_before': 145, 'snapshots_expired': 0}

## 20261219T194918Z: dataset dev, 2025-11

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 19 s, {'loaded': 4297, 'raw': 8592, 'rejected': 4295}
- 3. apply_corrections: succeeded, 9 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 14 s, {'loaded': 93531, 'raw': 93531, 'rejected': 0}
- 5. reconcile: succeeded, 5 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 9 s, {'promotions_rebuilt': 7, 'reliable': 1, 'unreliable': 6}
- 7. maintain_tables: skipped (month run)

## 20261219T201414Z: dataset dev, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 22 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 7 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 76 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 9 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 27 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 17 s, {'files_after': 58, 'files_before': 145, 'snapshots_expired': 0}

## 20261219T202424Z: dataset dev, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 24 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 7 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 78 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 9 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 19 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 16 s, {'files_after': 58, 'files_before': 138, 'snapshots_expired': 0}

## 20261219T203443Z: dataset dev, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 21 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 7 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 84 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 10 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 21 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 16 s, {'files_after': 58, 'files_before': 138, 'snapshots_expired': 0}

## 20261219T204849Z: dataset dev, all months

- 1. load_reference: succeeded, 5 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 22 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 7 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 77 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 7 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 17 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 14 s, {'files_after': 58, 'files_before': 138, 'snapshots_expired': 0}

## 20261219T210405Z: dataset dev, all months

- 1. load_reference: succeeded, 5 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 20 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 9 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 80 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 9 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 20 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 16 s, {'files_after': 58, 'files_before': 138, 'snapshots_expired': 0}

## 20261219T213541Z: dataset dev, all months

- 1. load_reference: succeeded, 6 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 23 s, {'loaded': 101727, 'raw': 106023, 'rejected': 4296}
- 3. apply_corrections: succeeded, 8 s, {'applied': 28, 'raw': 35, 'rejected': 7}
- 4. load_events: succeeded, 88 s, {'loaded': 2156785, 'raw': 2165073, 'rejected': 8288}
- 5. reconcile: succeeded, 9 s, {'applied_corrections_not_in_order_lines': 0, 'corrections_applied_plus_rejected': 35, 'events_plus_rejected': 2165073, 'order_lines_plus_rejected': 106023, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 35, 'raw_events': 2165073, 'raw_orders': 106023, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 21 s, {'promotions': 74, 'reliable': 2, 'unreliable': 72}
- 7. maintain_tables: succeeded, 17 s, {'files_after': 58, 'files_before': 138, 'snapshots_expired': 0}
