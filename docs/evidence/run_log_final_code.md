# Run log, exported

Rows of `lake.kloudkart.run_log` for runs from 2026-12-20 (UTC), written by `export_run_log.py`.
Seconds are each stage's own time; a run's wall-clock time adds Spark's start-up (docs/runtime_report.md).

_Note added later, by hand: in these runs on `d69b266`, `maintain_tables` called its count `snapshots_expired`; it was renamed `manifest_lists_deleted` afterwards, because it is Iceberg's count of manifest lists deleted (`docs/evidence/final_commit_runs.txt` uses the new name). `snapshots_after` can be higher than `snapshots_before`, as here (534 to 543): compaction itself adds a snapshot per table it rewrites, and expiry removes only snapshots older than the kept period._

## 20261220T110740Z: dataset history, all months

- 1. load_reference: succeeded, 9 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 90 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 22 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 862 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 114 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 119 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 21 s, {'files_after': 765, 'files_before': 864, 'snapshots_after': 543, 'snapshots_before': 534, 'snapshots_expired': 0}

## 20261220T112836Z: dataset history, all months

- 1. load_reference: succeeded, 9 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 95 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 22 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 900 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 118 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 125 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 19 s, {'files_after': 765, 'files_before': 850, 'snapshots_after': 569, 'snapshots_before': 560, 'snapshots_expired': 0}

## 20261220T115022Z: dataset history, all months

- 1. load_reference: succeeded, 10 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 90 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 24 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 879 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 108 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 120 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 19 s, {'files_after': 765, 'files_before': 850, 'snapshots_after': 595, 'snapshots_before': 586, 'snapshots_expired': 0}

## 20261220T121130Z: dataset history, all months

- 1. load_reference: succeeded, 9 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 94 s, {'loaded': 5089479, 'raw': 5310290, 'rejected': 220811}
- 3. apply_corrections: succeeded, 23 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 911 s, {'loaded': 107493310, 'raw': 107923388, 'rejected': 430078}
- 5. reconcile: succeeded, 110 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'orders_without_purchase': 0, 'promo_lines_zero_discount': 0, 'purchases_without_order': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 118 s, {'promotions': 74, 'reliable': 72, 'unreliable': 2}
- 7. maintain_tables: succeeded, 18 s, {'files_after': 765, 'files_before': 850, 'snapshots_after': 621, 'snapshots_before': 612, 'snapshots_expired': 0}

## 20261220T123310Z: dataset history, 2025-11

- 1. load_reference: succeeded, 9 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 36 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 21 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 59 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: succeeded, 15 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 29 s, {'promotions_rebuilt': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)

## 20261220T123612Z: dataset history, 2025-11

- 1. load_reference: succeeded, 8 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 35 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 21 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 48 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: succeeded, 16 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 30 s, {'promotions_rebuilt': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)

## 20261220T123905Z: dataset history, 2025-11

- 1. load_reference: succeeded, 8 s, {'products': 1200, 'promotions': 74}
- 2. load_order_lines: succeeded, 34 s, {'loaded': 220838, 'raw': 441589, 'rejected': 220751}
- 3. apply_corrections: succeeded, 22 s, {'applied': 1884, 'raw': 1891, 'rejected': 7}
- 4. load_events: succeeded, 58 s, {'loaded': 4670547, 'raw': 4670547, 'rejected': 0}
- 5. reconcile: succeeded, 16 s, {'applied_corrections_not_in_order_lines': 0, 'corrected_lines_not_in_applied': 0, 'corrections_applied_plus_rejected': 1891, 'events_plus_rejected': 107923388, 'order_lines_plus_rejected': 5310290, 'order_lines_unknown_product': 0, 'order_lines_unknown_promo_code': 0, 'promo_lines_zero_discount': 0, 'raw_corrections': 1891, 'raw_events': 107923388, 'raw_orders': 5310290, 'repeated_event_ids': 0, 'repeated_order_line_keys': 0}
- 6. build_promo_performance: succeeded, 29 s, {'promotions_rebuilt': 7, 'reliable': 7, 'unreliable': 0}
- 7. maintain_tables: skipped (month run)
