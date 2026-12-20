### day-vs-month
_run at 2026-12-20 13:20 UTC_
- one day (15 Oct 2025), month files: median 1.08 s (runs 1.08, 1.08, 0.75), 4,474,988 rows read, 1 files opened, 25.3 MB scanned, 3 tasks
- one day (15 Oct 2025), day files: median 0.36 s (runs 0.36, 0.47, 0.32), 224,378 rows read, 1 files opened, 1.0 MB scanned, 3 tasks

### ninety-days
_run at 2026-12-20 13:20 UTC_
- last 90 days, 3 Jul to 30 Sep 2026, month files: median 2.77 s (runs 3.42, 2.77, 2.14), 16,352,781 rows read, 3 files opened, 88.2 MB scanned, 5 tasks
- last 90 days, 3 Jul to 30 Sep 2026, day files: median 2.48 s (runs 2.90, 2.48, 2.31), 16,035,961 rows read, 90 files opened, 79.0 MB scanned, 26 tasks

### compression
_run at 2026-12-20 13:22 UTC_
- uncompressed: written in 7.0 s, 4 files, 191.6 MB on disk
  - uncompressed, count and sum by type: median 0.72 s (runs 1.00, 0.66, 0.72), 4,670,547 rows read, 7.9 MB scanned, 6 tasks
- snappy: written in 5.5 s, 4 files, 104.5 MB on disk
  - snappy, count and sum by type: median 0.63 s (runs 0.70, 0.61, 0.63), 4,670,547 rows read, 7.5 MB scanned, 6 tasks
- gzip: written in 6.7 s, 4 files, 77.3 MB on disk
  - gzip, count and sum by type: median 0.61 s (runs 0.61, 0.55, 0.62), 4,670,547 rows read, 6.1 MB scanned, 6 tasks
- zstd: written in 5.5 s, 4 files, 75.6 MB on disk
  - zstd, count and sum by type: median 0.74 s (runs 0.80, 0.74, 0.61), 4,670,547 rows read, 6.1 MB scanned, 6 tasks

### file-count
_run at 2026-12-20 13:24 UTC_
- 4 files, average 23.3 MB
  - 4 files, count and sum by type: median 1.83 s (runs 1.83, 2.18, 1.08), 4,670,547 rows read, 6.6 MB scanned, 6 tasks
- 64 files, average 1.6 MB
  - 64 files, count and sum by type: median 0.82 s (runs 1.18, 0.82, 0.80), 4,670,547 rows read, 6.7 MB scanned, 6 tasks
- 1024 files, average 0.1 MB
  - 1024 files, count and sum by type: median 1.93 s (runs 2.32, 1.93, 1.51), 4,670,547 rows read, 8.3 MB scanned, 34 tasks

