### day-vs-month
- one day in month files (15 Oct 2025): median 0.97 s (runs 4.24, 0.97, 0.66), 4,474,988 rows read, 1 files opened, 25.3 MB scanned, 3 tasks
- one day in day files (15 Nov 2025): median 0.47 s (runs 0.95, 0.47, 0.33), 158,951 rows read, 1 files opened, 0.8 MB scanned, 3 tasks

### ninety-days
- last 90 days, 3 Jul to 30 Sep 2026, month files: median 3.33 s (runs 5.96, 3.33, 2.77), 16,352,781 rows read, 3 files opened, 88.2 MB scanned, 5 tasks

### compression
- uncompressed: written in 7.1 s, 4 files, 191.6 MB on disk
  - uncompressed, count and sum by type: median 0.86 s (runs 1.96, 0.86, 0.67), 4,670,547 rows read, 7.9 MB scanned, 6 tasks
- snappy: written in 4.1 s, 4 files, 104.5 MB on disk
  - snappy, count and sum by type: median 0.72 s (runs 0.72, 0.74, 0.61), 4,670,547 rows read, 7.5 MB scanned, 6 tasks
- gzip: written in 5.8 s, 4 files, 77.3 MB on disk
  - gzip, count and sum by type: median 0.64 s (runs 0.62, 0.64, 0.73), 4,670,547 rows read, 6.1 MB scanned, 6 tasks
- zstd: written in 3.8 s, 4 files, 75.6 MB on disk
  - zstd, count and sum by type: median 0.58 s (runs 0.60, 0.52, 0.58), 4,670,547 rows read, 6.1 MB scanned, 6 tasks

### file-count
- 4 files, average 23.3 MB
  - 4 files, count and sum by type: median 0.97 s (runs 2.26, 0.97, 0.73), 4,670,547 rows read, 6.6 MB scanned, 6 tasks
- 64 files, average 1.6 MB
  - 64 files, count and sum by type: median 0.92 s (runs 1.27, 0.92, 0.75), 4,670,547 rows read, 6.7 MB scanned, 6 tasks
- 1024 files, average 0.1 MB
  - 1024 files, count and sum by type: median 1.96 s (runs 2.66, 1.96, 1.80), 4,670,547 rows read, 8.3 MB scanned, 34 tasks

### ninety-days
- last 90 days, 3 Jul to 30 Sep 2026, day files: median 3.23 s (runs 8.72, 3.23, 2.95), 16,035,961 rows read, 90 files opened, 79.0 MB scanned, 26 tasks

