_Made by `work/experiments/duckdb_alternative.py` (committed in `d69b266`), before evidence blocks were stamped with their run time and before the script applied the schema contract. "Peak memory so far" is the process's highest use up to that job; the four jobs ran one after another in one process._

### DuckDB 1.4.0, 2 CPUs, 2 GB container, memory limit 1 GB
- report, 1x volume: 172 s, peak memory so far 1.64 GB; 74 promotions, 5,548,101 views, 174,414 orders, GHS 341,102,833 delivered revenue
- report, 3x volume: 5 s, peak memory so far 1.64 GB; failed: OutOfMemoryException: Out of Memory Error: failed to pin block of size 256.0 KiB (953.6 MiB/953.6 MiB used)
- rebuild-events, 1x volume: 224 s, peak memory so far 1.69 GB; 107,493,310 events written in 24 files, 1,944 MB
- rebuild-events, 3x volume: 673 s, peak memory so far 1.86 GB; 322,479,930 events written in 24 files, 5,041 MB

