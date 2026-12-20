_Made by `work/experiments/tuning_experiment.py` on 19 and 20 December 2026, before evidence blocks were stamped with their run time. The first two blocks came from an earlier version of the script, which labelled the `on-200` case "what the pipeline uses"; the committed version calls it "Spark's defaults" (the same setting: adaptive on, 200 partitions, 64 MB). The first block compares all settings; the second, a pair of 16 MB runs straight after, checks the chosen setting. The last block was run on 20 December after the final runs, on the table in day files, with the script as committed in `d69b266`._

### Repeat detection over every event (group by event_id)
- adaptive off, 200 shuffle partitions (Spark's default number), run 1: 97.1 s, 233 tasks, shuffle written 808.5 MB, spill 5,832.2 MB in memory and 355.9 MB on disk, slowest task 3.2 times the median (stage 3: 22.3 s max)
- adaptive off, 200 shuffle partitions (Spark's default number), run 2: 90.0 s, 233 tasks, shuffle written 800.4 MB, spill 6,905.9 MB in memory and 422.2 MB on disk, slowest task 3.8 times the median (stage 6: 19.7 s max)
- adaptive off, 16 shuffle partitions, run 1: 126.0 s, 39 tasks, shuffle written 716.9 MB, spill 18,868.1 MB in memory and 1,539.6 MB on disk, slowest task 1.5 times the median (stage 9: 22.1 s max)
- adaptive off, 16 shuffle partitions, run 2: 128.7 s, 39 tasks, shuffle written 697.6 MB, spill 20,310.9 MB in memory and 1,608.8 MB on disk, slowest task 1.2 times the median (stage 12: 19.9 s max)
- adaptive off, 1,000 shuffle partitions, run 1: 89.9 s, 1033 tasks, shuffle written 863.1 MB, spill 6,905.9 MB in memory and 422.2 MB on disk, slowest task 3.4 times the median (stage 16: 0.2 s max)
- adaptive off, 1,000 shuffle partitions, run 2: 88.4 s, 1033 tasks, shuffle written 863.1 MB, spill 6,905.9 MB in memory and 422.2 MB on disk, slowest task 3.1 times the median (stage 19: 0.2 s max)
- adaptive on, 200 shuffle partitions (what the pipeline uses), run 1: 108.2 s, 46 tasks, shuffle written 800.3 MB, spill 17,072.9 MB in memory and 1,392.2 MB on disk, slowest task 3.3 times the median (stage 21: 18.1 s max)
- adaptive on, 200 shuffle partitions (what the pipeline uses), run 2: 109.7 s, 47 tasks, shuffle written 816.4 MB, spill 14,413.7 MB in memory and 1,201.0 MB on disk, slowest task 3.4 times the median (stage 27: 20.7 s max)
- adaptive on, 1,000 shuffle partitions to start, run 1: 137.1 s, 47 tasks, shuffle written 863.0 MB, spill 16,502.5 MB in memory and 1,314.8 MB on disk, slowest task 3.2 times the median (stage 33: 23.5 s max)
- adaptive on, 1,000 shuffle partitions to start, run 2: 125.2 s, 47 tasks, shuffle written 863.0 MB, spill 16,502.5 MB in memory and 1,310.6 MB on disk, slowest task 2.8 times the median (stage 39: 21.8 s max)

### Repeat detection over every event (group by event_id)
- adaptive on, 200 partitions, no coalescing after the shuffle, run 1: 89.9 s, 233 tasks, shuffle written 803.7 MB, spill 6,465.5 MB in memory and 393.4 MB on disk, slowest task 3.0 times the median (stage 3: 19.3 s max)
- adaptive on, 200 partitions, no coalescing after the shuffle, run 2: 81.6 s, 233 tasks, shuffle written 808.6 MB, spill 5,765.1 MB in memory and 360.7 MB on disk, slowest task 3.9 times the median (stage 9: 20.8 s max)
- adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB, run 1: 79.5 s, 100 tasks, shuffle written 817.2 MB, spill 4,750.0 MB in memory and 298.5 MB on disk, slowest task 4.0 times the median (stage 15: 18.9 s max)
- adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB, run 2: 81.7 s, 100 tasks, shuffle written 817.1 MB, spill 4,758.4 MB in memory and 291.5 MB on disk, slowest task 3.0 times the median (stage 21: 18.3 s max)

### Repeat detection over every event (group by event_id)
- adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB, run 1: 80.4 s, 100 tasks, shuffle written 816.0 MB, spill 4,917.8 MB in memory and 299.0 MB on disk, slowest task 3.6 times the median (stage 3: 21.2 s max)
- adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB, run 2: 73.6 s, 100 tasks, shuffle written 809.7 MB, spill 5,832.2 MB in memory and 356.6 MB on disk, slowest task 3.4 times the median (stage 9: 15.2 s max)

### Repeat detection over every event (group by event_id)
- adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB, run 1: 78.6 s, 253 tasks, shuffle written 839.8 MB, spill 0.0 MB in memory and 0.0 MB on disk, slowest task 5.2 times the median (stage 3: 5.2 s max)
- adaptive on, 200 partitions, coalesced to 16 MB instead of 64 MB, run 2: 57.4 s, 253 tasks, shuffle written 842.3 MB, spill 0.0 MB in memory and 0.0 MB on disk, slowest task 3.1 times the median (stage 9: 2.4 s max)

