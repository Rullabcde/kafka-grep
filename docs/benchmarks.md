# Benchmarks

## What these numbers are, and are not

Measured on 2026-12-05 against **an in-memory fake broker (franz-go `kfake`) on the same
machine**, not a real Kafka cluster. There is no disk and no network, so the numbers compare
client behaviour only. They say nothing about a 50 GB topic on real infrastructure.
A run against a real broker has **not** been done.

Machine: Intel i7-1255U (12 threads), 22 GiB RAM, Go 1.27.4.
Data: 35,000 records of about 30 KB (about 1 GB), 4 partitions, written by `cmd/seed`.
Each case ran 3 times; the table shows the range. Times include process start.

## Results

| Case | old `kafkagrep` | `kg` scan | `kg` index |
|---|---|---|---|
| ID near the start of the topic | 17-28 ms | 800-960 ms | 12-23 ms |
| ID near the end of the topic | 1.18-1.24 s | 56-72 ms | 14-19 ms |
| ID that does not exist | 1.18-1.23 s | 810-850 ms | 10-14 ms |
| Free text that does not exist | 1.27-1.34 s | 810-870 ms | not applicable |

- Old command: `-mode=from-start -per-partition=0 -limit=1`.
- `kg` reads newest first, so an **old** ID found by scanning is much slower than before.
  The index removes that cost.
- A full scan is only about 1.5x faster here.
- Index backfill of the 1 GB topic, including `kg serve` start: 3.3 s.
- Index file after backfill: 4.2 MB for 35,000 entries. Extrapolated (not measured) to 1.7
  million records: on the order of 200 MB.

## Chunk size

First chunk per partition, ID near the end, 12 runs each: 5000 records 457-490 ms,
1000 records 101-133 ms, 500 records 59-77 ms. Full scans did not change. The default is 500.
One benchmark run with 500 showed a first-attempt outlier of 5.9 s on a full scan that did
not recur in two further complete runs or 12 repetitions; the cause is unknown.

## Not measured

Real broker, network latency, compression ratios, fetch size options (left at franz-go
defaults).
