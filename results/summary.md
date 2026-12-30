Machine: Linux 6.18.44-fc-v5796, x86_64, 1 CPUs, Python 3.12.3. Seed 42, 1 warm-up + 5 runs. With 5 runs, p95 is the slowest run (nearest rank).

| milestone | case | mean_ms | std_ms | median_ms | p95_ms | ops_per_s | notes |
|---|---|---|---|---|---|---|---|
| M1 | 1000 skewed lookups, lru | 16.335 | 0.036 | 16.347 | 16.371 | 61219.0 | hit=0.727 miss=0.273 page_reads=273 |
| M1 | 1000 skewed lookups, fifo | 19.62 | 0.061 | 19.631 | 19.705 | 50968.3 | hit=0.622 miss=0.378 page_reads=378 |
| M1 | 1000 skewed lookups, clock | 15.277 | 0.066 | 15.301 | 15.358 | 65459.9 | hit=0.765 miss=0.235 page_reads=235 |
| M1 | scan 1 column, row | 12.233 | 0.127 | 12.201 | 12.421 | 81.7 | page_reads=188 |
| M1 | scan all columns, row | 19.836 | 0.147 | 19.808 | 19.995 | 50.4 | page_reads=188 |
| M1 | scan 1 column, column | 13.623 | 0.068 | 13.63 | 13.71 | 73.4 | page_reads=141 |
| M1 | scan all columns, column | 47.286 | 9.529 | 42.915 | 64.317 | 21.1 | page_reads=517 |
| M2 | build/insert 50k, btree | 50.456 | 10.314 | 43.74 | 64.191 | 990963.7 |  |
| M2 | 2000 lookups, btree | 3.444 | 0.051 | 3.424 | 3.509 | 580734.3 | size_bytes=882366 |
| M2 | read-heavy 10% writes, btree | 20.312 | 0.416 | 20.159 | 20.764 | 984631.9 |  |
| M2 | write-heavy 90% writes, btree | 17.923 | 0.152 | 17.978 | 18.104 | 1115892.3 |  |
| M2 | build/insert 50k, lsm | 480.297 | 13.227 | 474.476 | 503.712 | 104102.2 |  |
| M2 | 2000 lookups, lsm | 99.211 | 0.378 | 99.038 | 99.881 | 20159.0 | size_bytes=783291 |
| M2 | read-heavy 10% writes, lsm | 764.634 | 0.637 | 764.793 | 765.301 | 26156.3 |  |
| M2 | write-heavy 90% writes, lsm | 259.672 | 0.568 | 259.59 | 260.318 | 77020.4 |  |
| M2 | point query, index | 0.147 | 0.045 | 0.136 | 0.225 | 6816.5 |  |
| M2 | point query, full scan | 8.948 | 0.085 | 8.972 | 9.04 | 111.8 |  |
| M3 | join 2000x500, nested_loop | 17.169 | 0.359 | 17.004 | 17.8 | 58.2 |  |
| M3 | join 2000x500, hash | 0.216 | 0.007 | 0.215 | 0.226 | 4629.1 |  |
| M3 | join 2000x500, merge | 0.643 | 0.007 | 0.642 | 0.651 | 1555.7 |  |
| M3 | TPC-H-style Q1 | 11.53 | 0.049 | 11.519 | 11.589 | 86.7 | result_rows=6 root_est_rows=6 root_cost=5722 |
| M3 | TPC-H-style Q3 | 10.503 | 0.13 | 10.522 | 10.633 | 95.2 | result_rows=10 root_est_rows=223 root_cost=560 |
| M3 | TPC-H-style Q6 | 7.883 | 0.149 | 7.922 | 8.024 | 126.9 | result_rows=1 root_est_rows=1 root_cost=102 |
| M4 | 160 transfer txns, 1 threads | 34.549 | 6.278 | 35.018 | 42.671 | 4631.1 | aborts_over_6_runs=0 |
| M4 | 160 transfer txns, 4 threads | 58.934 | 6.238 | 59.034 | 66.416 | 2714.9 | aborts_over_6_runs=0 |
| M4 | 160 transfer txns, 8 threads | 87.993 | 7.052 | 87.295 | 96.706 | 1818.3 | aborts_over_6_runs=6 |
| M4 | recovery of 2000 uncommitted inserts | 20.105 | 8.825 | 16.184 | 35.89 |  | undone=2000 |
| M5 | 20 replicated inserts, 1 shard(s) | 72.311 | 19.515 | 72.598 | 97.324 | 276.6 |  |
| M5 | vector top-5, 1 shard(s) | 0.5 | 0.02 | 0.492 | 0.528 | 1999.7 | vectors=120 |
| M5 | 20 replicated inserts, 2 shard(s) | 60.514 | 10.825 | 61.099 | 73.267 | 330.5 |  |
| M5 | vector top-5, 2 shard(s) | 0.719 | 0.041 | 0.704 | 0.775 | 1390.6 | vectors=120 |
| M5 | leader failover | 7.108 | 0.399 | 7.314 | 7.491 |  | kill to new leader |
| M5 | 20 replicated inserts, 3 shard(s) | 62.107 | 7.323 | 60.912 | 71.053 | 322.0 |  |
| M5 | vector top-5, 3 shard(s) | 0.94 | 0.111 | 0.891 | 1.132 | 1064.0 | vectors=120 |
