# SIS #3 results (2026-11-28 12:30, duration 30s per run)

## s0
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s0-results | 493 | 7.2 | 235.4 | 342.7 | 554.6 | 99.93% | 192 |
| s0-creator | 477 | 512.3 | 541.5 | 583.6 | 701.9 | 71.03% | 418 |
| s0-list | 499 | 2.1 | 7.0 | 25.8 | 82.1 | 100.00% | 0 |
| s0-vote | 798 | 4.3 | 22.8 | 49.3 | 123.2 | 99.99% | 17 |
| s0-mixed | 755 | 222.3 | 526.4 | 572.2 | 730.8 | 95.15% | 950 |

## s1
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s1-results | 499 | 4.2 | 15.9 | 50.4 | 116.9 | 100.00% | 0 |
| s1-creator | 499 | 2.1 | 5.3 | 21.2 | 56.6 | 100.00% | 0 |
| s1-list | 499 | 2.4 | 8.4 | 32.7 | 67.7 | 100.00% | 0 |
| s1-vote | 796 | 5.3 | 33.9 | 71.2 | 187.4 | 99.98% | 38 |
| s1-mixed | 761 | 8.7 | 536.4 | 613.0 | 1127.5 | 96.10% | 1125 |

## s2
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s2-results | 499 | 2.9 | 9.7 | 25.6 | 60.0 | 100.00% | 0 |
| s2-creator | 499 | 2.1 | 6.3 | 19.4 | 55.7 | 100.00% | 0 |
| s2-list | 499 | 2.6 | 9.7 | 32.3 | 73.2 | 100.00% | 0 |
| s2-vote | 789 | 5.8 | 95.0 | 201.9 | 497.7 | 99.99% | 295 |
| s2-mixed | 787 | 8.0 | 157.0 | 257.1 | 649.6 | 99.99% | 325 |

## s3
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s3-results | 499 | 3.6 | 18.8 | 47.3 | 101.1 | 100.00% | 0 |
| s3-creator | 499 | 3.6 | 38.6 | 75.0 | 137.0 | 100.00% | 0 |
| s3-list | 499 | 2.1 | 7.9 | 27.0 | 71.9 | 100.00% | 0 |
| s3-vote | 794 | 5.3 | 44.8 | 95.3 | 256.7 | 99.96% | 61 |
| s3-mixed | 797 | 4.3 | 32.3 | 82.2 | 171.7 | 99.98% | 43 |

## s4
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s4-results | 499 | 3.5 | 10.2 | 27.9 | 91.6 | 100.00% | 0 |
| s4-creator | 499 | 3.0 | 11.2 | 40.7 | 154.0 | 100.00% | 0 |
| s4-list | 499 | 3.1 | 18.9 | 49.6 | 126.2 | 100.00% | 0 |
| s4-vote | 798 | 5.9 | 32.7 | 72.4 | 159.8 | 99.94% | 23 |
| s4-mixed | 781 | 11.3 | 182.6 | 304.2 | 574.6 | 99.98% | 493 |

## sync vs async commit
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| sync-on-vote | 762 | 13.2 | 454.6 | 530.9 | 648.4 | 99.06% | 1058 |
| sync-off-vote | 789 | 6.9 | 87.0 | 168.5 | 332.8 | 99.96% | 248 |

## pool sweep (vote at 1200 RPS)
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped | pool wait ms | max backends |
|---|---|---|---|---|---|---|---|---|---|
| pool-direct-5 | 652 | 442.4 | 635.0 | 914.7 | 1737.3 | 79.41% | 16182 | 396.8 | 22 |
| pool-direct-20 | 936 | 229.1 | 523.1 | 793.0 | 1173.8 | 96.94% | 7793 | 192.2 | 37 |
| pool-direct-100 | 812 | 257.9 | 713.0 | 1265.2 | 1535.5 | 99.20% | 11495 | 94.8 | 117 |
| pool-bouncer-5 | 544 | 515.4 | 691.0 | 1658.3 | 2009.3 | 58.81% | 19325 | 451.7 | 11 |
| pool-bouncer-20 | 776 | 352.8 | 565.4 | 1028.7 | 1478.0 | 92.82% | 12499 | 308.4 | 13 |
| pool-bouncer-100 | 700 | 395.1 | 659.7 | 1054.0 | 1442.2 | 97.11% | 14731 | 248.9 | 13 |

## replication lag
| Case | Routing settings | Write then read | Result |
|---|---|---|---|
| A. replica, no protection | lag guard off, RYW off | create poll 50001, read at once | HTTP 404 (STALE: poll not on replica yet) |
| B. read-your-writes | lag guard off, RYW on (3 s) | create poll 50002, read at once | HTTP 200 (routed to primary) |
| C. lag guard | lag guard 500 ms, RYW off | create poll 50003, read after 2.5 s | HTTP 200 (lag 4455 ms > 500, replica bypassed) |
| D. replay resumed | defaults | read poll 50001 again | HTTP 200 (replica caught up) |
