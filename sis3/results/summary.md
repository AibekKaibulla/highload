# SIS #3 results (2026-11-28 13:06, duration 30s per run)

## s0
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s0-results | 499 | 5.5 | 34.4 | 66.0 | 120.8 | 100.00% | 0 |
| s0-creator | 475 | 517.4 | 572.2 | 616.3 | 710.3 | 53.31% | 476 |
| s0-list | 499 | 2.6 | 9.0 | 37.4 | 163.8 | 100.00% | 0 |
| s0-vote | 599 | 4.5 | 16.4 | 34.1 | 87.6 | 99.99% | 0 |
| s0-mixed | 597 | 10.5 | 102.1 | 191.9 | 365.0 | 99.99% | 61 |

## s1
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s1-results | 499 | 2.6 | 6.8 | 14.5 | 43.3 | 100.00% | 0 |
| s1-creator | 499 | 2.1 | 6.6 | 28.4 | 100.2 | 100.00% | 0 |
| s1-list | 499 | 2.6 | 9.0 | 32.9 | 108.5 | 100.00% | 0 |
| s1-vote | 599 | 4.3 | 19.8 | 54.3 | 90.7 | 99.98% | 0 |
| s1-mixed | 598 | 3.8 | 37.0 | 78.4 | 204.3 | 99.99% | 28 |

## s2
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s2-results | 499 | 3.6 | 14.9 | 40.0 | 84.6 | 100.00% | 0 |
| s2-creator | 499 | 2.2 | 8.5 | 25.6 | 105.6 | 100.00% | 0 |
| s2-list | 499 | 2.6 | 12.6 | 61.8 | 126.8 | 100.00% | 0 |
| s2-vote | 598 | 4.2 | 16.9 | 59.5 | 134.3 | 99.98% | 7 |
| s2-mixed | 592 | 4.2 | 76.5 | 300.7 | 602.4 | 99.97% | 206 |

## s3
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s3-results | 499 | 2.7 | 6.0 | 22.7 | 98.2 | 100.00% | 0 |
| s3-creator | 499 | 2.6 | 10.3 | 34.8 | 101.0 | 100.00% | 0 |
| s3-list | 496 | 3.2 | 49.7 | 187.5 | 367.0 | 100.00% | 99 |
| s3-vote | 459 | 502.5 | 1221.5 | 1555.9 | 2200.9 | 57.62% | 4122 |
| s3-mixed | 593 | 6.0 | 502.8 | 624.0 | 1555.3 | 91.89% | 148 |

## s4
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| s4-results | 498 | 4.8 | 50.2 | 99.2 | 299.4 | 100.00% | 12 |
| s4-creator | 487 | 6.8 | 351.5 | 528.3 | 883.7 | 99.15% | 341 |
| s4-list | 497 | 3.7 | 44.0 | 191.8 | 417.5 | 100.00% | 73 |
| s4-vote | 595 | 6.8 | 98.5 | 176.9 | 305.4 | 99.97% | 111 |
| s4-mixed | 598 | 4.8 | 23.7 | 65.5 | 143.7 | 100.00% | 14 |

## sync vs async commit
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped |
|---|---|---|---|---|---|---|---|
| sync-on-vote | 598 | 6.9 | 30.8 | 69.2 | 273.2 | 99.98% | 14 |
| sync-off-vote | 598 | 6.0 | 36.7 | 91.0 | 174.2 | 99.96% | 13 |

## pool sweep (vote at 800 RPS)
| Run | RPS | p50 ms | p95 ms | p99 ms | max ms | success | dropped | pool wait ms | max backends |
|---|---|---|---|---|---|---|---|---|---|
| pool-direct-5 | 579 | 497.9 | 636.2 | 1610.2 | 1948.6 | 69.40% | 6414 | 406.0 | 22 |
| pool-direct-20 | 714 | 79.4 | 555.2 | 789.3 | 1202.8 | 96.96% | 2527 | 127.1 | 37 |
| pool-direct-100 | 709 | 156.8 | 544.5 | 983.8 | 2001.8 | 99.81% | 2655 | 31.8 | 117 |
| pool-bouncer-5 | 584 | 504.1 | 624.4 | 1391.1 | 1712.3 | 67.33% | 6304 | 433.7 | 11 |
| pool-bouncer-20 | 672 | 329.5 | 589.6 | 820.6 | 1668.9 | 91.49% | 3709 | 264.6 | 13 |
| pool-bouncer-100 | 636 | 269.1 | 709.6 | 952.2 | 1303.9 | 96.15% | 4575 | 169.5 | 13 |

## replication lag
| Case | Routing settings | Write then read | Result |
|---|---|---|---|
| A. replica, no protection | lag guard off, RYW off | create poll 50001, read at once | HTTP 404 (STALE: poll not on replica yet) |
| B. read-your-writes | lag guard off, RYW on (3 s) | create poll 50002, read at once | HTTP 200 (routed to primary) |
| C. lag guard | lag guard 500 ms, RYW off | create poll 50003, read after 2.5 s | HTTP 200 (lag 3736 ms > 500, replica bypassed) |
| D. replay resumed | defaults | read poll 50001 again | HTTP 200 (replica caught up) |
