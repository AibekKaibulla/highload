| Case | Routing settings | Write then read | Result |
|---|---|---|---|
| A. replica, no protection | lag guard off, RYW off | create poll 50001, read at once | HTTP 404 (STALE: poll not on replica yet) |
| B. read-your-writes | lag guard off, RYW on (3 s) | create poll 50002, read at once | HTTP 200 (routed to primary) |
| C. lag guard | lag guard 500 ms, RYW off | create poll 50003, read after 2.5 s | HTTP 200 (lag 3736 ms > 500, replica bypassed) |
| D. replay resumed | defaults | read poll 50001 again | HTTP 200 (replica caught up) |
