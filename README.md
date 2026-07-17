# MiniRedis

A miniature Redis server written from scratch in Go — no frameworks, no Redis libraries, just the standard library. It speaks the real Redis wire protocol (RESP), so the official `redis-cli` and `redis-benchmark` tools work against it unmodified. It supports strings, lists, key expiry, and live Pub/Sub, handling many concurrent clients via one goroutine per connection over a mutex-guarded store.

Built as a learning project to understand what actually happens inside a database server: TCP, protocol parsing, concurrent state, lock granularity, and push-based messaging.

## Supported commands

| Command | Example | Notes |
|---|---|---|
| `PING` | `PING` / `PING hello` | Replies `PONG`, or echoes the message |
| `ECHO` | `ECHO hi` | |
| `SET` | `SET name bob` / `SET tmp x EX 10` | `EX` sets expiry in seconds; plain `SET` clears any TTL (like real Redis) |
| `GET` | `GET name` | Nil reply if missing or expired |
| `DEL` | `DEL k1 k2` | Returns count actually deleted |
| `EXISTS` | `EXISTS k1 k2 k1` | Counts duplicates, like real Redis |
| `EXPIRE` | `EXPIRE name 60` | `1` if a deadline was set, `0` if no such key |
| `TTL` | `TTL name` | Seconds left; `-1` no expiry, `-2` no key |
| `PERSIST` | `PERSIST name` | Removes a deadline |
| `LPUSH` / `RPUSH` | `RPUSH q a b c` | Returns new length; `WRONGTYPE` on a string key |
| `LPOP` / `RPOP` | `LPOP q` | Empty list deletes the key, like real Redis |
| `LRANGE` | `LRANGE q 0 -1` | Full Redis semantics: negative indexes, clamping |
| `SUBSCRIBE` | `SUBSCRIBE news` | Enters subscribe mode (only SUBSCRIBE/UNSUBSCRIBE/PING allowed) |
| `UNSUBSCRIBE` | `UNSUBSCRIBE` | Bare form leaves all channels; returns to normal mode at zero |
| `PUBLISH` | `PUBLISH news "hi"` | Returns number of subscribers reached; fire-and-forget delivery |

Expiry is **lazy**: expired keys are detected and deleted when something touches them, not by a background sweeper (see below).

## Running it

Requires Go. From the project root:

```sh
go run .
```

The server listens on `:6379` (the standard Redis port). Talk to it with any Redis client:

```sh
redis-cli -p 6379
> SET name bob
OK
> GET name
"bob"
```

Live Pub/Sub across two terminals:

```sh
# terminal 1                        # terminal 2
redis-cli -p 6379 SUBSCRIBE news    redis-cli -p 6379 PUBLISH news "hello"
# ...message arrives instantly
```

No Redis tools installed? Docker works: `docker run --rm -it redis:7 redis-cli -h host.docker.internal -p 6379`.

## Benchmarks (and an honest analysis)

Measured with the official `redis-benchmark` (50,000 requests, 50 concurrent clients), against real Redis 7 under identical network conditions (both through Docker's NAT on the same machine):

| Test | MiniRedis | Real Redis 7 |
|---|---|---|
| SET | 4,587 req/s (p50 9.0 ms) | 3,764 req/s (p50 11.5 ms) |
| GET | 4,442 req/s (p50 9.1 ms) | 3,702 req/s (p50 11.3 ms) |
| LPUSH | **1,231 req/s (p50 40.9 ms)** | 3,695 req/s (p50 11.5 ms) |
| LPOP | 4,902 req/s (p50 8.6 ms) | 3,472 req/s (p50 12.4 ms) |

Two things these numbers actually show:

1. **The flat ~4,000 req/s ceiling is the network path, not either server.** Real Redis scores identically across all four tests — the signature of a benchmark bound by Docker's NAT latency (~10 ms) rather than server work (microseconds). On native Linux loopback, real Redis does 100k+ req/s. "MiniRedis beat Redis on GET" would be a lie; "both servers saturated the same slow road" is the truth.
2. **The LPUSH outlier is MiniRedis's own O(n) flaw, predicted before it was measured.** Lists are plain Go slices; LPUSH prepends by copying the whole list, so 50,000 pushes onto one list is quadratic (~1.25 billion string copies). Real Redis's quicklist pushes to either end in O(1) and stays flat. Fix on the roadmap: a ring buffer so both ends are O(1).

## What I deliberately left out, and why

- **Sorted sets, hashes, sets** — more command surface but few new concepts: each is "another value shape behind the same locks." The `entry.kind` design already accommodates them; strings + lists were enough to force the interesting problems (type errors, per-type commands, complexity tradeoffs).
- **Persistence (AOF / RDB)** — MiniRedis is memory-only. Append-only-file persistence is the single feature I most want to add next, because it introduces fsync tradeoffs, replay on startup, and log rewriting. Left out so the concurrency story could be finished first.
- **Clustering / replication** — a distributed-systems project in its own right (consensus, failover, resharding). Bolting a toy version onto a learning project would teach less than doing it properly later.
- **A real event loop** — actual Redis is (mostly) single-threaded around an epoll event loop; MiniRedis uses goroutine-per-connection instead. This is idiomatic Go — the runtime multiplexes goroutines onto epoll under the hood — and it keeps handler code straight-line readable. The cost is per-goroutine stacks and lock contention on the shared store; the tradeoff is deliberate.
- **Full RESP surface** — inline commands, RESP3 protocol negotiation (`HELLO`), and transactions (`MULTI`/`EXEC`) are unimplemented; `redis-cli` and `redis-benchmark` work fine without them.

## What I learned

- **TCP is a byte stream, not messages.** The network may deliver half a command, or three at once. Length-prefixed protocols like RESP exist precisely so a parser can know what "complete" means; `bufio.Reader` + `io.ReadFull` turn a firehose into exact reads.
- **Concurrent state is about lock boundaries, not just locks.** A `sync.RWMutex` lets parallel GETs coexist; holding one lock across a multi-key DEL makes it atomic; and lazy expiry's "release read lock, take write lock, re-check" dance taught me why every gap between locks is a place the world can change.
- **Data structures show up in benchmarks.** The O(n) slice prepend wasn't a theoretical footnote — it produced a 4× throughput collapse, measurable with standard tools, exactly where the theory said it would be.
- **Push beats poll, and Go channels make it natural.** Pub/Sub is just writing to a TCP connection that never closed. A per-subscriber buffered channel with non-blocking sends means one slow client drops its own messages instead of freezing every publisher.
- **Benchmark the road before bragging about the car.** My first numbers "beat Redis" — because both servers were bottlenecked on Docker NAT. Flat profiles across different commands are the tell.
- **Design for the next feature.** The dispatch-table refactor (map of command name → handler) meant Pub/Sub, expiry, and lists each landed without touching existing tested code.

## Project layout

```
main.go      TCP server: listen/accept, one goroutine per connection
resp.go      RESP protocol: parser (bytes → commands) and serializers (replies → bytes)
commands.go  Dispatch table and one small handler per command
store.go     The database: map + RWMutex, string/list entries, lazy expiry
pubsub.go    Channel registry and subscriber mode (Go channels, push delivery)
```
