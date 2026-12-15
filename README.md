# redis-clone-java

[![CI](https://github.com/PukarPuri17/redis-clone-java/actions/workflows/ci.yml/badge.svg)](https://github.com/PukarPuri17/redis-clone-java/actions/workflows/ci.yml)

A Redis-compatible in-memory database server in Java 21, with no dependencies. It speaks the real Redis protocol, so
`redis-cli`, `redis-benchmark` and Redis client libraries talk to it unchanged.

- **Single-threaded NIO event loop**, the same model as Redis: one thread serves every client, so commands are
  atomic without locks.
- **Incremental RESP parser** that handles commands split across TCP reads, pipelining, and telnet-style inline
  commands, with size limits against hostile clients.
- **Key expiry** the Redis way: lazy deletion on access plus a sampled background sweep.
- **Append-only file persistence** with `always` / `everysec` / `no` fsync, crash recovery (a torn last write is cut
  off, mid-file corruption refuses to start) and compaction via `BGREWRITEAOF`.
- **About 60 commands** over strings, lists, hashes and sets, with Redis's exact error messages.

How it works and why, including the trade-offs: **[DESIGN.md](DESIGN.md)**.

## Benchmark

`redis-benchmark` against this server and Redis 7.4 on the same GitHub Actions runner (4 vCPU), both without
persistence, 50 clients, 200,000 requests per command. Reproduce it any time from the
[Benchmark workflow](.github/workflows/benchmark.yml).

| command | Redis 7.4 ops/s | this server ops/s | | Redis, pipeline 16 | this server, pipeline 16 |
|---|---:|---:|---|---:|---:|
| SET | 74,766 | 70,348 | | 917,431 | 1,010,101 |
| GET | 76,864 | 72,860 | | 1,117,318 | 1,069,519 |
| INCR | 66,423 | 73,073 | | 1,075,269 | 1,142,857 |
| LPUSH | 73,099 | 73,126 | | 925,926 | 1,086,956 |
| RPOP | 78,647 | 74,047 | | 884,956 | 1,111,111 |
| HSET | 78,034 | 74,239 | | 947,867 | 1,142,857 |

**How to read this:** throughput is on par with Redis on this machine. That does not mean it is as fast as Redis in
general: the benchmark client shares the runner's 4 cores with the server, so both are likely limited by the client
and the loopback network rather than by their own command execution, and this is one run. Memory use per key and
tail latency were not measured; Redis, written in C with compact encodings, would be expected to win on both.

## Run it

```bash
./mvnw package            # builds target/redis-clone.jar and runs the 49 tests
java -jar target/redis-clone.jar --port 6379 --aof appendonly.aof --appendfsync everysec
redis-cli -p 6379 SET greeting hello EX 60
```

Options: `--port`, `--bind` (default `127.0.0.1`), `--aof <file>` (persistence is off without it), `--appendfsync
always|everysec|no`.

## Tests

49 tests, run on every push:

- **Parser:** a command fed one byte at a time, 10,000 pipelined commands, binary values containing `\r\n`, a 3 MB
  value arriving in pieces, malformed input.
- **Commands:** every family, against a fake clock, so expiry is tested without sleeping; failed commands change
  nothing and are not logged.
- **Server, over real sockets:** 50 clients each sending 1,000 `INCR`s to one key end at exactly 50,000; data
  survives a restart; a crash mid-write is recovered; a corrupt file refuses to start; `BGREWRITEAOF` shrinks the file
  more than 5x and keeps every value and TTL.

## Commands

| family | commands |
|---|---|
| strings | `SET` (EX PX EXAT PXAT NX XX GET KEEPTTL), `GET`, `GETDEL`, `SETNX`, `MSET`, `MGET`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| keys | `DEL`, `UNLINK`, `EXISTS`, `TYPE`, `KEYS`, `RENAME`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE`, `LINDEX` |
| hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN`, `HEXISTS`, `HINCRBY` |
| sets | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |
| server | `PING`, `ECHO`, `INFO`, `DBSIZE`, `FLUSHALL`, `FLUSHDB`, `BGREWRITEAOF`, `CONFIG GET`, `TIME`, `SELECT 0`, `QUIT`, `SHUTDOWN` |

Not built: replication, cluster, `MULTI`, pub/sub, Lua, sorted sets, RDB snapshots (see [DESIGN.md](DESIGN.md#6-not-built-on-purpose)).

## License

MIT
