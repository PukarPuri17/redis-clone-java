# Design

How the server works and why each decision was made, including what it gives up.

## 1. One thread, one event loop

`Server` runs a single `java.nio` `Selector` loop. Every client socket is non-blocking and registered with that
selector. Each iteration:

1. **Read** whatever bytes are ready from each readable socket, feed them to that client's parser, and run every
   complete command to the end. Replies go into the client's output buffer.
2. **Write the AOF**: append the write commands from step 1 to the file (and `fsync` under `always`).
3. **Send replies**. A reply that the socket will not take in full keeps the rest and waits for `OP_WRITE`.
4. **Cron** (every 100 ms): active expiry, and the once-a-second `fsync` under `everysec`.

**Why one thread.** Every command runs alone, so `INCR`, `LPUSH` or a multi-key `MSET` are atomic with no locks.
The `fiftyClientsIncrementingConcurrentlyLoseNoUpdates` test sends 50,000 `INCR`s from 50 threads and gets exactly
50,000. The data structures are plain `HashMap`/`ArrayDeque`, not concurrent ones, which are faster when uncontended.

**What it costs.** One slow command blocks everyone: `KEYS *` over a million keys stalls every client, as it does
in Redis. The server also uses one CPU core. Redis accepts the same trade; its answer for more cores is running more
instances (sharding), not more threads per instance.

**Rejected: thread per client.** Simple to write, but 10,000 clients means 10,000 threads (memory for stacks,
context switches), and the shared keyspace then needs locks around every command.

## 2. Parsing bytes that arrive in pieces

TCP is a byte stream, not a message stream. One `read()` can return half a command, or 100 pipelined commands and
the start of the 101st. `RespParser` keeps a per-client buffer and `next()` returns a command only when all its bytes
are there; otherwise it consumes nothing and returns `null`. The caller just feeds bytes and drains commands.

- Tested by feeding a command **one byte at a time** and checking nothing is returned until the last byte.
- Values are length-prefixed (`$5\r\nhello\r\n`), so they are binary-safe: a value can contain `\r\n`.
- **Limits at the trust boundary:** 64 MB per argument, 1M arguments per command, 64 KB per inline line, and a
  header line that runs past 32 bytes without `\r\n` is rejected. Without them, a client that sends
  `*99999999999` or never sends a newline could make the server allocate until it falls over.
- A protocol error gets an `-ERR Protocol error` reply and the connection is closed, because after bad framing the
  server cannot know where the next command starts. Other clients are unaffected (tested).

## 3. Expiry: lazy plus sampled

Keys with a TTL live in an index: a map of key to expiry time, plus an array of the same keys so a random one can be
picked in O(1) (removal swaps the last element into the hole).

- **Lazy:** every read checks the key's expiry and deletes it if it has passed. Correct on its own, but a key nobody
  reads again would stay in memory forever.
- **Active (the Redis algorithm):** every 100 ms, sample 20 random keys with a TTL and delete the expired ones. If
  more than 25% of the sample was expired, the keyspace probably holds many more, so sample again, within a 25 ms
  budget so a mass expiry cannot freeze the loop.

**Rejected: a timer per key, or a priority queue sorted by expiry.** Exact, but `O(log n)` work on every `SET ... EX`
and every TTL change, plus memory per key. Sampling does no work on writes and adapts to how many keys are expiring.

The clock is injected (`LongSupplier`), so the tests move time forward instead of sleeping.

## 4. Persistence: the append-only file

Every successful write command is appended to the AOF in the same RESP format clients send. On startup the file is
replayed through the normal command code, so there is no second format to keep in sync.

**Order matters:** the AOF is written in step 2 of the loop, before replies go out in step 3. A client is never told
`OK` for a write the file has not received.

**fsync policy** (`--appendfsync`) is the durability/speed trade:

| policy | a crash can lose | cost |
|---|---|---|
| `always` | nothing that was acknowledged | an `fsync` per loop iteration |
| `everysec` (default) | about the last second | one `fsync` a second |
| `no` | whatever the OS had not flushed | none |

**Relative expiry is logged as absolute.** `SET k v EX 10` is written as `SET k v` + `PEXPIREAT k <ms>`. Replaying
the original command a day later would give the key a fresh 10 seconds; the absolute time does not. An `EXPIRE`
with a time already past is written as `DEL`.

**Crash in the middle of a write.** The last command in the file can be torn (half-written). On load, the parser
stops at the first incomplete command, the file is **truncated** there, and everything before it is kept, like Redis
with `aof-load-truncated yes`. A malformed command in the *middle* of the file is different: that is corruption, and
the server refuses to start rather than load a wrong dataset. Both cases are tested.

**Write failure.** If writing or `fsync`ing the AOF fails (disk full), the server stops accepting write commands
(`MISCONF` error) but keeps serving reads, as Redis does. Acknowledging writes it cannot persist would be worse.

**Compaction (`BGREWRITEAOF`).** 2,000 `INCR`s on one key are 2,000 commands in the file but one value. The rewrite
writes the smallest command set that rebuilds the current data (`SET`, batched `RPUSH`/`HSET`/`SADD`, `PEXPIREAT`) to a
temp file, `fsync`s it, and atomically renames it over the old file, so a crash during the rewrite leaves the old
file intact. **Honest limitation:** Redis forks a child process that writes the snapshot in the background while the
parent keeps serving; the JVM cannot fork, so here the rewrite runs on the event loop and blocks clients while it
writes. A background version would need a copy-on-write snapshot of the keyspace.

## 5. Commands

`Commands` is a table of name to `(arity, isWrite, handler)`. Arity follows Redis: positive means exact, negative
means at least. Every handler validates all its arguments *before* changing any data and reports errors by throwing,
so a failed command never leaves a half-applied write and is never logged to the AOF (tested). Error texts match
Redis word for word (`WRONGTYPE ...`, `ERR value is not an integer or out of range`), so client libraries that match
on them behave the same.

Keys and values are stored as ISO-8859-1 `String`s, where each char is exactly one byte, so arbitrary binary data
round-trips unchanged.

## 6. Not built, on purpose

Replication, cluster mode, transactions (`MULTI`), pub/sub, Lua, sorted sets, RDB snapshots, RESP3 and multiple
databases. Each is a project of its own; the goal here was the core: protocol, event loop, expiry and durability,
done correctly and measured.
