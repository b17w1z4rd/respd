# respd

A **Redis-compatible** in-memory data store written in Go. It speaks the RESP2 wire protocol, so `redis-cli`, `redis-py`, `go-redis` and other stock clients work against it unchanged.

```bash
go build ./cmd/respd
./respd -addr 127.0.0.1:6380 -aof appendonly.aof -appendfsync everysec
redis-cli -p 6380 SET greeting hello EX 60
```

## What's inside

| Feature | Details |
|---|---|
| **Protocol** | RESP2 multibulk and inline commands (`nc`-friendly, with quoting). Bulk and line length limits. Protocol errors close the connection, as in Redis |
| **Pipelining** | Replies are buffered and flushed only once the read buffer is drained, so N pipelined commands cost about one syscall |
| **Data types** | Strings, lists, hashes and sets, with `WRONGTYPE` checks |
| **Expiry** | Lazy expiry on access plus Redis' **adaptive active-expiry cycle**: sample 20 volatile keys and repeat while more than 25% are expired, within a time budget |
| **Transactions** | `MULTI`/`EXEC`/`DISCARD`. Queue-time errors produce `EXECABORT`. `WATCH` gives **optimistic locking** through per-key version counters |
| **Pub/Sub** | `SUBSCRIBE`/`UNSUBSCRIBE`/`PUBLISH`. Subscribed connections are restricted to the pub/sub command set |
| **Persistence** | Append-only file with `always` / `everysec` / `no` fsync policies. The log records **effects, not inputs**: `EXPIRE 10` is written as `PEXPIREAT <abs-ms>`, so replaying hours later gives the same state. A torn tail from a crash is detected and truncated on startup. `BGREWRITEAOF` compacts the log to a minimal command set and atomically swaps it in |
| **Observability** | `INFO` reports clients, commands processed, expired keys, AOF size and keyspace size |

Commands: `PING ECHO SET(EX/PX/EXAT/PXAT/NX/XX/KEEPTTL) GET GETSET MSET MGET APPEND STRLEN INCR DECR INCRBY DECRBY DEL EXISTS TYPE KEYS DBSIZE FLUSHALL EXPIRE PEXPIRE EXPIREAT PEXPIREAT TTL PTTL PERSIST LPUSH RPUSH LPOP RPOP LLEN LRANGE HSET HGET HDEL HGETALL HLEN SADD SREM SMEMBERS SISMEMBER SCARD MULTI EXEC DISCARD WATCH UNWATCH SUBSCRIBE UNSUBSCRIBE PUBLISH INFO BGREWRITEAOF QUIT`

## Architecture

```
conn goroutine ──► resp.Reader ──► dispatch ──► command table (arity, key spec, write flag)
                                       │                 │
                                       │        global lock: store + WATCH versions + AOF
                                       ▼                 ▼
                              MULTI queue / pub-sub   store.Store (typed values, TTL map)
cron goroutine ──► active expiry cycle, everysec fsync
```

Each command declares its key positions (`firstKey/lastKey/step`, as in Redis' command table). The server uses these to bump WATCH versions only for the keys a write actually touched.

## Tests

```bash
go test -race ./...
```

Integration tests run a real TCP server and a minimal RESP client. They cover:

- string, list, hash and set semantics, including `WRONGTYPE`, arity and unknown-command errors
- passive and **active** expiry (200 volatile keys reaped without being accessed)
- 1,000 pipelined commands, and inline commands with quoting
- `MULTI`/`EXEC`, `WATCH` conflicts between two clients, `EXECABORT`
- atomicity of 2,000 concurrent `INCR`s from 8 clients
- pub/sub delivery and subscribe-mode restrictions
- AOF restart recovery, TTLs restored as absolute times, rewrite shrinking the file, and **recovery from a torn tail**
- malformed protocol input

It was also checked by hand against the official `redis-py` client: 5,000 pipelined `INCR`s took about 25 ms on a 2-core VM.

## Limitations

A single logical database (`db0`). `BGREWRITEAOF` runs in the foreground under the lock. There is no RESP3, replication or cluster mode, and there are no sorted sets or streams.

## License

MIT
