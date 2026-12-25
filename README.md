[![progress-banner](https://backend.codecrafters.io/progress/redis/07c3148e-00fa-4461-8b01-418b4b1ca55d)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

# redis-csharp

A Redis-compatible server written in C# using only the .NET standard library. It speaks the
real Redis protocol, so `redis-cli`, ordinary Redis clients and even real Redis replicas can
talk to it. Built for the CodeCrafters
["Build Your Own Redis"](https://codecrafters.io/challenges/redis) challenge.

![A redis-cli session covering sorted sets, geo queries, streams, replication and crash recovery](docs/demo.png)

## Run it

You need the [.NET 9 SDK](https://dotnet.microsoft.com/download/dotnet/9.0).

```sh
./your_program.sh --port 6379
redis-cli -p 6379 SET hello world
```

To run a replica, or to keep data across restarts:

```sh
./your_program.sh --port 6380 --replicaof "127.0.0.1 6379"
./your_program.sh --dir ./data --appendonly yes
```

`--dbfilename`, `--appenddirname`, `--appendfilename` and `--appendfsync`
(`always`, `everysec` or `no`) work as they do in Redis.

## Supported commands

| Area | Commands |
| --- | --- |
| Strings | `SET` (`EX` `PX` `EXAT` `PXAT` `KEEPTTL` `NX` `XX` `GET`), `GET`, `INCR`, `STRLEN` |
| Bitmaps | `SETBIT`, `GETBIT`, `BITCOUNT`, `BITOP` |
| Lists | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP`, `BLPOP` |
| Sorted sets | `ZADD`, `ZRANK`, `ZRANGE` (by index), `ZCARD`, `ZSCORE`, `ZREM` |
| Geospatial | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (`FROMLONLAT` with `BYRADIUS`) |
| Streams | `XADD`, `XRANGE`, `XREAD` (with `COUNT` and `BLOCK`) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Pub/sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Replication | `REPLCONF`, `PSYNC`, `WAIT` |
| Keys | `DEL`, `TYPE`, `KEYS`, `FLUSHALL` |
| Server | `PING`, `ECHO`, `INFO`, `CONFIG GET`, `SELECT 0`, `AUTH`, `ACL WHOAMI/GETUSER/SETUSER`, `RESET`, `QUIT` |

## How it works

```mermaid
flowchart LR
    client[Client] --> connection["Connection.cs, Resp.cs<br>one task per connection"]
    connection --> core["RedisServer.cs<br>one command at a time"]
    core --> commands["RedisServer.*.cs<br>commands by area"]
    commands --> data[("data")]
    commands -->|every write| log["RedisServer.Persistence.cs"]
    log --> aof[Append-only file]
    log --> replicas[Replicas]
```

- **Parsing:** `Resp.cs` reads commands by byte length, so pipelined, split and binary input all work.
- **Atomicity:** connections are read in parallel, but one lock is held for the whole of each
  command or `EXEC`. Blocked clients wait without holding it.
- **Commands:** `RedisServer.Commands.cs` has the only command table. Clients, `EXEC`,
  replication and the append-only file all use it.
- **Writes:** every write calls `Changed`, which invalidates `WATCH`, wakes blocked clients and
  logs the command. Expiries and generated stream IDs are made absolute first, so a replay
  gives the same result.

## Tests

The tests are written in Python with no dependencies. They build the server, start real
processes and talk to them over TCP:

```sh
python3 tests/test_server.py
```

## Limitations

- RDB files are read, not written, and only string values are supported. This also applies to
  the snapshot that a real Redis master sends.
- The append-only file is never rewritten, so it grows with every write.
- Expired keys are removed when they are next used, not in the background.
- There is one user (`default`) and one database (`0`).
