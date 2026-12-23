# async_postgres

Async PostgreSQL client in Nim.

## Features

### Protocol & Connection
- PostgreSQL wire protocol v3 (3.0 by default; 3.2 via `max_protocol_version` / `ConnConfig.maxProtocolVersion` for PostgreSQL 18+)
- Simple Query and Extended Query Protocol
- Pipeline mode — batch multiple operations in a single network round trip
- Connection pooling with health checks, a session reset on each release, and an `afterConnect` hook
- Pool cluster with read replica routing
- SSL/TLS support (disable, allow, prefer, require, verify-ca, verify-full) with optional client certificate authentication (mTLS)
- `sslnegotiation` mode (postgres, direct) for Direct SSL connections (PostgreSQL 17+)
- MD5, SCRAM-SHA-256 and SCRAM-SHA-256-PLUS authentication
- `channel_binding` policy (disable, prefer, require) to harden SCRAM against downgrade
- `credentialsProvider` for per-connection credentials (expiring tokens such as AWS RDS IAM, rotated secrets)
- DSN connection string parsing, filled in like libpq from `PG*` environment variables, `pg_service.conf` and `.pgpass`
- Unix socket connection
- Multi-host failover, with `load_balance_hosts=random` to spread connections across hosts
- Target session attributes (any, read-write, read-only, primary, standby, prefer-standby)

### Queries & Statements
- `sql` macro — compile-time `{expr}` placeholder extraction with automatic parameterization
- `?`-style placeholders (`sqlParams`) for db_connector compatibility
- Prepared statements with server-side statement cache (LRU eviction)
- Server-side cursors (streaming row chunks)
- Transactions (`withTransaction`)
- COPY IN / COPY OUT (buffered and streaming), including typed rows in binary COPY (`copyInRows`, `copyOutRows`)
- Large Object API (streaming binary data)
- LISTEN/NOTIFY with auto-reconnect
- Advisory locks (session/transaction, exclusive/shared)
- Logical and physical replication (pgoutput decoder for logical streams,
  including streaming of large in-progress transactions and two-phase commit)

### Types
- Typed parameters (`pgParams` / `toPgParam`) and row accessors (`getStr`, `getInt`, ...)
- Row-to-object mapping by column name (`row.to(User)`, `qr.to(seq[User])`)
- UUID type (`PgUuid`)
- Numeric type (`PgNumeric` — arbitrary-precision decimal)
- JSON/JSONB (`JsonNode`)
- Array types with binary format support
- Range and multirange types (`int4range`, `tsrange`, `daterange`, ...)
- Composite types (user-defined row types via `pgComposite` macro)
- Enum types (user-defined enums via `pgEnum` macro)
- Domain types (user-defined domains via `pgDomain` macro)
- Network types (`inet`, `cidr`, `macaddr`, `macaddr8`)
- Geometric types (`point`, `line`, `lseg`, `box`, `path`, `polygon`, `circle`)
- Text search types (`tsvector`, `tsquery`)
- Bit string types (`bit`, `varbit`)
- Interval type (`PgInterval`)
- hstore type (`PgHstore` — extension; requires `lookupTypeOids` for binary encoding)
- XML type (`PgXml`)

### Performance
- Automatic binary format selection for known-safe types
- Compile-time binary format lookup tables
- Zero-copy binary array decoding
- Optimized protocol encoding with minimized allocations

### Observability
- Tracing hooks for connection, query, prepared statement, pipeline, COPY, and pool operations

### Platform
- Async backend: [asyncdispatch](https://nim-lang.org/docs/asyncdispatch.html) (default) or [chronos](https://github.com/status-im/nim-chronos)

## Requirements

- Nim >= 2.2.4

- [chronos](https://github.com/status-im/nim-chronos) >= 4.4.0 (Only chronos backend)

- [nim-bearssl](https://github.com/status-im/nim-bearssl) >= 0.2.11 (Only chronos backend; TLS 1.2 only due to BearSSL limitation)

## Installation

```sh
nimble install async_postgres
```

## Basic Usage

```nim
import pkg/async_postgres

proc main() {.async.} =
  let conn = await connect("postgresql://myuser:mypass@127.0.0.1:5432/mydb")
  defer: await conn.close()

  # Insert with typed parameters
  let name = "Alice"
  let age = 30'i32
  let cr = await conn.exec(sql"INSERT INTO users (name, age) VALUES ({name}, {age})")
  echo "Inserted: ", cr.affectedRows

  # Query multiple rows
  let minAge = 25'i32
  let row = await conn.query(sql"SELECT id, name, age FROM users WHERE age > {minAge}")
  for r in row:
    echo r.getStr("name"), " age=", r.getInt("age")

  # Query a single value
  let count = await conn.queryValueOrDefault("SELECT count(*) FROM users", default = "0")
  echo "Total users: ", count

waitFor main()
```

## Reconnection Policy

- **Connection pool (`PgPool` / `PgPoolCluster`)** — broken connections are
  discarded on `acquire` and `release`.
- **Direct `PgConnection`** — never reconnects on its own: per-query retry is
  unsafe for non-idempotent statements and open transactions, so call
  `connect(...)` again or use the pool.
- **LISTEN/NOTIFY** — the one exception. The listen pump reconnects with
  backoff and re-subscribes every channel, but a NOTIFY sent while it is down
  is lost (catch up in `onReconnect`), session state such as `SET ROLE` does
  not carry over, and it can give up (watch `onListenError`).
- **Retry classification** — `retryAdvice(err)` returns `raRetry`, `raStop` or
  `raUnclear` for any failure. A config fault raises `PgConfigError`, not a
  `PgConnectionError`, so reconnect loops do not retry it; a cancellation and
  an oversized message are `raStop` too. `raRetry` still does not make
  replaying a `COMMIT` safe.

See [pg_pool](https://fox0430.github.io/async-postgres/async_postgres/pg_pool.html),
[pg_errors](https://fox0430.github.io/async-postgres/async_postgres/pg_errors.html)
and `onReconnect` in the API docs for the details.

## Async Backend

By default, asyncdispatch is used. To use chronos:

```sh
# asyncdispatch (default)
nim c your_app.nim
# asyncdispatch with ssl
nim c -d:ssl your_app.nim

# chronos
nim c -d:asyncBackend=chronos your_app.nim
```

**chronos is recommended.** chronos supports proper future cancellation, which enables reliable timeout handling and clean connection teardown. asyncdispatch lacks real cancellation — timed-out futures continue running in the background, and `cancelAndWait` is a no-op.

TLS uses OpenSSL on asyncdispatch and BearSSL (via
[nim-bearssl](https://github.com/status-im/nim-bearssl)) on chronos. Without
`-d:ssl`, asyncdispatch connects in plaintext under `sslmode=prefer`/`allow`
and raises `PgConfigError` for settings that need TLS. Differences to weigh
when choosing a backend:

- chronos negotiates TLS 1.2 only, so `ssl_min_protocol_version=TLSv1.3` is a
  `PgConfigError` there (unless `sslmode=disable` or every host is a Unix
  socket; under `sslmode=allow` only the TLS attempt fails, unless
  `channel_binding` or `require_auth` needs TLS); asyncdispatch
  also uses 1.3 when offered, and takes both `ssl_min_protocol_version` and
  `ssl_max_protocol_version`. Without `-d:ssl` the two have no effect, which a
  plaintext connection reports on stderr.
- chronos fails the handshake on an expired or not-yet-valid server
  certificate even under `allow`/`prefer`, and `require` without a CA, where
  asyncdispatch does not check it.
- chronos refuses `verify-full` to an IP-literal host.
- chronos sends SNI only under `verify-full` (`sslsni` has no effect).

As in libpq, `require` verifies the server against `sslrootcert` when one is
set, and `parseDsn` fills unset TLS files from `~/.postgresql` (`root.crt`,
`postgresql.crt`, `postgresql.key`). `sslrootcert=system` verifies the server
under `verify-full` against the system's root certificates: OpenSSL's default
paths on asyncdispatch, and `SSL_CERT_FILE`, `SSL_CERT_DIR` or the OS bundle
on chronos.

The [API docs](https://fox0430.github.io/async-postgres/async_postgres.html#async-backend)
list every TLS difference and the stderr-only downgrade notices, and show how
to catch the `sslmode=prefer` plaintext fallback with `conn.sslEnabled`.
`ConnConfig.sslCert` / `sslKey` describe client certificates (mTLS);
`sslPassword` (`sslpassword` in a DSN) decrypts a passphrase-protected key.
`sslCertRequired` (`sslcertmode=require`) refuses a server that does not ask for
the client certificate. On a Unix socket, `requirePeer` (`requirepeer`) refuses
a server that does not run as that OS user.
Where the server is verified against a CA, `sslCrlFile` / `sslCrlDir`
(`sslcrl` / `sslcrldir`, or the default `~/.postgresql/root.crl`) check its
chain for revoked certificates on asyncdispatch; chronos cannot, and refuses
them. Without a CA, as under `require` with no `sslrootcert`, they are
ignored with a notice on stderr.

## Examples

The [examples](examples/) directory contains runnable samples:

- [basic_query](examples/basic_query.nim) — Connect, insert, and query rows
- [query_variants](examples/query_variants.nim) — `queryExists` / `queryValueOrDefault` / `queryValueOpt` / `queryRowOpt` / `queryColumn` / `queryEach` / `simpleExec` / `simpleQuery`
- [query_direct](examples/query_direct.nim) — Low-allocation `queryDirect` / `execDirect` macros for hot paths (parameter encoding is allocation-free)
- [prepared_statement](examples/prepared_statement.nim) — Server-side prepared statements
- [transaction](examples/transaction.nim) — Transaction control with rollback and isolation levels
- [cursor](examples/cursor.nim) — Server-side cursors for streaming large result sets
- [pipeline](examples/pipeline.nim) — Batch multiple operations in a single round trip
- [copy](examples/copy.nim) — Bulk import/export with COPY protocol
- [large_object](examples/large_object.nim) — Large Object API for binary data
- [listen_notify](examples/listen_notify.nim) — LISTEN/NOTIFY
- [pool](examples/pool.nim) — Connection pooling
- [pool_cluster](examples/pool_cluster.nim) — Read/write splitting with pool cluster
- [advisory_lock](examples/advisory_lock.nim) — Application-level distributed locking
- [replication](examples/replication.nim) — Logical replication with pgoutput

## Documentation

https://fox0430.github.io/async-postgres/async_postgres.html

## License

MIT
