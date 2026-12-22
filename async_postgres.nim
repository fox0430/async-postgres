## Async PostgreSQL client for Nim.
##
## Implements the PostgreSQL wire protocol v3 with full support for the
## extended query protocol, connection pooling, SSL/TLS, and binary format
## optimization.
##
## Async Backend
## =============
## Select at compile time with ``-d:asyncBackend=asyncdispatch`` (default) or
## ``-d:asyncBackend=chronos``.
##
## TLS backend differences
## -----------------------
## asyncdispatch uses OpenSSL (``-d:ssl``) and chronos uses BearSSL (via
## nim-bearssl).
##
## ==========================  ======================================  ====================================
## Behavior                    asyncdispatch (OpenSSL)                 chronos (BearSSL)
## ==========================  ======================================  ====================================
## Negotiated TLS              1.2 minimum, 1.3 when offered;          Pinned to 1.2; ``sslTls13`` as
##                             ``sslMin/MaxProtocolVersion`` narrow    ``sslMinProtocolVersion`` is a
##                             it. A ``MaxProtocol`` in openssl.cnf    ``PgConfigError`` (not with
##                             below the minimum is a                  ``sslDisable`` or only Unix
##                             ``PgConfigError``, unless               sockets; ``sslAllow`` fails
##                             ``sslMaxProtocolVersion`` overrides     on its TLS attempt only,
##                             it (``sslPrefer`` still takes a         unless auth needs TLS)
##                             server without TLS in plaintext,
##                             unless ``sslCertRequired``;
##                             ``sslAllow`` as on chronos)
## Expired/not-yet-valid cert  Accepted (not verified) under           Handshake fails with
##                             ``allow``/``prefer``, and ``require``   ``PgConnectionError``
##                             without ``sslrootcert``
## IP host, ``verify-full``    Verifies IP SANs (``PgSecurityError``   Refused with ``PgSecurityError``
##                             if OpenSSL lacks ``SSL_get0_param``     (dNSName SAN only)
##                             or ``X509_VERIFY_PARAM_set1_ip_asc``)
## Single-label wildcard       ``*.internal`` does not match           Matches, as in libpq
##                             ``db.internal`` under ``verify-full``
##                             (``PgSecurityError``)
## SNI                         Every ``sslmode`` (except IP/empty      ``verify-full`` only; ``sslsni`` has
##                             host, a host name of 256 bytes or       no effect
##                             more, or ``sslsni=0``)
## Host name >= 256 bytes      Under ``verify-full``: verified; the    Under ``verify-full``: refused with
##                             ClientHello carries no SNI, with no     ``PgSecurityError``
##                             notice
## ``TRUSTED CERTIFICATE``     In ``sslrootcert``                      Skipped, so the CA is not trusted
##                             (``openssl x509 -trustout``): aux       (``PgConfigError`` if no other CA is
##                             trust settings honoured                 left); export CAs as plain
##                                                                     ``CERTIFICATE``
## ``sslrootcert=system``      OpenSSL's default paths, as libpq:      ``SSL_CERT_FILE``, else the hashed
##                             ``SSL_CERT_FILE`` and ``SSL_CERT_DIR``  names in ``SSL_CERT_DIR``, else the
##                             or the build's ``OPENSSLDIR``; with     first bundle ``std/ssl_certs`` finds
##                             no root there the handshake fails       (Windows: ``cacert.pem`` beside the
##                             (``PgSecurityError``)                   program or on ``PATH``); none is a
##                                                                     ``PgConfigError``
## Root CA without CA:TRUE     Accepted as a CA with                   Refused as a CA with
##                             ``keyUsage`` keyCertSign; a bare        ``PgSecurityError``
##                             root and ``CA:FALSE`` are refused
##                             as a CA
## Client cert, key, root CA   Staged as temp files (owner-only on     Decoded in memory
##                             POSIX, ``/dev/shm`` preferred on
##                             Linux), deleted once loaded
## Encrypted client key        Whatever OpenSSL decrypts with          PKCS#8 (``ENCRYPTED PRIVATE KEY``)
##                             ``sslPassword``, up to its passphrase   with PBES2, PBKDF2 (HMAC-SHA1 or
##                             buffer (1024 bytes)                     SHA224 to SHA512) and AES-CBC only;
##                                                                     ``PgConfigError`` otherwise
## CRL file or directory       ``sslCrlFile`` / ``sslCrlDir``: read    Either is a ``PgConfigError``
##                             on each connection and checked for      wherever a CA is checked (BearSSL
##                             the whole chain wherever a CA is        cannot check revocation)
##                             checked
## ``sslCertRequired``         ``PgConfigError`` if libssl lacks       Always supported; also refuses when
##                             ``SSL_set_cert_cb``; checks only that   an EC client key fits no signature
##                             the server asked, as libpq does         algorithm the server accepts
## ALPN ``postgresql``         Sent unless libssl lacks                Always sent
##                             ``SSL_CTX_set_alpn_protos`` (then
##                             traditional mode sends none and
##                             direct mode fails); if that call
##                             errors, the connect fails in either
##                             mode
## ==========================  ======================================  ====================================
##
## A certificate refused as a CA (``CA:FALSE``, or a root OpenSSL rates not
## CA-capable) is still usable as a **direct pin**: with the server's own
## certificate in ``sslrootcert``, both backends verify it — BearSSL matches
## the DN and public key, whatever the CA flag says.
##
## Both backends trust only the pinned ``sslrootcert``, or the system's roots
## with ``sslrootcert=system`` (never the Windows or macOS certificate store),
## enforce ALPN for ``sslnegotiation=direct`` only, and drop from
## SCRAM-SHA-256-PLUS to SCRAM-SHA-256 under ``channel_binding=prefer`` when
## the server certificate is unavailable (``require`` fails the connect on
## both).
##
## Under ``verify-full`` both backends take a wildcard only as the whole
## leftmost label, as libpq does: ``*.example.com`` matches ``db.example.com``
## but ``db*.example.com`` matches nothing. A host name starting with ``.`` is
## refused with ``PgSecurityError`` before dialing; libpq would accept a
## certificate name equal to it, which neither TLS library can be limited to.
## On asyncdispatch, verifying a host name needs ``SSL_set1_host``,
## ``SSL_get0_param`` and ``X509_VERIFY_PARAM_set_hostflags``; if any of them
## is missing, the connect fails with ``PgSecurityError``.
##
## ``sslrootcert`` is checked under ``verify-ca`` / ``verify-full``, and under
## ``require`` when one is set, as in libpq; ``allow`` / ``prefer`` leave it
## unused. A DSN's ``sslrootcert=`` is read while the DSN is parsed, whatever
## the mode, so a missing or unreadable file is a ``PgConfigError``.
## ``parseDsn`` also reads libpq's default ``~/.postgresql/root.crt``,
## ``root.crl``, ``postgresql.crt`` and ``postgresql.key`` (see ``parseDsn``).
## ``sslrootcert=system`` (``ConnConfig.sslRootCertSystem``) takes
## ``verify-full`` only, which ``parseDsn`` sets when no sslmode is given, as
## libpq does; both backends read the system's roots on each connection.
##
## Downgrade and fallback notices
## ------------------------------
## These go to stderr only, one ``pg_connection:`` line per event:
##
## - the ``sslmode=prefer`` plaintext fallback after the server refuses SSL
## - a client certificate that will not be sent (no TLS support, a Unix-socket
##   connection, or that plaintext fallback, which then writes two lines),
##   unless it is libpq's default ``postgresql.crt``, which libpq drops silently
## - TLS version bounds in a build without TLS, which connects in plaintext
##   under ``sslmode=prefer`` / ``allow``
## - ``sslCrlFile`` or ``sslCrlDir`` set on a connection that negotiates TLS
##   but checks no CA, so that revocation is not checked either, or in a build
##   without TLS, which connects in plaintext
## - ``channel_binding=prefer`` passing over an offered SCRAM-SHA-256-PLUS for
##   lack of a server certificate (written once startup completes)
## - temp-file cleanup failures
##
## They are not reported to ``PgTracer`` and cannot be hooked, filtered, or
## suppressed. The plaintext fallback can be detected afterwards with:
##
## .. code-block:: nim
##   hasTls and conn.config.sslMode == sslPrefer and not conn.sslEnabled and
##     not isUnixSocket(conn.host)
##
## Any other plaintext connection is expected, not a fallback. To refuse it,
## check the ``connect`` result or raise from ``PoolConfig.afterConnect``;
## ``PgTracer.onConnectEnd`` can only observe it (``data.conn`` when
## ``data.err`` is nil). All three run after the startup and authentication
## exchange has crossed the plaintext link: only ``sslmode=require`` or
## stronger, or ``sslCertRequired``, prevents that. The LISTEN pump's in-place
## reconnect skips the first two, and ``onConnectEnd`` then gets a temporary
## connection, not the listener: check the listener in ``conn.onReconnect``,
## which fires once its channels are re-listened.
##
## Quick Start
## ===========
##
## .. code-block:: nim
##   import pkg/async_postgres
##
##   proc main() {.async.} =
##     let conn = await connect("postgresql://myuser:mypass@127.0.0.1:5432/mydb")
##     defer: await conn.close()
##
##     # Insert with typed parameters
##     let name = "Alice"
##     let age = 30'i32
##     let cr = await conn.exec(sql"INSERT INTO users (name, age) VALUES ({name}, {age})")
##     echo "Inserted: ", cr.affectedRows
##
##     # Query multiple rows
##     let minAge = 25'i32
##     let row = await conn.query(sql"SELECT id, name, age FROM users WHERE age > {minAge}")
##     for r in row:
##       echo r.getStr("name"), " age=", r.getInt("age")
##
##     # Query a single value
##     let count = await conn.queryValueOrDefault("SELECT count(*) FROM users", default = "0")
##     echo "Total users: ", count
##
##   waitFor main()
##
## Mapping rows to objects
## =======================
## ``row.to(T)`` reads a row into an object, a ``ref object`` or a tuple, and
## ``qr.to(seq[T])`` reads every row. Each field reads the column its name
## matches, ignoring case and ``_``; ``{.pgColumn: "name".}`` and
## ``{.pgSkip.}`` override that per field. See ``to`` in
## `pg_types <async_postgres/pg_types.html>`_ for the field types it reads.
##
## .. code-block:: nim
##   type User = object
##     id: int32
##     name: string
##     createdAt: DateTime
##     email: Option[string]
##
##   let users = (await conn.query(
##     "SELECT id, name, created_at, email FROM users")).to(seq[User])
##
## Choosing a query API
## ====================
## Four parameterised entry points are provided. They differ in how parameters
## are supplied and in the amount of per-call allocation:
##
## 1. `sql"..."` macro — compile-time ``{expr}`` interpolation
## ----------------------------------------------------------------------
## Most readable. ``{expr}`` placeholders are rewritten to ``$1, $2, …`` at
## compile time and the expressions are collected into a ``seq[PgParam]``.
## Works with `query`, `exec`, `pool.query`, `cluster.withReadConnection`, etc.
##
## .. code-block:: nim
##   let name = "Alice"
##   await conn.query(sql"SELECT id FROM users WHERE name = {name}")
##
## - Pros: concise; compile-time placeholder rewriting; SQL injection-safe.
## - Cons: still allocates a ``seq[PgParam]`` per call; ``{expr}`` must be a
##   compile-time-visible expression (not an ``openArray`` spread).
## - Use when: SQL is a literal and ergonomics matter more than zero-alloc.
##
## 2. `query`/`exec` with an explicit ``seq[PgParam]``
## ----------------------------------------------------------------------
## The baseline runtime API. Use when the SQL or the parameter list is
## constructed dynamically (e.g. conditional ``WHERE`` clauses).
##
## .. code-block:: nim
##   var params: seq[PgParam]
##   params.add name.toPgParam
##   params.add age.toPgParam
##   await conn.query("SELECT id FROM users WHERE name = $1 AND age > $2", params)
##
## The ``pgParams(a, b, c)`` macro builds a ``seq[PgParam]`` in one call. A
## second overload takes ``seq[PgParamInline]`` — constructed manually as
## ``@[toPgParamInline(a), toPgParamInline(b)]`` — which avoids per-parameter
## heap allocations for scalar types.
##
## 3. `queryDirect`/`execDirect` — low-allocation macros
## ----------------------------------------------------------------------
## Encodes parameters directly into the connection's send buffer at compile
## time; no intermediate ``seq[PgParam]`` or ``seq[byte]`` is built.
##
## .. code-block:: nim
##   let qr = await conn.queryDirect("SELECT name FROM users WHERE id = $1", myId)
##
## - Pros: no per-call allocations for the parameter path (building the
##   `QueryResult` still allocates); same statement cache semantics as `query`.
## - Cons: SQL must be a string literal/compile-time constant; arguments are
##   positional (``$1, $2, …``), no ``{expr}`` sugar.
## - Use when: the call site is on a hot path and params are scalars.
##
## 4. `simpleQuery`/`simpleExec` — simple query protocol
## ----------------------------------------------------------------------
## Parameter-less, text-only, single round trip. Allows multiple
## ``;``-separated statements and session-only commands that the extended
## protocol rejects (``SET``, ``LISTEN``, ``VACUUM``, …).
##
## .. code-block:: nim
##   discard await conn.simpleExec("SET search_path TO myschema, public")
##
## Quick decision table
## --------------------
## =========================  ===================================================
## Situation                   Prefer
## =========================  ===================================================
## Literal SQL, readability    ``sql"..."`` macro
## Dynamic SQL or params       ``query(sql, params)`` / ``exec``
## Hot path, scalar params     ``queryDirect`` / ``execDirect``
## ``SET`` / multi-statement   ``simpleQuery`` / ``simpleExec``
## =========================  ===================================================
##
## ``sql"..."``, ``query``/``exec``, and ``queryDirect``/``execDirect`` share
## the per-connection prepared-statement cache; ``simpleQuery``/``simpleExec``
## use the simple protocol and are not cached. A ``timeout`` parameter is
## accepted by ``query``/``exec``, ``queryDirect``/``execDirect``, and
## ``simpleQuery``/``simpleExec``; on timeout the connection is retired
## (``csClosed``) because the wire protocol desynchronises, unless the wire had
## settled (asyncdispatch always retires: the timed-out operation stays on the
## socket).
##
## Client encoding
## ===============
## ``client_encoding`` is pinned to UTF8. A non-UTF8 value in the config
## (including ``-c client_encoding=`` in ``options``) raises ``PgConfigError``,
## and a session reporting a switch away (``SET client_encoding``) is closed
## with ``PgProtocolError``. The switch is detected only after the fact, so do
## not change it within a query or pipeline.
##
## Modules
## =======
## - `pg_connection <async_postgres/pg_connection.html>`_ — Connection management, DSN parsing, SSL, LISTEN/NOTIFY
## - `pg_client <async_postgres/pg_client.html>`_ — Query execution, prepared statements, cursors, pipelines, transactions, COPY, low-alloc macros (``queryDirect``/``execDirect``)
## - `pg_pool <async_postgres/pg_pool.html>`_ — Connection pooling with health checks and maintenance
## - `pg_pool_cluster <async_postgres/pg_pool_cluster.html>`_ — Read replica pool cluster with automatic query routing
## - `pg_types <async_postgres/pg_types.html>`_ — Type conversions (``toPgParam``, row accessors, arrays, ranges, composites, enums)
## - `pg_protocol <async_postgres/pg_protocol.html>`_ — Wire protocol encoding/decoding
## - `pg_largeobject <async_postgres/pg_largeobject.html>`_ — Large Object API for streaming binary data
## - `pg_advisory_lock <async_postgres/pg_advisory_lock.html>`_ — Advisory lock API (session/transaction, exclusive/shared)
## - `pg_replication <async_postgres/pg_replication.html>`_ — Logical replication streaming with pgoutput decoder
## - `async_backend <async_postgres/async_backend.html>`_ — Async framework abstraction (asyncdispatch / chronos)
##
## Supported imports are ``pkg/async_postgres`` and the hub modules listed
## above. Importing a submodule directly (e.g.
## ``async_postgres/pg_connection/types``) is unsupported and carries no
## compatibility guarantee; only the re-exported surface is covered by
## semantic versioning. Promised vs sibling ``*`` exports are frozen in
## ``tests/api_surface.{public,internal}.golden``.

import
  async_postgres/[
    async_backend, pg_protocol, pg_types, pg_connection, pg_client, pg_pool,
    pg_pool_cluster, pg_largeobject, pg_advisory_lock, pg_sql, pg_replication,
  ]

# `pg_types`/`pg_connection`/`pg_client` whitelist themselves; the other
# modules expose only their public API surface. `pg_auth` is sibling plumbing
# (SCRAM/MD5) and is not re-exported.
export pg_types, pg_connection, pg_client
export pg_pool_cluster, pg_largeobject, pg_advisory_lock, pg_sql, pg_replication

# `pg_pool` — public pool API (internal gauges/helpers stay in the module).
export pg_pool.PoolConfig
export pg_pool.DefaultResetQuery
export pg_pool.PoolMetrics
export pg_pool.PooledConnHandle
export pg_pool.PgPool
export pg_pool.AfterConnectHook
export pg_pool.makeAfterConnectHook
export pg_pool.initPoolConfig
export pg_pool.poolConfig
export pg_pool.idleCount
export pg_pool.activeCount
export pg_pool.size
export pg_pool.pendingAcquires
export pg_pool.isClosed
export pg_pool.metrics
export pg_pool.connectRefusal
export pg_pool.resetSession
export pg_pool.newPool
export pg_pool.release
export pg_pool.resetSessionAndRelease
export pg_pool.acquire
export pg_pool.acquireHandle
export pg_pool.runAndRelease
export pg_pool.withConnection
export pg_pool.exec
export pg_pool.query
export pg_pool.queryEach
export pg_pool.queryRow
export pg_pool.queryRowOpt
export pg_pool.queryValue
export pg_pool.queryValueOpt
export pg_pool.queryValueOrDefault
export pg_pool.queryExists
export pg_pool.queryColumn
export pg_pool.simpleQuery
export pg_pool.simpleExec
export pg_pool.execInTransaction
export pg_pool.queryInTransaction
export pg_pool.notify
export pg_pool.withTransaction
export pg_pool.withTransactionRetry
export pg_pool.withTransactionDeadline
export pg_pool.withTransactionRetryDeadline
export pg_pool.withPipeline
export pg_pool.close

# `async_backend` is exported wholesale; it also re-exports the selected
# backend (asyncdispatch / chronos), supplying `async`, `waitFor`, etc.
export async_backend

# `pg_protocol` — the wire protocol codec and entry points. The inbound
# decoders and leaf encoders stay internal; the send-buffer helpers are
# re-exported because the `addParseDirect`/`addBindDirect` macros and advanced
# call sites resolve them in the caller's scope.
export pg_protocol.FrontendMessageKind
export pg_protocol.BackendMessageKind
export pg_protocol.DescribeKind
export pg_protocol.TransactionStatus
export pg_protocol.PgProtocolVersion
export pg_protocol.FieldDescription
export pg_protocol.CopyFormat
export pg_protocol.BackendMessage
export pg_protocol.ParseState
export pg_protocol.ParseResult
export pg_protocol.RowData
export pg_protocol.Row
export pg_protocol.syncMsg
export pg_protocol.flushMsg
export pg_protocol.copyDoneMsg
export pg_protocol.BinarySafeOids
export pg_protocol.maxInt16Count
export pg_protocol.maxInt32Len
export pg_protocol.DefaultMaxBackendMessageLen
export pg_protocol.MaxNegotiateProtocolOptions
export pg_protocol.MaxErrorOrNoticeFields
export pg_protocol.MaxSaslMechanisms
export pg_protocol.MaxServerParams
export pg_protocol.MaxServerParamsBytes
export pg_protocol.initRow
export pg_protocol.data
export pg_protocol.rowIdx
export pg_protocol.isBinarySafeOid
export pg_protocol.addInt16
export pg_protocol.addInt32
export pg_protocol.addCount16
export pg_protocol.addLen32
export pg_protocol.addCString
export pg_protocol.patchMsgLen
export pg_protocol.patchMsgLenAtomic
export pg_protocol.preflightParseDirect
export pg_protocol.preflightBindDirect
export pg_protocol.encodeStartup
export pg_protocol.encodeSSLRequest
export pg_protocol.encodePassword
export pg_protocol.encodeSASLInitialResponse
export pg_protocol.encodeSASLResponse
export pg_protocol.encodeQuery
export pg_protocol.addParse
export pg_protocol.addBind
export pg_protocol.addBindRaw
export pg_protocol.addDescribe
export pg_protocol.addExecute
export pg_protocol.addClose
export pg_protocol.addSync
export pg_protocol.addFlush
export pg_protocol.addCopyDone
export pg_protocol.encodeParse
export pg_protocol.encodeBind
export pg_protocol.encodeDescribe
export pg_protocol.encodeExecute
export pg_protocol.encodeClose
export pg_protocol.encodeSync
export pg_protocol.encodeFlush
export pg_protocol.encodeTerminate
export pg_protocol.encodeCancelRequest
export pg_protocol.encodeCopyData
export pg_protocol.encodeCopyDone
export pg_protocol.encodeCopyFail
export pg_protocol.newRowData
export pg_protocol.reuseRowData
export pg_protocol.clone
export pg_protocol.buildResultFormats
export pg_protocol.parseDataRowInto
export pg_protocol.parseBackendMessage
export pg_protocol.formatError
export pg_protocol.addCopyBinaryHeader
export pg_protocol.addCopyBinaryTrailer
export pg_protocol.addCopyTupleStart
export pg_protocol.addCopyFieldNull
export pg_protocol.addCopyFieldInt16
export pg_protocol.addCopyFieldInt32
export pg_protocol.addCopyFieldInt64
export pg_protocol.addCopyFieldFloat64
export pg_protocol.addCopyFieldFloat32
export pg_protocol.addCopyFieldBool
export pg_protocol.addCopyFieldText
export pg_protocol.addCopyFieldString
export pg_protocol.encodeStandbyStatusUpdate
