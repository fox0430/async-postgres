## PostgreSQL connection lifecycle, I/O, simple-query protocol, statement
## cache and LISTEN/NOTIFY support.
##
## This module is a thin re-export hub. The actual implementation lives in
## the `pg_connection/` subdirectory:
##
## - `pg_connection/types`        — `PgConnection`, `ConnConfig`, the
##                                  tracing data types, the `PgTracer`
##                                  hook record, and the tracing helper
##                                  templates (`withConnTracing`,
##                                  `withTracing`). Also the operations
##                                  that keep `PgConnection`'s private
##                                  fields consistent and assemble the
##                                  outgoing messages: send-buffer
##                                  builders, receive buffering,
##                                  wire-debt counters, the statement
##                                  cache with its Close queues, the
##                                  notification queue, and the replication
##                                  write queue.
## - `pg_connection/dsn`          — DSN parsing (URI and libpq
##                                  keyword=value formats) plus
##                                  `initConnConfig` and `parseDsn`.
## - `pg_connection/buffer_io`    — send buffering and message parsing
##                                  (`nextMessage`, `recvMessage`,
##                                  `sendMsg`), TCP keepalive,
##                                  `closeTransport`, `isConnected` /
##                                  `socketHasFin`, and the `getHosts`
##                                  host helper.
## - `pg_connection/ssl`          — SSL negotiation (`negotiateSSL`) for
##                                  chronos+BearSSL and asyncdispatch+OpenSSL.
## - `pg_connection/simple_query` — simple-query / simple-exec / ping,
##                                  `cancel` / `invalidateOnTimeout`,
##                                  `checkSessionAttrs`, `quoteIdentifier`,
##                                  `quoteLiteral`, `QueryResult` helpers.
## - `pg_connection/lifecycle`    — `connect` / `connectToHost` / `close`,
##                                  `orderedHosts` (load-balanced host
##                                  ordering) and the SCRAM/require_auth
##                                  helpers.
## - `pg_connection/notify`       — LISTEN/NOTIFY pump, `waitNotification`,
##                                  `reconnectInPlace`.
## - `pg_connection/type_lookup`  — `lookupTypeOids` generic helper to
##                                  resolve type names to OIDs via
##                                  `to_regtype` (extension types like
##                                  `hstore`, `citext`, etc.).
##
## What this hub re-exports is the public API. Submodules are internal: Nim
## needs `*` for sibling use, so their exports are wider than the promised
## surface (`tests/api_surface.public.golden` vs `.internal.golden`).

import pg_errors
import
  pg_connection/[types, dsn, buffer_io, simple_query, lifecycle, notify, type_lookup]

# `setPerHost` and `newStartupError` are sibling-only (`connect` builds its
# errors with them).
export pg_errors except setPerHost, newStartupError

# `types` — public types, the tracer hook data types and the tracing helpers.
export types.PgConnState
export types.state
export types.SslMode
export types.SslNegotiation
export types.SslProtocolVersion
export types.ChannelBindingMode
export types.AuthMethod
export types.TargetSessionAttrs
export types.LoadBalanceHosts
export types.HostEntry
export types.CredentialsRequest
export types.ConnCredentials
export types.CredentialsProvider
export types.makeCredentialsProvider
export types.ConnConfig
export types.`$`
export types.repr
export types.PgTracer
export types.Notification
export types.NotifyCallback
export types.Notice
export types.NoticeCallback
export types.ReconnectCallback
export types.NotifyOverflowCallback
export types.ListenErrorCallback
export types.CachedStmt
export types.dialAddr
export types.displayHost
export types.QueryResult
export types.CopyResult
export types.CopyOutInfo
export types.CopyInInfo
export types.CopyOutCallback
export types.CopyInCallback
export types.PgPoolOwner
export types.PgConnection
export types.RowCallback
export types.ClientCertPairingErrorMsg
export types.TraceContext
export types.TraceCopyDirection
export types.TraceConnectStartData
export types.TraceConnectEndData
export types.TraceQueryStartData
export types.TraceQueryEndData
export types.TracePrepareStartData
export types.TracePrepareEndData
export types.TracePipelineStartData
export types.TracePipelineEndData
export types.TraceCopyStartData
export types.TraceCopyEndData
export types.TracePoolAcquireStartData
export types.TracePoolAcquireEndData
export types.TracePoolReleaseStartData
export types.TracePoolReleaseEndData
export types.TracePoolDoubleReleaseData
export types.TracePoolCloseErrorData
export types.TraceTransportCloseErrorData
export types.TransportCloseStage
export types.CleanupKind
export types.CleanupSkipReason
export types.TraceCleanupSkippedData
export types.TraceLeakedSessionLocksData
export types.TraceInsecureAuthData
export types.TraceDeprecatedAuthData
export types.TraceAdvisoryUnlockFailedData
export types.txStatus
export types.pid
export types.protocolVersion
export types.host
export types.port
export types.config
export types.createdAt
export types.sslEnabled
export types.serverParams
export types.serverParam
export types.notifyDropped
export types.listenError
export types.notifyMaxQueue
export types.`notifyMaxQueue=`
export types.notifyMaxQueueBytes
export types.`notifyMaxQueueBytes=`
export types.listenReconnectMaxAttempts
export types.`listenReconnectMaxAttempts=`
export types.listenReconnectMaxBackoff
export types.`listenReconnectMaxBackoff=`
export types.stmtCacheCapacity
export types.`stmtCacheCapacity=`
export types.withConnTracing
export types.withTracing

# `dsn` — the documented DSN entry points.
export dsn.initConnConfig
export dsn.parseDsn
export dsn.validateConnConfig

# `buffer_io` — public connection I/O and keepalive surface.
export types.isUnixSocket
export buffer_io.unixSocketPath
export buffer_io.getHosts
export buffer_io.makeCopyOutCallback
export buffer_io.makeCopyInCallback
export buffer_io.socketHasFin
export buffer_io.socketHasPendingData
export buffer_io.isConnected

# `simple_query` — the simple-query protocol and query-result helpers.
export simple_query.len
export simple_query.columnIndex
export simple_query.rows
export simple_query.items
export simple_query.to
export simple_query.quoteIdentifier
export simple_query.quoteLiteral
export simple_query.cancel
export simple_query.cancelNoWait
export simple_query.invalidateOnTimeout
export simple_query.simpleExec
export simple_query.simpleQuery
export simple_query.ping
export simple_query.checkSessionAttrs

# `lifecycle` — connect / close and host ordering.
export lifecycle.close
export lifecycle.orderedHosts
export lifecycle.connect
export lifecycle.connectToHost

# `notify` — LISTEN / NOTIFY pump and waiters.
export notify.onNotify
export notify.onListenError
export notify.onNotice
export notify.onReconnect
export notify.onNotifyOverflow
export notify.listen
export notify.unlisten
export notify.stopListening
export notify.waitNotification

# `type_lookup` — extension type OID resolution.
export type_lookup.TypeOidInfo
export type_lookup.lookupTypeOids
