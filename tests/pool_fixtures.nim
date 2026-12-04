## Hand-built pools and connections for the pool unit tests, which drive the
## pool's internals without dialing.

import std/[deques, importutils, tables]

import ../async_postgres/[async_backend, pg_protocol]
import ../async_postgres/pg_connection/types
import ../async_postgres/pg_pool {.all.}

privateAccess(PgPool)
privateAccess(PgConnection)
privateAccess(PooledConn)

proc mockConn*(state: PgConnState = csReady, pool: PgPool = nil): PgConnection =
  PgConnection(
    recvBuf: @[],
    state: state,
    txStatus: tsIdle,
    serverParams: initTable[string, string](),
    createdAt: Moment.now(),
    ownerPool: pool,
  )

proc makePool*(
    maxSize: int = 5, minSize: int = 0, resetQuery = "", pipelined = false
): PgPool =
  PgPool(
    config: PoolConfig(
      connConfig: ConnConfig(host: "localhost", port: 5432),
      minSize: minSize,
      maxSize: maxSize,
      maxWaiters: -1,
      maintenanceInterval: seconds(30),
      # Off unless a test asks: session resets have suites of their own.
      resetQuery: resetQuery,
      pipelined: pipelined,
    ),
    idle: initDeque[PooledConn](),
    active: 0,
    waiters: initDeque[Waiter](),
    waiterCount: 0,
    closed: false,
  )

proc toPooled*(conn: PgConnection): PooledConn =
  PooledConn(conn: conn, lastUsedAt: Moment.now())

proc closeErrors*(pool: PgPool): ref seq[ref CatchableError] =
  ## Errors `pool` reports to `onPoolCloseError`, recorded on a new tracer.
  let log = new seq[ref CatchableError]
  let tracer = PgTracer()
  tracer.onPoolCloseError = proc(data: TracePoolCloseErrorData) {.gcsafe, raises: [].} =
    log[].add(data.err)
  pool.config.tracer = tracer
  log
