import std/[deques, macros, options]

import async_backend, pg_gensym, pg_protocol, pg_types, pg_client
import pg_connection/[types, buffer_io, simple_query, lifecycle]
import pg_client/[transaction, pipeline]

declareAsyncCallback(
  AfterConnectHook, proc(conn: PgConnection): Future[void],
  "Callback run on each connection the pool opens; see `PoolConfig.afterConnect`.",
)

template makeAfterConnectHook*(body: untyped): AfterConnectHook =
  ## Create an ``AfterConnectHook`` that works with both asyncdispatch and chronos.
  ## Inside ``body``, the new connection is available as ``conn: PgConnection``.
  ##
  ## .. code-block:: nim
  ##   let hook = makeAfterConnectHook:
  ##     discard await conn.prepare("user_by_id", "SELECT * FROM users WHERE id = $1")
  ##
  ## Kept module-local: routing this through a shared template with an
  ## `untyped`/`typedesc` param for the parameter type trips asyncdispatch's
  ## `{.async.}` macro ("cannot use symbol of kind 'func' as a 'param'").
  when hasChronos:
    AfterConnectHook(
      proc(conn {.inject.}: PgConnection) {.async: (raises: [CatchableError]).} =
        body
    )
  else:
    AfterConnectHook(
      proc(conn {.inject.}: PgConnection) {.async.} =
        body
    )

const DefaultResetQuery* =
  "CLOSE ALL; SET SESSION AUTHORIZATION DEFAULT; RESET ALL; UNLISTEN *; " &
  "SELECT pg_catalog.pg_advisory_unlock_all(); DISCARD TEMP; DISCARD SEQUENCES"
  ## The default `PoolConfig.resetQuery`: `DISCARD ALL` without its
  ## `DEALLOCATE ALL` and `DISCARD PLANS`, so the statement cache survives.
  ## Returns the session to how `connect` left it (startup parameters such as
  ## a `role` or `search_path` in `extraParams` stay) and keeps prepared
  ## statements, those made with SQL `PREPARE` included.

type
  PoolConfig* = object
    ## Configuration for the connection pool. Create via `initPoolConfig`.
    connConfig*: ConnConfig
    minSize*: int
      ## Minimum connections, idle or checked out, as `size()` counts them
      ## (default 1)
    maxSize*: int ## Maximum connections, as `size()` counts them (default 10)
    idleTimeout*: Duration
      ## Close idle connections after this duration (default 10min, ZeroDuration=disabled)
    maxLifetime*: Duration
      ## Max connection lifetime (default 1hr, ZeroDuration=disabled), measured
      ## from connect completion. A connection past it is closed, not reused: the
      ## idle scan of `acquire` and the maintenance sweep evict it, and `release`
      ## closes it rather than parking it or handing it to a waiter. A borrow
      ## already in flight is not interrupted, and a conn a `connect` has just
      ## produced is handed out once, however long the dial took.
    maintenanceInterval*: Duration
      ## Maintenance loop interval (default 30s). One that `isUnbounded`, such
      ## as `InfiniteDuration`, never runs the loop, and with it the idle
      ## sweep and the `minSize` refill.
    healthCheckTimeout*: Duration
      ## Ping idle connections older than this before returning (default 5s, ZeroDuration=disabled).
      ## Applies to plaintext connections. For TLS connections, see `tlsHealthCheckTimeout`.
      ## An idle connection that received bytes since it parked (a NOTIFY, or
      ## what a closing backend sends ahead of its FIN) is pinged regardless,
      ## by `acquire` and by the maintenance sweep, if the liveness probe sees
      ## them. It misses bytes a lower layer has already read off the socket:
      ## the TLS layer, or under chronos on Windows its posted read, which
      ## takes them as they arrive.
    tlsHealthCheckTimeout*: Duration
      ## Same as `healthCheckTimeout` but for TLS connections (default 500ms,
      ## ZeroDuration=disabled).
      ## The liveness probe cannot see bytes the TLS layer has already read off
      ## the socket, so TLS pools keep a much shorter idle window than plaintext.
    pingTimeout*: Duration
      ## Max time to wait for a health check ping response (default 5s, ZeroDuration=no timeout)
    acquireTimeout*: Duration
      ## Deadline for the entire `acquire` call (default 30s, ZeroDuration or
      ## about 146 years or more=no timeout). Idle health-check pings, a
      ## caller-driven connect, and the wait for a released connection all
      ## draw from this one budget, so acquire latency is bounded by
      ## ~`acquireTimeout` rather than
      ## `pingTimeout*N + connectTimeout + acquireTimeout`.
    maxWaiters*: int = -1
      ## Max queued acquire waiters, and when `pipelined` is true also the max
      ## depth of `pendingOps` before `pool.exec`/`pool.query` enqueue
      ## (default -1=unlimited, 0=reject immediately). Rejects with
      ## `PgPoolError(pekQueueFull)` when full.
    resetQuery*: string = DefaultResetQuery
      ## SQL run on each connection returned to the pool, one round trip
      ## (default `DefaultResetQuery`). Every release runs it in the
      ## background — a raw `release`, the `with*` macros and the pool's query
      ## procs alike, none waiting for it — and the connection holds its slot
      ## until it ends. A connection the pool closes instead skips it.
      ##
      ## The default undoes `SET`, `SET ROLE`, `SET SESSION AUTHORIZATION`,
      ## temporary tables, `LISTEN`, `WITH HOLD` cursors, session advisory
      ## locks and `currval`, back to the startup parameters: a `SET ROLE`
      ## returns to a `role` sent in `extraParams`, not to the login role.
      ## Prepared statements stay:
      ## the statement cache keeps working, and one made with SQL `PREPARE`
      ## reaches the next borrower, its text visible in
      ## `pg_prepared_statements`. "DISCARD ALL" drops those too, and the
      ## statement cache with them.
      ##
      ## "" disables it: the pool then clears only typed-API advisory locks and
      ## a changed `TimeZone`, and the rest reaches the next borrower. Set it
      ## behind PgBouncer in transaction mode, RDS Proxy or Supavisor: the
      ## first proxy needs no reset (a session is not kept between
      ## transactions), and RDS Proxy pins a session it sees `SET`, `RESET` or
      ## `DISCARD` on. A non-PostgreSQL server that rejects a statement in the
      ## default needs its own query, or "": a failed reset closes the
      ## connection (reported to the tracer's `onPoolCloseError`), so every
      ## borrow would dial. With `afterConnect` set, the reset that follows
      ## the hook fails first, and fails the connect: `newPool` and `acquire`
      ## raise `pekAfterConnectFailed`.
      ##
      ## `RESET ALL` returns parameters to the startup values of the server
      ## connection. Behind PgBouncer, that is the one PgBouncer opened: give
      ## its `[databases]` entry `datestyle=ISO` and `client_encoding=UTF8`,
      ## or a reset that lands on another output style or encoding fails as
      ## above, and `timezone=` with this client's zone, or each release
      ## costs a second round trip to set the `TimeZone` back.
      ##
      ## Treat as trusted operator config — do not build from untrusted input
      ## (executed via the simple query protocol, which allows multi-statement).
    resetQueryTimeout*: Duration = seconds(5)
      ## Deadline for each server round-trip in `resetSession` — covers
      ## `pg_advisory_unlock_all` (when session locks are dirty), `resetQuery`
      ## and the `TimeZone` restore (default 5s, ZeroDuration=no timeout). A
      ## hung server would otherwise stall the release path and starve the
      ## pool; on timeout the connection is closed and the release proceeds.
    afterConnect*: AfterConnectHook
      ## Runs on each connection the pool opens — `newPool`'s, the maintenance
      ## refill's and an `acquire`'s own dial — before the pool hands it out or
      ## parks it (default nil=none): `prepare`, `lookupTypeOids`, a `TimeZone`
      ## (the reset below undoes other `SET`s). Not run on a reused connection.
      ##
      ## A hook that raises, or leaves the connection not ready or inside a
      ## transaction, gets the connection closed and fails the connect, and so
      ## does a failure of the reset after it (below): `acquire` and `newPool`
      ## raise `pekAfterConnectFailed` with the error as `parent` (a failed
      ## reset's wrapped in a `PgError`), and the maintenance loop backs off as
      ## after a failed dial. Whatever it raises, neither the pool
      ## nor `retryAdvice` takes it for a refusal or a config fault: the pool
      ## never stops dialing over it.
      ##
      ## An `acquire`'s dial, hook and the reset after it share its
      ## `acquireTimeout` budget, and the maintenance loop gives the hook and
      ## reset `maintenanceInterval`; one cut short has its connection closed.
      ## `newPool` sets the hook no bound: a hung one hangs `newPool`, on
      ## asyncdispatch past any `wait` around it, so bound the hook's own
      ## queries (their `timeout`, or a `statement_timeout`).
      ##
      ## Right after the hook, the pool resets the session as a release does
      ## (`resetSession`), so the first borrower gets the session every later
      ## one does. The default `resetQuery` thus undoes the hook's `SET`s,
      ## `SET ROLE` included: send settings as startup `extraParams` instead.
      ## A `TimeZone` the hook sets is kept (the reset sets it back), and so
      ## are its prepared statements, unless `resetQuery` drops them ("DISCARD
      ## ALL", "DEALLOCATE ALL"). A session advisory lock it takes through the
      ## typed API reads as leaked: the reset reports it to
      ## `onLeakedSessionLocks` and unlocks it. The callbacks it registers
      ## (`onNotice`, `onNotify`, ...) are the ones each release puts back.
    tracer*: PgTracer ## Optional tracer for pool-level hooks (acquire/release)
    pipelined*: bool
      ## Enable implicit query batching for pool.exec/query (default false).
      ## When enabled, concurrent calls within the same event loop tick are
      ## batched into a single TCP write per connection using per-query SYNC
      ## for error isolation. One dispatch uses at most `maxSize div 2`
      ## connections (at least 1, or 2 when its ops mix finite and unlimited
      ## timeouts). A dispatch from a later tick can overlap a running one and
      ## takes its own share, so this does not bound the pool's total. A
      ## dispatch queues only for its first connection (one per timeout
      ## class) and takes the rest while an idle one or room under `maxSize`
      ## is free, so on a busy pool it runs on fewer. The ops on one
      ## connection run as one pipeline and settle when it ends, so each op's
      ## `timeout` covers the whole pipeline, and one that expires fails its
      ## op even if the server ran it. `maxPipelineSize` caps the ops one
      ## dispatch takes.
    maxPipelineSize*: int
      ## Max operations per pipeline batch per connection (default 0=unlimited).
      ## Only used when `pipelined` is true.
    connectBackoffInitial*: Duration
      ## First backoff after a maintenance-loop connect failure (default 1s,
      ## ZeroDuration=disabled, falls back to fixed `maintenanceInterval` retries).
    connectBackoffMax*: Duration
      ## Cap for exponential backoff growth (default 60s). Doubles each failure
      ## until reaching this value.

  PooledConn = object
    ## An idle connection held by the pool with its last-used timestamp.
    conn: PgConnection
    lastUsedAt: Moment

  Waiter = ref object
    fut: Future[PgConnection]
      ## Completed with a conn ready to use, or with nil for a slot granted by
      ## `grantSlots`: the waiter then checks `grant` or dials into it itself.
    cancelled: bool
    grant: PooledConn
      ## An idle conn granted with the slot, not yet checked; nil `conn` for
      ## an empty slot.

  PoolMetrics* = object ## Cumulative pool statistics.
    acquireCount*: int64 ## Total successful acquires
    acquireDuration*: Duration ## Total time spent waiting in acquire
    timeoutCount*: int64 ## Number of acquire timeouts
    createCount*: int64 ## Number of new connections created
    closeCount*: int64 ## Number of connections closed/discarded
    connectFailureCount*: int64
      ## Number of connect attempts that failed once `newPool` returned: a
      ## refusal, a config fault or a failure that may clear (a failed
      ## `afterConnect` is one). A dial cut short
      ## by an `acquire`'s budget counts in `timeoutCount` instead, and one a
      ## chronos cancel cuts short (the caller's, or `close()`'s) counts nowhere;
      ## asyncdispatch lets the dial end, and counts it.
    refusalCount*: int64
      ## Number of connect attempts the server refused; what tells a pool held
      ## below `minSize` by a refusal from an idle one.

  PooledConnHandle* = ref object
    ## A pool-borrowed connection paired with the pool it came from.
    ##
    ## Returned by `PgPool.acquireHandle` and `PgPoolCluster.readConnection` /
    ## `writeConnection`. The handle must be released with `release(h)` to
    ## return the connection to the pool — typically via `defer: h.release()`.
    ## Forgetting to release leaks the connection until the pool is closed.
    ##
    ## `release(h)` resets the session in the background (see
    ## `release(conn)`), as the `with*Connection` templates do.
    ##
    ## `pool` is the pool the connection was actually borrowed from. For
    ## `PgPoolCluster.readConnection` with `fallbackPrimary`, this can be
    ## either the replica or the primary depending on which served the
    ## acquire.
    conn*: PgConnection
    pool*: PgPool
    released: bool

  PendingOpKind = enum
    popExec
    popQuery

  PendingPoolOp = ref object
    kind: PendingOpKind
    sql: string
    params: seq[PgParam]
    paramsInline: seq[PgParamInline]
      ## Populated instead of `params` when `hasInline` is true — routes the
      ## op through the pipeline's / connection's `PgParamInline` fast path.
    hasInline: bool
    resultFormat: ResultFormat ## Only used for popQuery
    timeout: Duration
    execFut: Future[CommandResult] ## Non-nil for popExec
    queryFut: Future[QueryResult] ## Non-nil for popQuery

  PgPool* = ref object of PgPoolOwner
    ## Connection pool that manages a set of PostgreSQL connections.
    config: PoolConfig
    idle: Deque[PooledConn]
    active: int
    waiters: Deque[Waiter]
    waiterCount: int ## Number of non-cancelled waiters
    closed: bool
    maintenanceTask: Future[void]
    metrics: PoolMetrics
    pendingOps: Deque[PendingPoolOp] ## Queue for implicit pipeline batching
    dispatchScheduled: bool ## Whether a dispatch callback is pending
    pendingBackgroundTasks: seq[Future[void]]
      ## Fire-and-forget tasks tracked so `pool.close()` can drain them
      ## before returning. Populated by `closeNoWait` (connection closes)
      ## and the close of a connect an acquire's deadline orphaned.
    pendingResets: seq[Future[void]]
      ## Background resets (`resetThenFinishRelease`), kept apart so
      ## `pool.close()` can cut them short.
    bgTaskPruneAt, resetPruneAt: int
      ## Length at which the matching seq is next swept (`pruneFinished`).
    consecutiveConnectFailures: int
      ## Counter for exponential backoff in the maintenance loop. Reset to 0
      ## whenever a connect succeeds (in maintenance or acquire).
    nextConnectRetryAt: Moment
      ## Monotonic deadline before the maintenance loop may retry opening a
      ## connection; a past deadline means "no pending backoff".
    configFault: ref PgConfigError
      ## The `PgConfigError` the first failing connect raised, if any. The
      ## config never changes for the life of the pool, so no later connect can
      ## succeed: replenish stops, waiters get no empty slot, stranded waiters
      ## are failed, and an acquire that needs a new connection fails fast.
    lastRefusal: ref CatchableError
      ## The latest refusal since a connect last succeeded. Another kind of
      ## failure leaves it: dials come from uncoordinated places, so only a
      ## success says the refusal cleared. It paces the replenish; no waiter is
      ## failed with it (see `failStrandedWaiters`).
    dialsInFlight: int
      ## An acquire's dials under way, counting the empty slots granted to
      ## waiters not yet resumed: a refused pool's maintenance round makes no
      ## dial of its own beside them.

const bgTaskPruneThreshold = 16
  ## Least length at which `pruneFinished` sweeps, so a few tasks never cost a
  ## walk.

const pingBudgetFloor = milliseconds(10)
  ## Minimum remaining acquire-deadline budget required to start a
  ## health-check ping. Once a ping is on the wire, a timeout forces a close
  ## (the connection cannot be safely reused mid-ping), so a ping started
  ## with less than a realistic round trip's worth of budget would just burn
  ## a healthy connection on an acquire that is about to time out anyway.

proc validatePoolConfig(config: PoolConfig) {.raises: [ValueError].} =
  ## Reject invalid pool parameters. Shared by `initPoolConfig` and `newPool`
  ## so a directly constructed `PoolConfig` cannot skip the same checks.
  ##
  ## Durations are rejected when negative rather than silently treated as
  ## "disabled": `ZeroDuration` is the documented opt-out spelling, and a
  ## negative `maintenanceInterval` would otherwise turn the maintenance loop
  ## into a hot spin.
  if config.minSize < 0:
    raise newException(ValueError, "minSize must be >= 0, got " & $config.minSize)
  if config.maxSize < 1:
    raise newException(ValueError, "maxSize must be >= 1, got " & $config.maxSize)
  if config.minSize > config.maxSize:
    raise newException(
      ValueError,
      "minSize (" & $config.minSize & ") must be <= maxSize (" & $config.maxSize & ")",
    )
  if config.maxWaiters < -1:
    raise
      newException(ValueError, "maxWaiters must be >= -1, got " & $config.maxWaiters)
  if config.maxPipelineSize < 0:
    raise newException(
      ValueError, "maxPipelineSize must be >= 0, got " & $config.maxPipelineSize
    )
  if config.idleTimeout < ZeroDuration:
    raise newException(ValueError, "idleTimeout must be >= 0")
  if config.maxLifetime < ZeroDuration:
    raise newException(ValueError, "maxLifetime must be >= 0")
  if config.maintenanceInterval < ZeroDuration:
    raise newException(ValueError, "maintenanceInterval must be >= 0")
  if config.pingTimeout < ZeroDuration:
    raise newException(ValueError, "pingTimeout must be >= 0")
  if config.acquireTimeout < ZeroDuration:
    raise newException(ValueError, "acquireTimeout must be >= 0")
  if config.connectBackoffInitial < ZeroDuration:
    raise newException(ValueError, "connectBackoffInitial must be >= 0")
  if config.connectBackoffMax < config.connectBackoffInitial:
    raise newException(ValueError, "connectBackoffMax must be >= connectBackoffInitial")
  if config.healthCheckTimeout < ZeroDuration:
    raise newException(ValueError, "healthCheckTimeout must be >= 0")
  if config.tlsHealthCheckTimeout < ZeroDuration:
    raise newException(ValueError, "tlsHealthCheckTimeout must be >= 0")
  if config.resetQueryTimeout < ZeroDuration:
    raise newException(ValueError, "resetQueryTimeout must be >= 0")

proc initPoolConfig*(
    connConfig: ConnConfig,
    minSize = 1,
    maxSize = 10,
    idleTimeout = minutes(10),
    maxLifetime = hours(1),
    maintenanceInterval = seconds(30),
    healthCheckTimeout = seconds(5),
    tlsHealthCheckTimeout = milliseconds(500),
    pingTimeout = seconds(5),
    acquireTimeout = seconds(30),
    maxWaiters = -1,
    resetQuery = DefaultResetQuery,
    resetQueryTimeout = seconds(5),
    pipelined = false,
    maxPipelineSize = 0,
    connectBackoffInitial = seconds(1),
    connectBackoffMax = seconds(60),
    afterConnect: AfterConnectHook = nil,
): PoolConfig =
  ## Create a pool configuration with sensible defaults.
  ## Maintenance replenishes `size()` toward `minSize`, checked-out
  ## connections included; acquires dial up to `maxSize`.
  ## Each release resets the session with `resetQuery`; set it to "" behind
  ## PgBouncer in transaction mode or RDS Proxy (see `PoolConfig.resetQuery`).
  ## Set `pipelined` to true to enable implicit query batching for `pool.exec`/`pool.query`.
  ## When the maintenance loop fails to open a connection, subsequent retries
  ## use exponential backoff starting at `connectBackoffInitial`, doubling up to
  ## `connectBackoffMax`. Set `connectBackoffInitial = ZeroDuration` to disable
  ## backoff and fall back to fixed-interval retries. A refusal (see
  ## `connectRefusal`) skips the ramp to `connectBackoffMax` and replenishes one
  ## connection at a time, but a waiter still gets a dial: one refused fails
  ## the waiters no borrower can serve with `PgPoolError(pekRefused)`.
  ## Set `afterConnect` to run setup on each connection the pool opens.
  ##
  ## Raises `ValueError` if parameters are invalid.
  let cfg = PoolConfig(
    connConfig: connConfig,
    minSize: minSize,
    maxSize: maxSize,
    idleTimeout: idleTimeout,
    maxLifetime: maxLifetime,
    maintenanceInterval: maintenanceInterval,
    healthCheckTimeout: healthCheckTimeout,
    tlsHealthCheckTimeout: tlsHealthCheckTimeout,
    pingTimeout: pingTimeout,
    acquireTimeout: acquireTimeout,
    maxWaiters: maxWaiters,
    resetQuery: resetQuery,
    resetQueryTimeout: resetQueryTimeout,
    pipelined: pipelined,
    maxPipelineSize: maxPipelineSize,
    connectBackoffInitial: connectBackoffInitial,
    connectBackoffMax: connectBackoffMax,
    afterConnect: afterConnect,
  )
  validatePoolConfig(cfg)
  cfg

proc poolConfig*(pool: PgPool): PoolConfig =
  ## The configuration in effect, as a copy: editing it does not reconfigure
  ## the pool. A zero `maintenanceInterval` reads back as the 30 s default.
  pool.config

proc idleCount*(pool: PgPool): int =
  ## Number of idle connections currently in the pool.
  pool.idle.len

proc activeCount*(pool: PgPool): int =
  ## Number of slots in use outside the idle set: connections checked out,
  ## plus slots held by an `acquire` still running (granted, dialing or
  ## checking a connection; under asyncdispatch, even after a caller's `wait()`
  ## gave up on it), by a `minSize` replenish dial, and by the maintenance
  ## sweep while it pings an idle connection. Not a count of borrowers: it can
  ## be nonzero with none.
  pool.active

proc size*(pool: PgPool): int =
  ## Number of slots counted against `maxSize`: `idleCount() + activeCount()`.
  ## Connections the pool is closing, and under asyncdispatch a dial an
  ## acquire timed out on, hold no slot and are not counted.
  pool.idle.len + pool.active

proc pendingAcquires*(pool: PgPool): int =
  ## Number of non-cancelled waiters queued for a connection.
  pool.waiterCount

proc isClosed*(pool: PgPool): bool =
  ## Whether the pool has been closed.
  pool.closed

proc metrics*(pool: PgPool): PoolMetrics =
  ## Cumulative pool metrics.
  pool.metrics

proc reportCloseError(
    pool: PgPool, conn: PgConnection, err: ref CatchableError
) {.raises: [].} =
  ## Route a swallowed pool-initiated close error to the tracer. The pool
  ## cannot propagate these errors to a caller (close runs from synchronous
  ## cleanup paths and fire-and-forget tasks), so tracing is the only signal
  ## operators have for leak detection. Never raises: a Defect out of the hook
  ## would replace the caller's own error.
  if pool.config.tracer != nil and pool.config.tracer.onPoolCloseError != nil:
    try:
      pool.config.tracer.onPoolCloseError(TracePoolCloseErrorData(conn: conn, err: err))
    except Defect:
      discard

proc tracedClose(pool: PgPool, conn: PgConnection, byUser: bool = false) {.async.} =
  ## Close `conn`, reporting any close error via `reportCloseError`.
  ##
  ## `byUser` says *why* the pool closes it, not whether a shutdown is running:
  ## only `pool.close()` tearing down its own idle connections is the
  ## application's close. Evictions and discards stay the pool's decision, so a
  ## holder of the handle still gets a `PgConnectionError` and reconnects.
  try:
    await conn.closeImpl(byUser)
  except CatchableError as e:
    pool.reportCloseError(conn, e)

proc pruneFinished(futs: var seq[Future[void]], pruneAt: var int) =
  ## Sweep finished futures out of `futs` once it reaches `pruneAt`, then set
  ## `pruneAt` to twice what is left: the adds since the last sweep pay for
  ## each walk, however many tasks stay in flight. Uses swap-remove
  ## (constant-time delete that reorders) since order among pending tasks is
  ## irrelevant.
  if futs.len < max(pruneAt, bgTaskPruneThreshold):
    return
  var n = futs.len
  var i = 0
  while i < n:
    if futs[i].finished:
      futs[i] = futs[n - 1]
      dec n
    else:
      inc i
  futs.setLen(n)
  pruneAt = 2 * n

proc closeUncounted(pool: PgPool, conn: PgConnection, byUser: bool = false) =
  ## `closeNoWait` without the `closeCount`: for a conn whose `afterConnect`
  ## failed, never counted in `createCount` either.
  proc doClose() {.async.} =
    await pool.tracedClose(conn, byUser)

  pool.pendingBackgroundTasks.pruneFinished(pool.bgTaskPruneAt)
  let fut = doClose()
  pool.pendingBackgroundTasks.add(fut)
  asyncSpawn fut

proc closeNoWait(pool: PgPool, conn: PgConnection, byUser: bool = false) =
  ## Schedule connection close without waiting. For use in non-async contexts
  ## (e.g. `release()` is synchronous). The spawned task is tracked in
  ## `pool.pendingBackgroundTasks` so `pool.close()` can await its completion
  ## for graceful shutdown. `byUser` as in `tracedClose`.
  ##
  ## Note on asyncdispatch: a close scheduled here may race with an inflight
  ## request future that the previous timeout could not cancel (see
  ## `invalidateOnTimeout`). That future will observe a closed fd and fail
  ## quietly — `tracedClose` catches the error and routes it to the
  ## `onPoolCloseError` tracer hook (nil when unconfigured). The connection
  ## is not reused either way.
  pool.metrics.closeCount.inc
  pool.closeUncounted(conn, byUser)

func canRestoreTimeZone(conn: PgConnection): bool =
  ## A server-default zone is RESET, a startup one SET back. With no zone
  ## reported at startup there is neither, and releaseCore discards the conn.
  conn.timeZoneFollowsServer or conn.connectTimeZone.len > 0

proc needsSessionReset(pool: PgPool, conn: PgConnection): bool =
  ## Whether `resetSession` has round trips to make: a usable connection not
  ## bound for discard, with a `resetQuery`, leaked locks or a moved `TimeZone`.
  conn.state == csReady and conn.txStatus == tsIdle and
    not (conn.timeZoneChanged and not conn.canRestoreTimeZone) and
    (pool.config.resetQuery.len > 0 or conn.sessionLockDirty or conn.timeZoneChanged)

proc runSessionReset(pool: PgPool, conn: PgConnection) {.async.} =
  ## The round trips of `resetSession`, raising what they raise.
  # The default query unlocks them in the same round trip.
  let queryUnlocks = pool.config.resetQuery == DefaultResetQuery
  if conn.sessionLockDirty:
    let t = pool.config.tracer
    if t != nil and t.onLeakedSessionLocks != nil:
      # Fire on the sticky flag rather than the counter so a raw acquire
      # released through the typed API — which decrements the counter for a
      # lock it never tracked — cannot silence the leak hook.
      t.onLeakedSessionLocks(
        TraceLeakedSessionLocksData(conn: conn, count: conn.heldSessionLocks)
      )
    if not queryUnlocks:
      discard await conn.simpleExec(
        "SELECT pg_catalog.pg_advisory_unlock_all()",
        timeout = pool.config.resetQueryTimeout,
      )
      conn.clearSessionLocks()
  if pool.config.resetQuery.len > 0:
    discard await conn.simpleExec(
      pool.config.resetQuery, timeout = pool.config.resetQueryTimeout
    )
    if queryUnlocks:
      conn.clearSessionLocks()
  if conn.timeZoneChanged and conn.canRestoreTimeZone:
    # The next borrower's DateTime params would shift by the new offset.
    if conn.timeZoneFollowsServer:
      # RESET, not SET: which zone it lands on is the server's call, so
      # re-read what it reports instead of pinning the connect zone.
      discard
        await conn.simpleExec("RESET TimeZone", timeout = pool.config.resetQueryTimeout)
      conn.noteConnectTimeZone(followsServer = true)
    else:
      # A SET, as behind PgBouncer RESET restores the server connection's
      # zone.
      discard await conn.simpleExec(
        "SET TimeZone TO " & quoteLiteral(conn.connectTimeZone),
        timeout = pool.config.resetQueryTimeout,
      )

proc abandonReset(conn: PgConnection) =
  ## Send an unfinished reset's conn to releaseCore's discard. Its leaked
  ## locks were reported as the reset began and the close drops them, so the
  ## release must not report them again.
  conn.markClosed()
  conn.clearSessionLocks()

proc resetSession*(pool: PgPool, conn: PgConnection) {.async.} =
  ## Reset session-affecting state on a connection before returning it to the
  ## pool. Releases any session-level advisory locks acquired through the
  ## typed API, runs the configured `resetQuery` (if any), then sets back a
  ## `TimeZone` changed since connect (with `TimeZone=DEFAULT`, `RESET`s it to
  ## the server's current one). On failure, closes the connection so that
  ## release() will discard it, and reports the error to the tracer's
  ## `onPoolCloseError`.
  ##
  ## Every release runs it already (`release` in the background), so calling
  ## it before one costs a second reset.
  ##
  ## Always safe to call: returns immediately when the connection is unusable
  ## (broken / mid-transaction), has nothing to clean up (no `resetQuery`,
  ## no advisory locks held, `TimeZone` unchanged), or is bound for discard
  ## (`TimeZone` moved, but the server reported none at connect to set back).
  ## Callers don't need to gate on the pool config.
  ##
  ## Swallows `CatchableError` (invoked from `finally`, so a raised reset
  ## error would mask the body's original exception) but re-raises
  ## `CancelledError` — chronos requires cancellation to propagate. A `Defect`
  ## is re-raised as `PgPoolError` (the Defect as `parent`) after marking
  ## `csClosed` (the reset did not complete). Callers must chain `release()`
  ## under `try/finally` to keep pool accounting balanced on cancel.
  if not pool.needsSessionReset(conn):
    return
  try:
    await pool.runSessionReset(conn)
  except CancelledError as e:
    # Split from the generic handler so cancellation propagates. Flip state
    # synchronously so the subsequent release() routes to releaseCore's discard
    # path. The actual socket close is performed by releaseCore's closeNoWait;
    # calling it here as well would double-count metrics.
    conn.abandonReset()
    raise e
  except CatchableError as e:
    # Defer close to releaseCore's closeNoWait to avoid double-counting metrics.
    conn.abandonReset()
    pool.reportCloseError(conn, e)
  except Defect as d:
    # Incomplete reset: mark csClosed so the conn is discarded, then re-raise
    # wrapped (a raw Defect cannot cross a chronos async boundary).
    conn.abandonReset()
    raise newPoolError(pekDefectWrapped, d.msg, d)

proc computeConnectBackoff(initial, maxDelay: Duration, failures: int): Duration =
  ## Exponential backoff for repeated connect failures: returns
  ## `initial * 2^(failures-1)` capped at `maxDelay`. Returns `ZeroDuration`
  ## when backoff is disabled (`initial == ZeroDuration`) or `failures <= 0`.
  if failures <= 0 or initial == ZeroDuration:
    return ZeroDuration
  result = initial
  for _ in 1 ..< failures:
    # `2 * result >= maxDelay`, without the doubling overflowing on a huge
    # `maxDelay`.
    if result >= maxDelay - result:
      return maxDelay
    result = result + result
  if result > maxDelay:
    result = maxDelay

proc isAbandoned(waiter: Waiter): bool =
  ## True when the pool must not hand a connection (or a failure) to `waiter`.
  ##
  ## `cancelled` is the struct flag `settleAbandonedWaiter` sets once a
  ## timeout/external-cancel has been observed. `fut.finished()` additionally
  ## covers the window *before* that flag is set: under chronos `wait()` cancels
  ## the inner future synchronously on timeout/cancel, so the waiter sits in
  ## `pool.waiters` with `cancelled == false` but an already-finished (cancelled)
  ## future. `complete()`/`fail()` on such a future is a silent no-op, so a
  ## handoff that trusted only the flag would mark the conn borrowed, claim a
  ## delivery that never happened (leaking the conn and skipping the `active`
  ## accounting), and let the later `settleAbandonedWaiter` fall through to a
  ## second `waiterCount.dec`. Under asyncdispatch `wait()` never touches the
  ## inner future, so a still-pending waiter stays deliverable and only the flag
  ## marks abandonment.
  waiter.cancelled or waiter.fut.finished()

proc tryHandoffToWaiter(pool: PgPool, conn: PgConnection): bool =
  ## Hand `conn` to the next live (non-abandoned) waiter, if any. Returns true on
  ## delivery; the caller is responsible for accounting `pool.active` since
  ## the connection is now owned by the waiter.
  while pool.waiters.len > 0:
    let waiter = pool.waiters.popFirst()
    if waiter.isAbandoned:
      continue
    pool.waiterCount.dec
    conn.borrowed = true
    waiter.fut.complete(conn)
    return true
  return false

proc scheduleConnectRetry(pool: PgPool, delay: Duration) =
  ## Set the earliest moment a connect may be attempted again. A zero delay
  ## clears the deadline, so a pool with backoff disabled falls back to the
  ## maintenance interval.
  pool.nextConnectRetryAt = Moment.now().deadlineAfter(delay)

proc connectRetryDelay(pool: PgPool): Duration =
  ## The wait after `consecutiveConnectFailures` failed connects.
  if pool.lastRefusal == nil:
    computeConnectBackoff(
      pool.config.connectBackoffInitial, pool.config.connectBackoffMax,
      pool.consecutiveConnectFailures,
    )
  elif pool.config.connectBackoffInitial == ZeroDuration:
    ZeroDuration
  else:
    # Only a server-side change lets the next attempt through: skip the ramp.
    pool.config.connectBackoffMax

type ConnectFailure = enum
  cfFailed ## May clear on its own; backed off.
  cfRefused ## The server refused the session; recorded in `lastRefusal`.
  cfConfigFault ## The config can never connect; recorded in `configFault`.

type AfterConnectFailure = object of CatchableError
  ## `afterConnect` failed; `parent` is what it raised.

func connectFailureOf(err: ref CatchableError): ConnectFailure =
  if err of AfterConnectFailure:
    # The hook's error says nothing of the config or the server's answer.
    cfFailed
  elif err of PgConfigError:
    cfConfigFault
  elif isLastingRefusal(err):
    cfRefused
  else:
    cfFailed

proc noteConnectFailure(
    pool: PgPool, err: ref CatchableError, backOff = true
): ConnectFailure =
  ## Record one failed connect and schedule the next attempt. `backOff = false`
  ## leaves the schedule alone for a `cfFailed`: an `acquire`'s caller gets the
  ## error itself, and the next `acquire` dials regardless.
  result = connectFailureOf(err)
  pool.metrics.connectFailureCount.inc
  case result
  of cfConfigFault:
    if pool.configFault == nil:
      pool.configFault = (ref PgConfigError)(err)
    return
  of cfRefused:
    pool.metrics.refusalCount.inc
    pool.lastRefusal = err
  of cfFailed:
    if not backOff:
      return
  pool.consecutiveConnectFailures.inc
  pool.scheduleConnectRetry(pool.connectRetryDelay())

proc noteConnected(pool: PgPool) =
  ## A connect succeeded: whatever failed the earlier ones has cleared.
  pool.consecutiveConnectFailures = 0
  pool.lastRefusal = nil

proc configFaultError(pool: PgPool): ref PgPoolError =
  newPoolError(
    pekConfigFault, "Pool connect failed: " & pool.configFault.msg, pool.configFault
  )

proc refusedError(cause: ref CatchableError): ref PgPoolError =
  newPoolError(pekRefused, "Pool connect refused: " & cause.msg, cause)

proc connectRefusal*(pool: PgPool): ref CatchableError =
  ## The latest refusal a connect reported (a wrong password, a missing
  ## database) since one last succeeded, or nil. It is how a pool held below
  ## `minSize` by a refusal surfaces. A failure of another kind, a config fault
  ## and a close leave it; the next successful connect clears it: an
  ## `acquire`'s, or the maintenance loop's every `connectBackoffMax` while the
  ## pool is below `minSize`. The loop dials only while below `minSize` (a
  ## waiter dials into its slot as an `acquire`), so a pool already at
  ## `minSize` keeps it longer. A config fault itself is not recorded here; it
  ## surfaces as `pekConfigFault`.
  pool.lastRefusal

proc failStrandedWaiters(pool: PgPool, refusal: ref CatchableError = nil) =
  ## Fail every live waiter once nothing but a doomed dial could serve one: no
  ## borrower to release, no idle connection and no connect in flight. Doomed
  ## by a config fault, or by `refusal`, the answer to a dial just made: an
  ## older refusal gets the waiters a dial of their own instead.
  if pool.active > 0 or pool.idle.len > 0:
    return
  if pool.configFault == nil and refusal == nil:
    return
  while pool.waiters.len > 0:
    let waiter = pool.waiters.popFirst()
    if not waiter.isAbandoned:
      # Per waiter, not a reset to 0: an abandoned waiter not yet settled is
      # still counted, and its settle does that decrement.
      pool.waiterCount.dec
      # One error each: every waiter that raises it rewrites its trace.
      waiter.fut.fail(
        if pool.configFault != nil:
          pool.configFaultError()
        else:
          refusedError(refusal)
      )

proc canAttemptConnect(pool: PgPool): bool =
  ## Whether a new connection may be opened right now. False for good once a
  ## config fault is recorded; otherwise respects the backoff window driven by
  ## `consecutiveConnectFailures` / `nextConnectRetryAt`.
  if pool.configFault != nil:
    return false
  pool.consecutiveConnectFailures == 0 or Moment.now() >= pool.nextConnectRetryAt

proc fallbackTimeout(pool: PgPool): Duration =
  ## Bound for a wait that no acquire budget and no user timeout bounds, so a
  ## stall cannot hold the maintenance loop, or `close()`'s wait for it, open
  ## indefinitely. A zero `maintenanceInterval` would read as no timeout: floor
  ## it so the bound holds.
  max(milliseconds(1), pool.config.maintenanceInterval)

proc boundedConnConfig(pool: PgPool): ConnConfig =
  ## `connConfig` for a dial no acquire budget bounds: an unset
  ## `connectTimeout` falls back to `fallbackTimeout`.
  result = pool.config.connConfig
  if result.connectTimeout == ZeroDuration:
    result.connectTimeout = pool.fallbackTimeout()

func hookError(err: ref CatchableError): ref CatchableError =
  ## What `afterConnect` raised, for an `AfterConnectFailure`; else `err`.
  if err of AfterConnectFailure:
    (ref CatchableError)(err.parent)
  else:
    err

proc runAfterConnect(
    pool: PgPool, conn: PgConnection, hook: AfterConnectHook
) {.async.} =
  ## `hook`, then the reset a release makes, so the first borrower gets the
  ## session every later one does.
  await hook(conn)
  if conn.state != csReady:
    raise newException(PgStateError, "afterConnect left the connection not ready")
  if conn.txStatus != tsIdle:
    raise newException(PgStateError, "afterConnect left a transaction open")
  if conn.timeZoneChanged:
    # Otherwise the reset would set the startup zone back over the hook's.
    conn.noteConnectTimeZone(followsServer = false)
  if pool.needsSessionReset(conn):
    try:
      await pool.runSessionReset(conn)
    except CancelledError as e:
      raise e
    except CatchableError as e:
      raise (ref PgError)(
        msg: "session reset after afterConnect failed: " & e.msg, parent: e
      )
  conn.notePoolCallbacks()

proc dialConn(
    pool: PgPool, cfg: ConnConfig, hookTimeout = ZeroDuration, sharedWithConnect = false
): Future[PgConnection] {.async.} =
  ## `connect`, then `afterConnect` and a session reset on the new conn. A
  ## failure of either closes the conn and raises `AfterConnectFailure`.
  ## `hookTimeout` (zero for none) bounds the hook and reset alone, or with
  ## `sharedWithConnect` the connect too.
  let start = Moment.now()
  let conn = await connect(cfg)
  # The server took the session, whatever the hook makes of it.
  pool.lastRefusal = nil
  let hook = pool.config.afterConnect
  if hook == nil:
    # What `connect` left is what each release restores.
    conn.notePoolCallbacks()
    return conn
  var err: ref CatchableError
  try:
    if hookTimeout > ZeroDuration:
      var left = hookTimeout
      if sharedWithConnect:
        left = left - (Moment.now() - start)
      if left <= ZeroDuration:
        raise newException(AsyncTimeoutError, "connect left afterConnect no time")
      # On asyncdispatch the hook runs on past the timeout; the close below
      # fails its pending I/O.
      await pool.runAfterConnect(conn, hook).wait(left)
    else:
      await pool.runAfterConnect(conn, hook)
  except CancelledError as e:
    pool.closeUncounted(conn)
    raise e
  except CatchableError as e:
    err = e
  except Defect as d:
    # Wrapped: a raw Defect cannot cross a chronos async boundary.
    err = newPoolError(pekDefectWrapped, d.msg, d)
  if err != nil:
    # A request still in flight (asyncdispatch's `wait` leaves a timed-out hook
    # running) is dropped as a cancelled one is: a CancelRequest for the
    # backend, and no Terminate written into the request.
    conn.invalidateOnCancel(releaseTransport = false)
    pool.closeUncounted(conn)
    raise newException(AfterConnectFailure, "afterConnect failed: " & err.msg, err)
  return conn

proc hasCapacity(pool: PgPool, dial = true): bool =
  ## Whether a slot is free: an idle conn, or, when `dial` and no config fault
  ## forbid it, room to dial under `maxSize`.
  pool.idle.len > 0 or
    (dial and pool.configFault == nil and pool.active < pool.config.maxSize)

proc hasFreeSlot(pool: PgPool): bool =
  ## Whether an `acquire` would take a slot now instead of queueing: no live
  ## waiter ahead of it, and a slot free.
  pool.waiterCount == 0 and pool.hasCapacity()

proc grantSlots(pool: PgPool, dial = true) =
  ## Hand free capacity to queued waiters, head first. A waiter gets an idle
  ## conn with its slot, or, when `dial` and no config fault forbid it, an
  ## empty slot under `maxSize`. Either way it checks the conn or dials itself,
  ## within its own budget, like an `acquire` on the fast path.
  if pool.closed:
    return
  while pool.waiters.len > 0 and pool.hasCapacity(dial):
    let waiter = pool.waiters.popFirst()
    if waiter.isAbandoned:
      continue
    if pool.idle.len > 0:
      waiter.grant = pool.idle.popFirst()
    else:
      pool.dialsInFlight.inc
    pool.waiterCount.dec
    pool.active.inc
    waiter.fut.complete(nil)

proc releaseSlot(pool: PgPool, refusal: ref CatchableError = nil) =
  ## Give up a slot that got its holder no conn, and pass the freed capacity
  ## on to queued waiters head-first: parked idle conns drain first, then one
  ## empty slot. `refusal`:
  ## the holder's dial was just refused, so no waiter gets an empty slot to
  ## repeat it; with nothing else to serve them, they fail with it.
  if pool.active > 0:
    pool.active.dec
  pool.grantSlots(dial = refusal == nil)
  pool.failStrandedWaiters(refusal)

proc settleReplenishConnect(pool: PgPool, conn: PgConnection) =
  ## Settle a fresh replenishment connection: the pre-reserved `pool.active`
  ## slot is consumed on waiter handoff, released on park or close. Parked, it
  ## is stamped now, not at the sweep's start: the sweep's pings and the dial
  ## itself may have taken a while.
  conn.ownerPool = pool
  pool.metrics.createCount.inc
  pool.noteConnected()
  # The pool may have closed while awaiting connect — close instead of
  # parking. closeNoWait (not `await`) so a pending cancellation can't
  # interrupt the close.
  if pool.closed:
    pool.closeNoWait(conn)
    pool.active.dec
  elif pool.tryHandoffToWaiter(conn):
    discard # reservation stays consumed: the conn is now the waiter's
  else:
    pool.active.dec
    pool.idle.addLast(PooledConn(conn: conn, lastUsedAt: Moment.now()))

proc isExpired(pool: PgPool, conn: PgConnection, at: Moment): bool =
  ## Whether `conn` is past `maxLifetime` at `at`.
  pool.config.maxLifetime > ZeroDuration and
    at - conn.createdAt > pool.config.maxLifetime

proc isIdleExpired(pool: PgPool, pc: PooledConn, at: Moment): bool =
  ## Whether `pc` has sat idle past `idleTimeout` at `at`.
  pool.config.idleTimeout > ZeroDuration and at - pc.lastUsedAt > pool.config.idleTimeout

proc parkedPingTimeout(pool: PgPool): Duration =
  ## `pingTimeout` for a ping no acquire budget bounds: unset, it falls back to
  ## `fallbackTimeout`.
  if pool.config.pingTimeout > ZeroDuration:
    pool.config.pingTimeout
  else:
    pool.fallbackTimeout()

proc maintenanceLoop(pool: PgPool) {.async.} =
  while not pool.closed:
    await sleepAsync(pool.config.maintenanceInterval)
    if pool.closed:
      break

    # closeNoWait keeps both passes yield-free: a yield here would leave
    # healthy entries popped but uncounted, so concurrent acquires could
    # overshoot maxSize opening replacements.
    var survivors: seq[PooledConn]
    var toPing: seq[PooledConn]
    let now = Moment.now()

    while pool.idle.len > 0:
      let pc = pool.idle.popFirst()

      # Always close broken, in-transaction or max-lifetime-exceeded
      # connections (acquire rejects them anyway).
      if pc.conn.state != csReady or pc.conn.txStatus != tsIdle or
          pool.isExpired(pc.conn, now):
        pool.closeNoWait(pc.conn)
        continue

      # A peer's close leaves `state` at csReady until a read sees it, so
      # without the probe a dead conn would count toward minSize until an
      # acquire.
      case pc.conn.idleProbe()
      of ipDead:
        pool.closeNoWait(pc.conn)
      of ipActivity:
        toPing.add(pc)
      of ipQuiet:
        survivors.add(pc)

    # Idle timeout respects minSize, counting only the conns sure to stay: one
    # closed above or awaiting its ping would leave the pool short.
    var total = survivors.len + pool.active
    for pc in survivors:
      if pool.isIdleExpired(pc, now) and total > pool.config.minSize:
        pool.closeNoWait(pc.conn)
        total.dec
      else:
        pool.idle.addLast(pc)

    # Reserved like a replenish connect, so acquires cannot overshoot maxSize
    # while the pings run.
    pool.active.inc(toPing.len)

    # Ahead of the backoff gate below: the backoff paces the replenish only, so
    # a waiter still gets an empty slot to dial into, and a config fault fails
    # the waiters instead.
    pool.grantSlots()
    pool.failStrandedWaiters()

    if toPing.len > 0:
      var pingFuts: seq[Future[void]]
      let pingTimeout = pool.parkedPingTimeout()
      for pc in toPing:
        pingFuts.add(pc.conn.ping(pingTimeout))
      try:
        await allFuturesCancelling(pingFuts)
      except CancelledError as e:
        # close() cancels us mid-ping, leaving the pings' conns mid-protocol.
        for pc in toPing:
          pool.closeNoWait(pc.conn)
          pool.active.dec
        raise e
      # Failed and expired conns close first, so the idle timeout below counts
      # only the conns that stay, but their slots go to waiters last: granted
      # first, a waiter dials while a live conn past idleTimeout closes.
      let settledAt = Moment.now()
      var live: seq[PooledConn]
      for i, pc in toPing:
        if pingFuts[i].completed() and not pool.closed and
            not pool.isExpired(pc.conn, settledAt):
          live.add(pc)
        else:
          pool.closeNoWait(pc.conn)
          pool.active.dec
      for pc in live:
        if pool.tryHandoffToWaiter(pc.conn):
          continue # reservation stays consumed: the conn is now the waiter's
        pool.active.dec
        # The idle-timeout pass above skipped it, and a conn that keeps getting
        # NOTIFYs is pinged every sweep instead, never timed out.
        if pool.isIdleExpired(pc, settledAt) and
            pool.idle.len + pool.active >= pool.config.minSize:
          pool.closeNoWait(pc.conn)
        else:
          # `lastUsedAt` kept: the ping was the pool's, not a borrow.
          pool.idle.addLast(pc)
      pool.grantSlots()
      pool.failStrandedWaiters()

    # Skip the replenish phase for good after a config fault (see
    # `configFault`), and while we are inside a backoff window from a recent
    # failure. Idle pruning above still runs every interval — only the connect
    # attempts are throttled, so a backed-off pool keeps closing dead
    # idle/expired connections normally.
    if not pool.canAttemptConnect():
      continue

    # Replenish to minSize (best-effort). Open all needed connections
    # concurrently via `allFuturesCancelling` so they complete in the time of
    # the slowest one rather than sequentially, and a close() that cancels us
    # stops them too. A failure in one connect does not prevent the others
    # from completing.
    let currentTotal = pool.idle.len + pool.active
    var needed = max(0, pool.config.minSize - currentTotal)
    if pool.lastRefusal != nil:
      # One dial to see whether the server still refuses, not one per slot; an
      # acquire's dial under way is that one.
      needed = min(needed, 1)
      if pool.dialsInFlight > 0:
        needed = 0
    if needed > 0:
      if pool.closed:
        break
      # Reserve the in-flight capacity up front: uncounted replenish connects
      # would let concurrent acquires overshoot maxSize once these park.
      pool.active.inc(needed)
      var connectFuts: seq[Future[PgConnection]]
      let connCfg = pool.boundedConnConfig()
      for i in 0 ..< needed:
        connectFuts.add(pool.dialConn(connCfg, pool.fallbackTimeout()))
      var cancelled: ref CancelledError
      try:
        await allFuturesCancelling(connectFuts)
      except CancelledError as e:
        # close() cancels us mid-connect, and the connects with us, so none
        # lands unowned: its connects settle as an uncut round's do, then it ends.
        cancelled = e
      # Successes first: they clear what earlier rounds recorded, while this
      # round's transient failures still back off.
      var connected = false
      for f in connectFuts:
        if f.completed():
          connected = true
          pool.settleReplenishConnect(f.read())
      var refusal: ref CatchableError
      for f in connectFuts:
        if not f.completed():
          pool.active.dec
          # The connects close() cut short are no failures of their own.
          if cancelled == nil or f.failed():
            # Same downcast as `newPool`: `connect` only raises `CatchableError`.
            let e = cast[ref CatchableError](f.error)
            if e of AfterConnectFailure:
              # Its connect went through: only the hook failed.
              connected = true
            if pool.noteConnectFailure(e) == cfRefused:
              refusal = e
      if connected and refusal != nil:
        # A dial of the same round went through: the server takes this config.
        pool.lastRefusal = nil
        refusal = nil
        pool.scheduleConnectRetry(pool.connectRetryDelay())
      if cancelled != nil:
        # close() fails the waiters itself, with the error its contract names.
        raise cancelled
      # The failed dials' slots go to waiters queued behind the reservation,
      # or they idle until the next sweep.
      pool.grantSlots(dial = refusal == nil)
      pool.failStrandedWaiters(refusal)

proc newPool*(config: PoolConfig): Future[PgPool] {.async.} =
  ## Create a new connection pool and establish `minSize` initial connections.
  ## Raises if any initial connection fails (all opened connections are closed on error).
  ## Cancelled (chronos), it stops the dials under way and closes the ones that came up.
  ## asyncdispatch cannot cancel it: a `wait` that gives up leaves it running, and
  ## the pool it returns is for that `wait`'s `onOrphan` to close.
  ## Raises `ValueError` if `config` is invalid; re-checked here so a directly
  ## constructed `PoolConfig` cannot bypass `initPoolConfig`'s validation.
  validatePoolConfig(config)
  var cfg = config
  if cfg.maintenanceInterval == ZeroDuration:
    cfg.maintenanceInterval = seconds(30)

  var pool = PgPool(
    config: cfg,
    idle: initDeque[PooledConn](),
    active: 0,
    waiters: initDeque[Waiter](),
    waiterCount: 0,
    closed: false,
    pendingOps: initDeque[PendingPoolOp](),
    dispatchScheduled: false,
  )

  var connectFuts: seq[Future[PgConnection]]
  try:
    # Open all `minSize` connections concurrently. `allFuturesCancelling`
    # waits for every connect to settle (success or failure) without
    # short-circuiting, so a failure in one does not abandon the others
    # mid-handshake — the server observes a clean Terminate for each socket
    # that did come up — and cancelled, it stops them, so none lands unowned.
    # The first failure (if any) is raised so the except branch closes the
    # ones that succeeded; they are parked only when all did.
    for i in 0 ..< cfg.minSize:
      connectFuts.add(pool.dialConn(cfg.connConfig))
    await allFuturesCancelling(connectFuts)
    for f in connectFuts:
      if not f.completed():
        # `dialConn` only raises `CatchableError`, so the stored exception is
        # always safe to downcast from `ref Exception` (asyncdispatch) /
        # `ref CatchableError` (chronos) to the typed `ref CatchableError`.
        let e = cast[ref CatchableError](f.error)
        if e of AfterConnectFailure:
          # Wrapped as `acquire` does, so `retryAdvice` never reads the hook's
          # error as the server's answer.
          raise newPoolError(
            pekAfterConnectFailed, "Pool afterConnect failed", hookError(e)
          )
        raise e
    for f in connectFuts:
      let conn = f.read()
      conn.ownerPool = pool
      pool.metrics.createCount.inc
      # Stamped after the dials, as a replenished conn is.
      pool.idle.addLast(PooledConn(conn: conn, lastUsedAt: Moment.now()))
  except CatchableError as e:
    var closeFuts: seq[Future[void]]
    for f in connectFuts:
      if f.completed():
        closeFuts.add(pool.tracedClose(f.read()))
    # The closes of conns whose `afterConnect` failed: no `close()` drains them.
    closeFuts.add(pool.pendingBackgroundTasks)
    await noCancel allFutures(closeFuts)
    raise e

  # An unbounded interval never runs the loop, and chronos' `sleepAsync`
  # overflows on one.
  if not pool.config.maintenanceInterval.isUnbounded:
    pool.maintenanceTask = maintenanceLoop(pool)
  return pool

proc releaseCore(
    pool: PgPool, conn: PgConnection
): tuple[wasClosed, handedToWaiter: bool] =
  ## Core release logic shared by the traced and non-traced paths of
  ## `releaseImpl`. Returns flags describing the disposition of `conn` so
  ## the caller can report them to the tracer.
  # Only a healthy borrow the *application* hands back counts as its own
  # `pool.close()`; a discard, an expiry or an internal release stays a
  # `PgConnectionError`.
  let discarded =
    conn.state != csReady or conn.txStatus != tsIdle or conn.sessionLockDirty or
    conn.timeZoneChanged
  let now = Moment.now()
  # Judged here, not only on the idle path: a released conn goes straight to
  # the head waiter and never reaches `idle`, so under a queue that never
  # drains an expired conn would stay in use indefinitely.
  if pool.closed or discarded or pool.isExpired(conn, now):
    # The freed slot goes to the head waiter, which dials into it.
    pool.releaseSlot()
    pool.closeNoWait(
      conn, byUser = conn.borrowedByUser and pool.closed and not discarded
    )
    return (true, false)
  # Before any handoff: the next borrower must not reach the last one's
  # callbacks.
  conn.restoreClientSession()
  # FIFO handoff: serve the head waiter directly with the released conn.
  # `active` is intentionally not decremented — the conn is still in use, just
  # by a different borrower.
  if pool.tryHandoffToWaiter(conn):
    return (false, true)
  # Only on the idle path: a waiter uses the conn at once and would regrow it.
  conn.trimRecvBuf()
  if pool.active > 0:
    pool.active.dec
  pool.idle.addLast(PooledConn(conn: conn, lastUsedAt: now))
  return (false, false)

proc finishRelease(pool: PgPool, conn: PgConnection, traceCtx: TraceContext) =
  ## `releaseCore`, then the tracer's `onPoolReleaseEnd`.
  let (wasClosed, handedToWaiter) = pool.releaseCore(conn)
  let tracer = pool.config.tracer
  if tracer != nil and tracer.onPoolReleaseEnd != nil:
    try:
      tracer.onPoolReleaseEnd(
        traceCtx,
        TracePoolReleaseEndData(wasClosed: wasClosed, handedToWaiter: handedToWaiter),
      )
    except CatchableError:
      discard
    except Defect:
      discard

proc resetThenFinishRelease(pool: PgPool, conn: PgConnection, traceCtx: TraceContext) =
  ## `resetSession` in the background, then `finishRelease`; the slot stays in
  ## use meanwhile. Tracked in `pendingResets` for `pool.close()`.
  proc run() {.async.} =
    try:
      await pool.resetSession(conn)
    except CancelledError:
      # `pool.close()` cut it short; the conn is marked closed.
      discard
    except CatchableError as e:
      # A Defect, wrapped; the conn is marked closed.
      pool.reportCloseError(conn, e)
    finally:
      pool.finishRelease(conn, traceCtx)

  pool.pendingResets.pruneFinished(pool.resetPruneAt)
  let fut = run()
  pool.pendingResets.add(fut)
  asyncSpawn fut

proc releaseImpl(pool: PgPool, conn: PgConnection, resetFirst: bool) =
  ## Implementation of `release(conn)`; called once the owning pool is known.
  ## With `resetFirst`, a connection `resetSession` has work for is reset in
  ## the background first (`resetThenFinishRelease`); a caller that never
  ## lent it out passes false.
  ## `conn.borrowedByUser` decides whether a close during shutdown counts as the
  ## application's (see `releaseCore`), so no call site can get it wrong.
  ## Returns the connection to the pool. If the connection is broken, in a
  ## transaction, or past `maxLifetime`, it is closed instead. If waiters are
  ## queued, the connection is handed directly to the next waiter.
  ##
  ## Discard criteria (`conn.state != csReady`):
  ## - A timed-out request reaches us via `invalidateOnTimeout`, normally with
  ##   `state = csClosed`. Load-bearing under asyncdispatch: the inner future is
  ##   still alive and may write to the socket. It stays `csReady` only when the
  ##   wire had settled, which is exactly when reuse is safe.
  ## - Any listening/replication/COPY state is also not reusable.
  ## Transaction-in-progress (`txStatus != tsIdle`) is treated as failure
  ## to reset the session, so the connection is closed rather than leaking
  ## transaction state to the next borrower.
  ## Session-level advisory locks (`sessionLockDirty`) likewise force the
  ## connection to be discarded: the reset clears them, so anything reaching
  ## `releaseCore` still dirty has bypassed it (a reset that could not run)
  ## and must not return to the idle queue. A `TimeZone` changed since
  ## connect, or a conn past `maxLifetime`, is discarded the same way.
  ##
  ## Double-release guard: a connection that is not currently checked out
  ## (`borrowed == false`) has already been returned to the pool — or never
  ## came from this pool's `acquire`. Returning it again would register the
  ## same connection in `idle` a second time, so two future borrowers would
  ## receive it and corrupt each other's wire protocol. Such a release is a
  ## no-op, surfaced through the tracer's `onPoolDoubleRelease` so the
  ## borrow-site bug stays observable. Cleared here (the releaser no longer
  ## holds the connection); the FIFO handoff in `releaseCore` re-sets it for
  ## the waiter that takes over.
  ##
  ## Limitation: the flag only catches a double release of an already-idle
  ## connection. If the first release handed the connection to a queued
  ## waiter, `releaseCore` re-marks it `borrowed` for that waiter, so a
  ## back-to-back second release from the original caller passes this guard
  ## and can re-route the now-in-use connection. The raw `acquire` /
  ## `release(conn)` API cannot close this gap (it carries no per-borrow
  ## token); `PooledConnHandle` and the `with*` templates are the fully safe
  ## paths.
  let tracer = pool.config.tracer
  if not conn.borrowed:
    if tracer != nil and tracer.onPoolDoubleRelease != nil:
      try:
        tracer.onPoolDoubleRelease(TracePoolDoubleReleaseData(conn: conn))
      except CatchableError:
        discard
      except Defect:
        discard
    return
  conn.borrowed = false
  let resetInBackground =
    resetFirst and not pool.closed and pool.needsSessionReset(conn) and
    not pool.isExpired(conn, Moment.now())
  # A background reset reports leaked locks itself.
  if conn.sessionLockDirty and not resetInBackground and tracer != nil and
      tracer.onLeakedSessionLocks != nil:
    # Fire on the sticky flag rather than the counter so a raw acquire
    # released through the typed API — which decrements the counter for a
    # lock it never tracked — cannot silence the leak hook.
    # Tracer hooks are observation-only: a hook that raises must not abort
    # the release, or the pool accounting below is skipped and the slot leaks.
    try:
      tracer.onLeakedSessionLocks(
        TraceLeakedSessionLocksData(conn: conn, count: conn.heldSessionLocks)
      )
    except CatchableError:
      discard
    except Defect:
      discard
  var traceCtx: TraceContext
  if tracer != nil and tracer.onPoolReleaseStart != nil:
    try:
      traceCtx = tracer.onPoolReleaseStart(TracePoolReleaseStartData(conn: conn))
    except CatchableError:
      discard
    except Defect:
      discard
  if resetInBackground:
    # Before the reset: a NOTIFY or NOTICE it reads must not reach this
    # borrower's callbacks.
    conn.restoreClientSession()
    pool.resetThenFinishRelease(conn, traceCtx)
  else:
    pool.finishRelease(conn, traceCtx)

proc release*(conn: PgConnection) =
  ## Return a connection to its owning pool. If the connection is broken, in a
  ## transaction, or past `maxLifetime`, it is closed instead; if waiters are
  ## queued, it is handed directly to the next waiter.
  ##
  ## **Session reset in the background:** a connection with something to
  ## reset (`resetQuery`, typed-API advisory locks, a changed `TimeZone`) goes
  ## through `resetSession` first, without this call waiting for it. It keeps
  ## its slot until the reset ends: only then is it parked or handed to a
  ## waiter. `pool.close()` cuts the reset short and closes the connection
  ## (asyncdispatch, which cannot cancel it, waits for it). Callbacks the
  ## borrower set on it (`onNotice`, `onNotify`, ...), its channels and queued
  ## notifications are put back as `afterConnect` left them.
  ##
  ## The owning pool is tracked on `conn.ownerPool`, set automatically when
  ## the connection is acquired from a `PgPool` (including pools inside a
  ## `PgPoolCluster`). For standalone connections created with `connect`
  ## this field is `nil` and calling `release` raises `PgError` — use
  ## `conn.close()` instead.
  ##
  ## **Double-release:** releasing an already-idle connection is a no-op
  ## (tracer `onPoolDoubleRelease`), but after a FIFO handoff a second raw
  ## `release(conn)` can still re-route the waiter's connection — this API
  ## carries no per-borrow token. Prefer `PooledConnHandle` / `with*`.
  ##
  ## `withConnection`, `withReadConnection`, `withWriteConnection`,
  ## `withPipeline`, and `withTransaction` release automatically, the same
  ## way (`resetSessionAndRelease`); direct callers only need this when they
  ## manage `acquire`/`release` manually.
  if conn.ownerPool == nil:
    raise newException(
      PgError, "release() called on a standalone connection; use conn.close() instead"
    )
  PgPool(conn.ownerPool).releaseImpl(conn, resetFirst = true)

proc releaseReclaimed*(conn: PgConnection) =
  ## Internal (exported for `pg_pool_cluster`): return a connection the *pool*
  ## reclaimed — an acquire abandoned by a timeout whose late future still
  ## delivered one. The application never took delivery, so the borrow is
  ## demoted before the release and a close taken during shutdown stays a
  ## `PgConnectionError`.
  if conn == nil:
    # Canary: only a default-hook `wait` draining a late failure reads nil here.
    raise newException(PgError, "releaseReclaimed() called without a connection")
  if conn.ownerPool == nil:
    raise newException(PgError, "releaseReclaimed() called on a standalone connection")
  conn.borrowedByUser = false
  # Fresh from a dial or the idle set: nothing to reset.
  PgPool(conn.ownerPool).releaseImpl(conn, resetFirst = false)

proc release*(h: PooledConnHandle) =
  ## Return the borrowed connection to its pool. Idempotent — safe to call
  ## twice (e.g. once explicitly and once via `defer`).
  ##
  ## Resets the session in the background, as `release(conn)` does.
  if not h.released and h.conn != nil:
    h.released = true
    h.conn.release()

proc resetSessionAndRelease*(pool: PgPool, conn: PgConnection) {.async.} =
  ## `release(conn)` as a future, which the `with*` macros and the pool's query
  ## procs end a borrow with: the reset runs in the background, so the caller
  ## gets the body's outcome without a round trip, and a cancel or deadline
  ## landing after the body cannot fail an operation that succeeded.
  ##
  ## Correct for both application-held and pool-internal borrows.
  conn.release()

proc settleAbandonedWaiter(pool: PgPool, waiter: Waiter) =
  ## Clean up a waiter whose acquire is being abandoned via timeout or external
  ## cancellation.
  ##
  ## Skip the decrement when the pool already settled this waiter — a handoff
  ## or a slot grant (`completed()`), or a `failStrandedWaiters`/`close`
  ## (`failed()`) already decremented `waiterCount`, and a second decrement
  ## would drive it negative, permanently disabling the FIFO fast-path guard
  ## and the `maxWaiters` bound.
  ## Such a settle can still race with this cleanup: under asyncdispatch `wait()`
  ## can't cancel its inner future, so `withTimeout` may surface AsyncTimeoutError
  ## on the same tick the future already completed *or* failed.
  ##
  ## The `else` branch decrements (and marks the waiter cancelled so a later
  ## handoff/release skips this still-queued entry). It covers a still-pending
  ## future under asyncdispatch *and* a chronos `wait()` that already *cancelled*
  ## the inner future: in the chronos case the handoff side skips finished
  ## futures (see `isAbandoned`), so it never decremented for this waiter, leaving
  ## the decrement to us. Only a completed future carries a connection to hand
  ## back (race-free: no preemption between `completed()` and `read()`).
  ##
  ## Guard the decrement with `waiterCount > 0`: `close()` resets the counter to
  ## 0 after failing waiters, and a chronos waiter whose inner future was already
  ## cancelled before close() ran may still reach this cleanup afterwards.
  if waiter.fut.completed():
    let conn = waiter.fut.read()
    if conn != nil:
      # Not `release()`: the pool is returning its own handoff, not the
      # application giving the connection back.
      conn.releaseReclaimed()
    else:
      # A granted slot: put its unchecked conn back where it came from, and
      # pass the slot on.
      if waiter.grant.conn == nil:
        pool.dialsInFlight.dec
      elif pool.closed:
        pool.closeNoWait(waiter.grant.conn)
      else:
        # Taken from the front, so returned to the front to keep FIFO order.
        pool.idle.addFirst(waiter.grant)
      pool.releaseSlot()
  elif waiter.fut.failed():
    discard # failStrandedWaiters/close already decremented; no conn was delivered
  else:
    waiter.cancelled = true
    if pool.waiterCount > 0:
      pool.waiterCount.dec

type AcquireResult = tuple[conn: PgConnection, wasCreated: bool]

proc acquireImpl(pool: PgPool, queue = true): Future[AcquireResult] {.async.} =
  ## `queue = false` fails wherever the acquire would queue, as under
  ## `maxWaiters = 0`.
  if pool.closed:
    raise newPoolError(pekClosed, "Pool is closed")

  let acquireStart = Moment.now()

  # `acquireTimeout` is a deadline for the whole acquire: idle health-check
  # pings, a caller-driven connect, and the final waiter wait all draw from
  # this one budget. Without it, acquire latency could reach
  # pingTimeout*N + connectTimeout + acquireTimeout. One that `isUnbounded`
  # is no timeout, as zero is.
  let hasDeadline =
    pool.config.acquireTimeout > ZeroDuration and
    not pool.config.acquireTimeout.isUnbounded
  let deadline = acquireStart.deadlineAfter(pool.config.acquireTimeout)
    # only meaningful when hasDeadline

  template remainingBudget(): Duration =
    deadline - Moment.now()

  template raiseAcquireTimeout() =
    pool.metrics.timeoutCount.inc
    raise newPoolError(pekAcquireTimeout, "Pool acquire timeout")

  template raisePoolClosed() =
    raise newPoolError(pekClosed, "Pool is closed")

  template recordAcquire() =
    pool.metrics.acquireCount.inc
    pool.metrics.acquireDuration =
      pool.metrics.acquireDuration + (Moment.now() - acquireStart)

  # FIFO fairness: skip the fast path when waiters are already queued,
  # otherwise a fresh caller would jump the queue. Cancelled waiters don't
  # count (they're swept lazily by release/handoff), so the `waiterCount`
  # field — which tracks only live waiters — is the guard. It is checked once:
  # a waiter that queues during a ping below arrived after this caller, which
  # keeps its slot across the conns it discards.
  #
  # The caller takes a slot first, from free capacity or as a waiter's grant,
  # and holds it across every ping and dial below; an idle conn always leaves
  # room for it under `maxSize`. An exit that gets it no conn passes the slot
  # on to the next waiter (`releaseSlot`).
  var queued = not pool.hasFreeSlot()
  while true:
    var candidate: PooledConn
    if not queued:
      pool.active.inc
    else:
      # Either max connections are reached or waiters are queued ahead of us;
      # queue up for a released conn or a slot.
      if pool.configFault != nil and pool.active == 0 and pool.idle.len == 0:
        # No borrower will release and no connect can succeed (see
        # `configFault`): fail now instead of waiting out the acquire budget.
        raise pool.configFaultError()
      if not queue:
        raise newPoolError(pekQueueFull, "Pool acquire would queue")
      if pool.config.maxWaiters >= 0 and pool.waiterCount >= pool.config.maxWaiters:
        raise newPoolError(
          pekQueueFull,
          "Pool acquire queue full (maxWaiters=" & $pool.config.maxWaiters & ")",
        )
      # Compute the remaining budget before queueing; whatever the idle
      # health-check pings consumed comes out of the waiter wait below.
      var waitBudget = ZeroDuration
      if hasDeadline:
        waitBudget = remainingBudget()
        if waitBudget <= ZeroDuration:
          raiseAcquireTimeout()
      # If `close()` finished during any await above, its waiter sweep is done
      # and nothing will fail a waiter enqueued after it — `await fut` would hang.
      if pool.closed:
        raisePoolClosed()
      let fut = newFuture[PgConnection]("PgPool.acquire")
      let waiter = Waiter(fut: fut, cancelled: false)
      pool.waiters.addLast(waiter)
      pool.waiterCount.inc
      # Queued behind others while `active < maxSize`: the head gets the slot.
      pool.grantSlots()

      var conn: PgConnection
      if hasDeadline:
        try:
          # `settleAbandonedWaiter` reads the outcome after a timeout.
          conn = await fut.waitKeepingOutcome(waitBudget)
        except AsyncTimeoutError:
          pool.metrics.timeoutCount.inc
          pool.settleAbandonedWaiter(waiter)
          raise newPoolError(pekAcquireTimeout, "Pool acquire timeout")
        except CancelledError as e:
          # External cancellation (e.g. a caller's `wait()`-style deadline such
          # as pool.withTransactionDeadline or a cluster fallback timeout) can
          # land here too: `fut.wait()` propagates cancellation into `fut`.
          # Same cleanup as the no-deadline branch below.
          pool.settleAbandonedWaiter(waiter)
          raise e
      else:
        try:
          conn = await fut
        except CancelledError as e:
          # The caller's `wait()`-style timeout (e.g. pool.withTransactionDeadline)
          # cancelled this acquire. Mirrors the AsyncTimeoutError path above.
          pool.settleAbandonedWaiter(waiter)
          raise e
      if conn != nil:
        recordAcquire()
        return (conn, false)
      # A granted slot, maybe with an idle conn still to check.
      candidate = waiter.grant
      if candidate.conn == nil:
        pool.dialsInFlight.dec
    queued = true

    var served = false
    var refusal: ref CatchableError
    try:
      while true:
        var pc: PooledConn
        if candidate.conn != nil:
          pc = candidate
          candidate = PooledConn()
        elif pool.idle.len > 0:
          pc = pool.idle.popFirst()
        else:
          break
        # Re-taken per conn: the health-check ping below awaits.
        let now = Moment.now()
        let probe =
          if pc.conn.state == csReady:
            pc.conn.idleProbe()
          else:
            ipDead
        if probe == ipDead:
          # closeNoWait: avoid an await point where a cancellation could be
          # swallowed by tracedClose and leak the next acquired conn (see ping guard).
          pool.closeNoWait(pc.conn)
          continue
        if pool.isExpired(pc.conn, now):
          pool.closeNoWait(pc.conn)
          continue
        # Health check: ping connections that have been idle too long, or that
        # bytes reached while parked (a NOTIFY, or what a closing backend sends
        # ahead of its FIN). TLS connections use the tighter
        # `tlsHealthCheckTimeout` window because the probe above cannot see
        # bytes the TLS layer has already read — only a real round-trip can.
        let idleThreshold =
          if pc.conn.sslEnabled:
            pool.config.tlsHealthCheckTimeout
          else:
            pool.config.healthCheckTimeout
        if probe == ipActivity or
            (idleThreshold > ZeroDuration and now - pc.lastUsedAt > idleThreshold):
          var pingBudget = pool.config.pingTimeout
          if hasDeadline:
            let rem = remainingBudget()
            # Don't start a ping unless a realistic round trip's worth of
            # budget remains (`pingBudgetFloor`, or the user's own tighter
            # `pingTimeout`): a ping doomed to time out would discard a
            # connection that may well be healthy. Put it back for the next
            # acquirer instead and report the timeout.
            let pingFloor =
              if pingBudget > ZeroDuration:
                min(pingBudget, pingBudgetFloor)
              else:
                pingBudgetFloor
            if rem < pingFloor:
              pool.idle.addFirst(pc)
              raiseAcquireTimeout()
            pingBudget =
              if pingBudget == ZeroDuration:
                rem
              else:
                min(pingBudget, rem)
          var alive = true
          try:
            await pc.conn.ping(pingBudget)
          except CancelledError as e:
            # CancelledError is a CatchableError; the generic handler below would
            # swallow it, letting acquire run on and return a connection the
            # departed canceller leaks. The interrupted ping leaves the protocol
            # out of sync, so close the popped conn (closeNoWait, since the pending
            # cancellation would interrupt a fresh await) and re-raise.
            pool.closeNoWait(pc.conn)
            raise e
          except CatchableError:
            alive = false
          # Discard it if the ping failed, a close() during the ping didn't drain
          # it, or it expired meanwhile (the lifetime check above is stale).
          if not alive or pool.closed or pool.isExpired(pc.conn, Moment.now()):
            pool.closeNoWait(pc.conn)
            if pool.closed:
              raisePoolClosed()
            continue
        elif pool.closed:
          pool.closeNoWait(pc.conn)
          raisePoolClosed()
        pc.conn.borrowed = true
        recordAcquire()
        served = true
        return (pc.conn, false)

      # No idle connection left: dial into the slot. A granted waiter can get
      # here after `close()`, whose idle sweep it missed.
      if pool.closed:
        raisePoolClosed()
      # A recorded config fault skips the doomed dial: only a borrower's release
      # could serve us now, so queue up for one instead.
      if pool.configFault == nil:
        let connCfg = pool.config.connConfig
        var rem = ZeroDuration
        if hasDeadline:
          rem = remainingBudget()
          if rem <= ZeroDuration:
            raiseAcquireTimeout()
        var newConn: PgConnection
        pool.dialsInFlight.inc
        try:
          if hasDeadline:
            # Bound the whole connect (across multi-host failover) by the acquire
            # budget: per-address `connectTimeout` alone lets total wait reach
            # `connectTimeout * addresses`. Under asyncdispatch the orphan close
            # mirrors `attemptHostTimed`'s handling. asyncdispatch's `wait` also
            # leaves the hook running: what the connect left of `rem` bounds
            # it, or a hung one would keep its conn open, untracked, for good.
            let attempt = pool.dialConn(connCfg, rem, sharedWithConnect = true)
            when hasAsyncDispatch:
              newConn = await attempt.wait(
                rem,
                onOrphan = proc(fut: Future[PgConnection]) =
                  if fut.completed():
                    pool.closeUncounted(fut.read())
                ,
              )
            else:
              newConn = await attempt.wait(rem)
          else:
            newConn = await pool.dialConn(connCfg)
        except CancelledError as e:
          # Cancellation (e.g. a caller's wait()-style deadline) must propagate
          # unwrapped so the canceller's machinery sees it.
          pool.dialsInFlight.dec
          raise e
        except CatchableError as e:
          pool.dialsInFlight.dec
          # `perform()` aggregates per-host errors into `PgConnectionError`, so
          # the exception type alone can't tell an acquire timeout from a run of
          # connect failures — the deadline is authoritative (`wait(rem)` times
          # out no earlier than it).
          let budgetSpent = hasDeadline and remainingBudget() <= ZeroDuration
          let failure =
            if budgetSpent and connectFailureOf(e) == cfFailed:
              # Cut short by the caller's budget: nothing learned of the server.
              cfFailed
            else:
              pool.noteConnectFailure(e, backOff = false)
          case failure
          of cfConfigFault:
            raise pool.configFaultError()
          of cfRefused:
            refusal = e
            raise refusedError(e)
          of cfFailed:
            discard
          if budgetSpent:
            pool.metrics.timeoutCount.inc
            raise newPoolError(pekAcquireTimeout, "Pool acquire timeout", hookError(e))
          if e of AfterConnectFailure:
            raise newPoolError(
              pekAfterConnectFailed, "Pool afterConnect failed", hookError(e)
            )
          raise newPoolError(pekConnectFailed, "Pool connect failed", e)
        pool.dialsInFlight.dec
        pool.metrics.createCount.inc
        # A successful caller-driven connect signals the DB is reachable —
        # let the maintenance loop resume immediate replenishment.
        pool.noteConnected()
        if pool.closed:
          pool.closeNoWait(newConn)
          raisePoolClosed()
        newConn.ownerPool = pool
        newConn.borrowed = true
        recordAcquire()
        served = true
        return (newConn, true)
    finally:
      if not served:
        pool.releaseSlot(refusal)

proc acquireCommon(
    pool: PgPool, byUser: bool, queue = true
): Future[PgConnection] {.async.} =
  ## Shared body of `acquire` and `acquireInternal`: run `acquireImpl` under
  ## the pool-acquire tracing span and stamp the borrower on the connection.
  if pool.config.tracer == nil:
    let ar = await pool.acquireImpl(queue)
    # Assigned, not merely left alone: a reused connection still carries the
    # flag from whoever borrowed it last.
    ar.conn.borrowedByUser = byUser
    return ar.conn

  var ar: AcquireResult
  withTracing(
    pool.config.tracer,
    onPoolAcquireStart,
    onPoolAcquireEnd,
    TracePoolAcquireStartData(
      idleCount: pool.idle.len, activeCount: pool.active, maxSize: pool.config.maxSize
    ),
    TracePoolAcquireEndData,
    TracePoolAcquireEndData(conn: ar.conn, wasCreated: ar.wasCreated),
  ):
    ar = await pool.acquireImpl(queue)
  ar.conn.borrowedByUser = byUser
  return ar.conn

proc acquireInternal(pool: PgPool, queue = true): Future[PgConnection] {.async.} =
  ## `acquire` for the pool's own convenience methods. The application never
  ## sees this connection, so a close taken on it during shutdown stays a
  ## `PgConnectionError` (see `releaseCore`).
  return await pool.acquireCommon(byUser = false, queue = queue)

proc acquire*(pool: PgPool): Future[PgConnection] {.async.} =
  ## Acquire a connection from the pool. Tries idle connections first (with
  ## health checks), creates a new one if under `maxSize`, or waits for a
  ## release. Raises `PgPoolError` on every failure mode: acquire timeout,
  ## pool closed, waiter queue full, or a failed connect attempt — for
  ## connect failures the underlying error (e.g. `PgConnectionError`) is
  ## preserved as the `parent` of the raised `PgPoolError`. Use the `kind`
  ## field (`PoolErrorKind`) to distinguish the failure mode programmatically.
  ## A connect that raises `PgConfigError` is reported as `pekConfigFault`,
  ## after which the pool never dials again (the config cannot change).
  ## A connect the server refuses (see `isLastingRefusal`) is reported as
  ## `pekRefused`, as are the waiters no borrower is left to serve;
  ## `connectRefusal` keeps the refusal until a connect succeeds, but a waiter
  ## queued after it gets a dial of its own. `retryAdvice` returns `raStop` for
  ## either kind.
  ##
  ## Timeout types differ by phase: this proc reports its own deadline as
  ## `PgPoolError(pekAcquireTimeout)`, while a pipelined `pool.exec` /
  ## `pool.query` wait and the pool `withTransactionDeadline` /
  ## `withTransactionRetryDeadline` deadline raise `PgTimeoutError` instead —
  ## even when the deadline variant expires during its internal acquire. An
  ## `except PgPoolError` clause alone therefore misses those operation
  ## timeouts; catch `PgTimeoutError` first:
  ## ```nim
  ## try:
  ##   discard await pool.query(sql"SELECT 1", timeout = seconds(5))
  ## except PgTimeoutError:
  ##   echo "operation timed out"
  ## except PgPoolError as e:
  ##   echo "acquire failed: ", e.kind
  ## ```
  ## `retryAdvice` returns `raRetry` for both timeout types, so a retry loop
  ## can treat them alike.
  return await pool.acquireCommon(byUser = true)

proc acquireHandle*(pool: PgPool): Future[PooledConnHandle] {.async.} =
  ## Acquire a connection wrapped in a `PooledConnHandle`. Equivalent to
  ## `acquire`, but the returned handle pairs the connection with its owning
  ## pool and provides an idempotent `release(h)`.
  ##
  ## The caller is responsible for releasing — typically via
  ## `defer: h.release()`. Forgetting to release leaks the connection.
  ## `release(h)` resets the session in the background, as `withConnection`
  ## does.
  let conn = await pool.acquire()
  return PooledConnHandle(conn: conn, pool: pool)

when hasChronos:
  # chronos's `async` requires the closure's raises to be listed; the
  # asyncdispatch `async` macro emits a bare `except:`, which infers
  # `Exception` for every async proc and would reject the annotation.
  type RunAndReleaseBody[T] =
    proc(): Future[T] {.closure, gcsafe, raises: [CatchableError, CancelledError].}

else:
  type RunAndReleaseBody[T] = proc(): Future[T] {.closure, gcsafe.}

proc runAndReleaseImpl[T](
    pool: PgPool, conn: PgConnection, body: RunAndReleaseBody[T]
): Future[T] {.async.} =
  ## asyncdispatch-safe `acquire → body → resetSessionAndRelease`: the body
  ## error is captured and the connection released outside `finally`, so a
  ## failing release can't replace the body's in-flight exception. The reset
  ## runs in the background, so the body's outcome is what the caller gets.
  ## Release failures are reported via `reportCloseError` (the op's result is
  ## already valid); the release does not wait for the reset, so it fails only
  ## on misuse or a Defect.
  ## A body Defect is re-raised wrapped in `PgPoolError` (Defect as `parent`),
  ## since chronos re-raises raw Defects from continuations eagerly.
  ##
  ## `runAndRelease` releases exactly the passed `conn`; `T = void` bodies
  ## (e.g. `notify`) work via `when` guards. Serves both application-held
  ## and pool-internal borrows.
  var bodyErr: ref CatchableError = nil
  var bodyDefect: ref Defect = nil
  var bodyFut: Future[T]
  when T isnot void:
    var res: T
  try:
    bodyFut = body()
    when T isnot void:
      res = await bodyFut
    else:
      await bodyFut
  except CatchableError as e:
    bodyErr = e
  except Defect as d:
    bodyDefect = d
  try:
    await pool.resetSessionAndRelease(conn)
  except CancelledError as e:
    raise e
  except Defect as d:
    # Same-frame Defect from the release path: report, never shadow the
    # body error (see the doc comment).
    pool.reportCloseError(conn, newException(PgError, d.msg, d))
  except CatchableError as e:
    pool.reportCloseError(conn, e)
  if bodyErr != nil:
    raise bodyErr
  if bodyDefect != nil:
    raise newPoolError(pekDefectWrapped, bodyDefect.msg, bodyDefect)
  when T isnot void:
    return res

template runAndRelease*[T](
    pool: PgPool, conn: PgConnection, body: Future[T]
): Future[T] =
  ## `acquire → body → resetSessionAndRelease`. `body` is evaluated lazily
  ## inside a try so a synchronous raise from its async prelude (parameter
  ## encoding, guards, …) still releases `conn`; see `runAndReleaseImpl` for the
  ## error-handling semantics.
  runAndReleaseImpl(
    pool,
    conn,
    proc(): Future[T] {.closure.} =
      body,
  )

proc buildReleaseAndReraise*(releaseCall, bodyErrSym, bodyDefectSym: NimNode): NimNode =
  ## Build the release-and-re-raise block shared by the pooled `with*` macros
  ## and the cluster's `withReadConnection` / `withWriteConnection`. The caller
  ## captures the body's error into `bodyErrSym` / `bodyDefectSym`, then
  ## splices this block to run `releaseCall` (an `await`ed
  ## `resetSessionAndRelease`) outside a `finally`, so a failing release can't
  ## mask the body error. A release failure is re-raised only when the body
  ## succeeded — the body error verbatim, its Defect wrapped in `PgPoolError`
  ## (the Defect is `parent`). The release does not wait for the reset, so it
  ## fails only on misuse or a Defect.
  let releaseErrSym = macroSym(nskLet, "releaseErr")
  let releaseDefectSym = macroSym(nskLet, "releaseDefect")
  let cancelSym = macroSym(nskLet, "cancel")
  result = quote:
    try:
      await `releaseCall`
    except CancelledError as `cancelSym`:
      # Always re-raise, body error or not: the caller is cancelling the whole
      # macro and cancellation must propagate.
      raise `cancelSym`
    except Defect as `releaseDefectSym`:
      # Same-frame Defect from the release path: wrap like the body Defect
      # (see runAndReleaseImpl), unless it would shadow the body error.
      if `bodyErrSym` == nil and `bodyDefectSym` == nil:
        raise newPoolError(pekDefectWrapped, `releaseDefectSym`.msg, `releaseDefectSym`)
    except CatchableError as `releaseErrSym`:
      # Never shadow a body error with a release failure.
      if `bodyErrSym` == nil and `bodyDefectSym` == nil:
        raise `releaseErrSym`
    if `bodyErrSym` != nil:
      raise `bodyErrSym`
    if `bodyDefectSym` != nil:
      # Wrap the Defect (see runAndReleaseImpl): chronos re-raises raw
      # Defects eagerly.
      raise newPoolError(pekDefectWrapped, `bodyDefectSym`.msg, `bodyDefectSym`)

macro withConnection*(pool: PgPool, conn, body: untyped): untyped =
  ## Acquire a connection, execute `body`, then release it back to the pool.
  ## The connection is available as `conn` inside the body.
  ## The release resets the session in the background, as `release` does: the
  ## default `resetQuery` undoes `SET`, `SET ROLE`, temporary tables,
  ## `LISTEN` and session advisory locks before the next borrower gets the
  ## connection.
  ##
  ## Release runs outside `finally` (a failing `await` in an asyncdispatch
  ## `finally` masks the body error), so `return` / `break` / `continue`
  ## escaping the body are rejected at compile time.
  let body = checkNoBodyEscape(body, "withConnection", "the connection release")
  let poolSym = macroSym(nskLet, "pool")
  let bodyErrSym = macroSym(nskVar, "bodyErr")
  let bodyDefectSym = macroSym(nskVar, "bodyDefect")
  let eSym = macroSym(nskLet, "e")
  let dSym = macroSym(nskLet, "d")
  let releaseCall = quote:
    `poolSym`.resetSessionAndRelease(`conn`)
  let releaseBlock = buildReleaseAndReraise(releaseCall, bodyErrSym, bodyDefectSym)
  result = quote:
    let `poolSym` = `pool`
    let `conn` = await `poolSym`.acquire()
    var `bodyErrSym`: ref CatchableError = nil
    var `bodyDefectSym`: ref Defect = nil
    try:
      `body`
    except CatchableError as `eSym`:
      `bodyErrSym` = `eSym`
    except Defect as `dSym`:
      `bodyDefectSym` = `dSym`
    `releaseBlock`

proc failPendingOp(op: PendingPoolOp, e: ref CatchableError) =
  ## Fail a pending op's future if not already finished.
  case op.kind
  of popExec:
    if not op.execFut.finished:
      op.execFut.fail(e)
  of popQuery:
    if not op.queryFut.finished:
      op.queryFut.fail(e)

proc completePendingOp(op: PendingPoolOp, r: CommandResult) =
  # Caller may have cancelled via `.wait(dur)` before dispatch resolved;
  # completing a finished future raises FutureDefect and crashes the process.
  if not op.execFut.finished:
    op.execFut.complete(r)

proc completePendingOp(op: PendingPoolOp, r: QueryResult) =
  if not op.queryFut.finished:
    op.queryFut.complete(r)

proc failAllPending(pool: PgPool, e: ref CatchableError) {.raises: [].} =
  ## Fail every queued op with `e`. Marked `raises: []` so the compiler
  ## proves the loop cannot leak into an `asyncSpawn`ed caller — any future
  ## change to `failPendingOp` or the underlying `Future.fail` that could
  ## raise will be caught here at compile time. `Exception` is used (not
  ## `CatchableError`) because asyncdispatch's `Future.fail` has inferred
  ## effect `Exception` via its callback chain.
  try:
    while pool.pendingOps.len > 0:
      let op = pool.pendingOps.popFirst()
      failPendingOp(op, e)
  except Exception:
    discard

proc batchTimeout(batch: seq[PendingPoolOp]): Duration =
  ## Timeout applied to a pipelined batch, derived from its ops.
  ##
  ## `ZeroDuration` means "no timeout". A batch runs as a single pipeline, so if
  ## any op opted out of a deadline the whole batch must be unlimited —
  ## otherwise the max() below would clamp that op to a sibling's finite
  ## timeout. Only when every op has a finite timeout does the batch run under
  ## the largest of them.
  result = ZeroDuration
  for op in batch:
    if op.timeout == ZeroDuration:
      return ZeroDuration
    if op.timeout > result:
      result = op.timeout

proc splitBatchBudget(
    finiteLen, unlimitedLen, cap: int
): tuple[finite, unlimited: int] =
  ## Divide a connection budget between the two timeout classes of a mixed
  ## batch. The split is proportional to each class's op count, and every
  ## present class is guaranteed at least one connection so neither is starved
  ## behind the other. With `cap == 1` both still get one (total two), which a
  ## pool that small can spare for the duration of a batch.
  let total = finiteLen + unlimitedLen
  let finite = max(1, min(cap - 1, cap * finiteLen div total))
  result = (finite, max(1, cap - finite))

proc executeBatch(
    pool: PgPool, conn: PgConnection, batch: seq[PendingPoolOp]
): Future[void] {.async.} =
  ## Execute a batch of pending operations on a single connection via pipeline.
  # No re-raise: every op's outcome is reported via `failPendingOp` below.
  # Ops the pipeline rejects at add time are resolved here and excluded from
  # the run, so `ir` is indexed by `queued`, not by batch position.
  var queued: seq[PendingPoolOp] = @[]
  var addFailed = newSeq[bool](batch.len)
  try:
    try:
      let pipeline = newPipeline(conn)
      for i, op in batch:
        try:
          case op.kind
          of popExec:
            if op.hasInline:
              pipeline.addExec(op.sql, op.paramsInline)
            else:
              pipeline.addExec(op.sql, op.params)
          of popQuery:
            if op.hasInline:
              pipeline.addQuery(op.sql, op.paramsInline, op.resultFormat)
            else:
              pipeline.addQuery(op.sql, op.params, op.resultFormat)
        except CatchableError as e:
          # `add*` appends all-or-nothing, so the pipeline is intact and the
          # rejection stays this op's own error.
          addFailed[i] = true
          failPendingOp(op, e)
          continue
        queued.add(op)
      if queued.len != 0:
        let timeout = batchTimeout(queued)
        let ir = await pipeline.executeIsolated(timeout)
        for i in 0 ..< queued.len:
          let op = queued[i]
          if ir.errors[i] != nil:
            failPendingOp(op, ir.errors[i])
          else:
            case op.kind
            of popExec:
              completePendingOp(op, ir.results[i].commandResult)
            of popQuery:
              completePendingOp(op, ir.results[i].queryResult)
    # Every arm walks `batch`, not `queued`: an op the loop never reached has
    # no future settled yet.
    except CancelledError as e:
      # Settle the ops before propagating: they have left `pendingOps`, so
      # `failAllPending` cannot reach them.
      for i, op in batch:
        if not addFailed[i]:
          failPendingOp(op, e)
      raise e
    except CatchableError as e:
      for i, op in batch:
        if not addFailed[i]:
          failPendingOp(op, e)
    except Defect as d:
      for i, op in batch:
        if not addFailed[i]:
          failPendingOp(op, newPoolError(pekDefectWrapped, d.msg, d))
  finally:
    # `finally`: a raising `failPendingOp` would otherwise lose the pool slot.
    # Masking the body error is harmless here — every op is already settled.
    try:
      await pool.resetSessionAndRelease(conn)
    except CancelledError as e:
      raise e
    except Defect as d:
      # Re-raising would only be dropped by the caller's `allFutures`.
      pool.reportCloseError(conn, newException(PgError, d.msg, d))
    except CatchableError as e:
      pool.reportCloseError(conn, e)

proc dispatchHomogeneous(
    pool: PgPool, ops: seq[PendingPoolOp], maxConns: int
) {.async.} =
  ## Execute a set of ops that share one timeout class (all finite, or all
  ## unlimited). A pipeline runs under a single timeout, so a batch must stay
  ## single-class: mixing a finite op with an unlimited one would force one
  ## onto the other's deadline (see `batchTimeout`). A lone op skips the
  ## pipeline; otherwise ops are spread round-robin over up to `maxConns`
  ## connections and run in parallel. Only the first is queued for; the rest
  ## are taken only from free capacity, though still pinged or dialed.
  if ops.len == 0:
    return

  # Fast path: single op, skip pipeline overhead
  if ops.len == 1:
    let op = ops[0]
    try:
      let conn = await pool.acquireInternal()
      # asyncdispatch-safe release: capture the body error and release outside
      # `finally`, so a failing release can't mask it.
      var bodyErr: ref CatchableError = nil
      var bodyDefect: ref Defect = nil
      try:
        case op.kind
        of popExec:
          var r: CommandResult
          if op.hasInline:
            r = await conn.exec(op.sql, op.paramsInline, timeout = op.timeout)
          else:
            r = await conn.exec(op.sql, op.params, timeout = op.timeout)
          completePendingOp(op, r)
        of popQuery:
          var r: QueryResult
          if op.hasInline:
            r = await conn.query(
              op.sql,
              op.paramsInline,
              resultFormat = op.resultFormat,
              timeout = op.timeout,
            )
          else:
            r = await conn.query(
              op.sql, op.params, resultFormat = op.resultFormat, timeout = op.timeout
            )
          completePendingOp(op, r)
      except CatchableError as e:
        bodyErr = e
      except Defect as d:
        bodyDefect = d
      try:
        await pool.resetSessionAndRelease(conn)
      except CancelledError as e:
        raise e
      except Defect as d:
        # Same-frame Defect from the release path: report, never shadow the
        # body error.
        pool.reportCloseError(conn, newException(PgError, d.msg, d))
      except CatchableError as e:
        pool.reportCloseError(conn, e)
      if bodyErr != nil:
        raise bodyErr
      if bodyDefect != nil:
        raise bodyDefect
    except CancelledError as e:
      # Cancellation must propagate, but fail the op first: it has left
      # `pendingOps`, so the generic `failAllPending` cannot reach it.
      failPendingOp(op, e)
      raise e
    except CatchableError as e:
      failPendingOp(op, e)
    except Defect as d:
      # Wrap the Defect so the op's future fails instead of hanging.
      failPendingOp(op, newPoolError(pekDefectWrapped, d.msg, d))
    return

  # Multi-op path: acquire connections and distribute.
  var conns: seq[PgConnection]
  var acquireErr: ref Exception
  let nConns = min(ops.len, max(1, maxConns))
  for i in 0 ..< nConns:
    # Queueing for another conn while holding one would let batches that each
    # hold one wait on each other until `acquireTimeout`, or for good without.
    if i > 0 and not pool.hasFreeSlot():
      break
    try:
      let conn = await pool.acquireInternal(queue = i == 0)
      conns.add(conn)
    except CatchableError as e:
      acquireErr = e
      break

  if conns.len == 0:
    let err =
      newPoolError(pekBatchFailed, "Failed to acquire connection for batch", acquireErr)
    for op in ops:
      failPendingOp(op, err)
    return

  # Distribute ops round-robin across connections
  var connOps = newSeq[seq[PendingPoolOp]](conns.len)
  for i in 0 ..< ops.len:
    connOps[i mod conns.len].add(ops[i])

  # Execute each connection's batch in parallel
  var batchFuts: seq[Future[void]]
  # No empty-batch arm: `conns.len <= nConns <= ops.len`, so the round-robin
  # above put at least one op in every residue class.
  for ci in 0 ..< conns.len:
    batchFuts.add(executeBatch(pool, conns[ci], connOps[ci]))

  await allFutures(batchFuts)

proc dispatchBatchImpl(pool: PgPool) {.async.} =
  ## Drain the pending ops queue and execute them via pipelined connections.
  pool.dispatchScheduled = false
  if pool.pendingOps.len == 0 or pool.closed:
    return

  # Drain queue (respect maxPipelineSize)
  var ops: seq[PendingPoolOp]
  let maxOps = pool.config.maxPipelineSize
  while pool.pendingOps.len > 0:
    if maxOps > 0 and ops.len >= maxOps:
      break
    ops.add(pool.pendingOps.popFirst())

  # Segregate finite-timeout ops from unlimited ones. A pipelined batch runs
  # under a single timeout, so a finite op sharing a batch with an unlimited
  # sibling would be widened to no deadline at all (see `batchTimeout`).
  # Running each class as its own batch keeps every op under its own bound.
  var finiteOps, unlimitedOps: seq[PendingPoolOp]
  for op in ops:
    if op.timeout > ZeroDuration:
      finiteOps.add(op)
    else:
      unlimitedOps.add(op)

  # Cap total concurrency at half the pool to avoid starving other users; when
  # both classes are present, split that budget between them.
  let cap = max(1, pool.config.maxSize div 2)
  if finiteOps.len == 0 or unlimitedOps.len == 0:
    await pool.dispatchHomogeneous(ops, cap)
  else:
    let (finiteCap, unlimitedCap) =
      splitBatchBudget(finiteOps.len, unlimitedOps.len, cap)
    await allFutures(
      @[
        pool.dispatchHomogeneous(finiteOps, finiteCap),
        pool.dispatchHomogeneous(unlimitedOps, unlimitedCap),
      ]
    )

proc failPendingAndUnschedule(pool: PgPool, err: ref CatchableError) {.raises: [].} =
  ## Recovery for the "no dispatch is coming" case: fail every queued op
  ## and clear the scheduled flag so a later caller can re-arm.
  pool.failAllPending(err)
  pool.dispatchScheduled = false

proc settleAbandonedPendingOp(
    pool: PgPool, op: PendingPoolOp, err: ref CatchableError
) =
  ## Caller abandoned the wait (timeout or cancel) before the op settled.
  ## Remove it from `pendingOps` when still queued so `maxWaiters` accounting
  ## stays exact; `failPendingOp` is a no-op once the future is already
  ## finished (chronos cancel, or a racing batch settle).
  var kept = initDeque[PendingPoolOp]()
  var found = false
  while pool.pendingOps.len > 0:
    let cur = pool.pendingOps.popFirst()
    if cur == op:
      found = true
    else:
      kept.addLast(cur)
  pool.pendingOps = move(kept)
  if found:
    failPendingOp(op, err)

proc scheduleDispatch(pool: PgPool) {.gcsafe, raises: [].} =
  ## Schedule a batch dispatch on the next event loop tick.
  if pool.dispatchScheduled:
    return
  pool.dispatchScheduled = true
  let p = pool
  proc cb() {.gcsafe, raises: [].} =
    proc run(pool: PgPool) {.async.} =
      try:
        await pool.dispatchBatchImpl()
      except CatchableError as e:
        # Fail any ops still in the queue so their futures don't hang forever.
        pool.failAllPending(e)
      # Re-schedule if there are remaining ops
      if pool.pendingOps.len > 0:
        pool.scheduleDispatch()

    {.gcsafe.}:
      try:
        asyncSpawn p.run()
      except Exception as e:
        # asyncSpawn should not raise in practice, but the compiler cannot
        # prove it.
        let err = newException(PgError, "Pipeline dispatch failed: " & e.msg)
        p.failPendingAndUnschedule(err)

  try:
    scheduleSoon(cb)
  except CatchableError as e:
    let err = newException(PgError, "Pipeline dispatch schedule failed: " & e.msg)
    pool.failPendingAndUnschedule(err)

proc enqueuePendingOp(pool: PgPool, op: PendingPoolOp) =
  ## Closed / capacity checks shared by the four pipelined `exec`/`query`
  ## entry points. `maxWaiters` caps `pendingOps` the same way it caps the
  ## acquire waiter queue on the non-pipelined path.
  if pool.closed:
    raise newPoolError(pekClosed, "Pool is closed")
  if pool.config.maxWaiters >= 0 and pool.pendingOps.len >= pool.config.maxWaiters:
    raise newPoolError(
      pekQueueFull,
      "Pool pending ops queue full (maxWaiters=" & $pool.config.maxWaiters & ")",
    )
  pool.pendingOps.addLast(op)
  pool.scheduleDispatch()

proc awaitPendingOp[T](
    pool: PgPool, op: PendingPoolOp, fut: Future[T]
): Future[T] {.async.} =
  ## Wait for a pipelined op future. A finite `op.timeout` is a wall-clock
  ## deadline from enqueue through batch completion — queue dwell is not free.
  ## `ZeroDuration` stays unlimited (bounded only by `maxWaiters` when set).
  if op.timeout > ZeroDuration:
    try:
      return await fut.wait(normalizeTimeout(op.timeout))
    except AsyncTimeoutError:
      let err = newException(PgTimeoutError, "Pool pipelined operation timed out")
      pool.settleAbandonedPendingOp(op, err)
      raise err
    except CancelledError as e:
      pool.settleAbandonedPendingOp(op, e)
      raise e
  else:
    try:
      return await fut
    except CancelledError as e:
      pool.settleAbandonedPendingOp(op, e)
      raise e

proc exec*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[CommandResult] {.async.} =
  ## Execute a statement with typed parameters using a pooled connection.
  ## When `pipelined` is enabled, the operation is batched with other concurrent
  ## calls and sent in a single TCP write.
  ##
  ## In pipelined mode a batch runs under a single timeout, so a finite
  ## `timeout` may be widened to the largest finite timeout among the ops it is
  ## batched with. An op with no timeout (`ZeroDuration`) is batched separately
  ## and stays unlimited. A finite `timeout` is measured from enqueue (queue
  ## dwell included); when `maxWaiters >= 0`, enqueue itself rejects with
  ## `pekQueueFull` once `pendingOps` reaches that depth.
  ##
  ## A pipelined wait that exceeds `timeout` raises `PgTimeoutError`, not
  ## `PgPoolError`, so `except PgPoolError` alone misses it — catch
  ## `PgTimeoutError` first (see `acquire`).
  if pool.config.pipelined:
    let fut = newFuture[CommandResult]("PgPool.exec.pipelined")
    let op = PendingPoolOp(
      kind: popExec, sql: sql, params: params, timeout: timeout, execFut: fut
    )
    pool.enqueuePendingOp(op)
    return await pool.awaitPendingOp(op, fut)
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.exec(sql, params, timeout = timeout))

proc exec*(
    pool: PgPool,
    sql: string,
    params: seq[PgParamInline],
    timeout: Duration = ZeroDuration,
): Future[CommandResult] {.async.} =
  ## Execute a statement with heap-alloc-free inline parameters using a pooled
  ## connection. Batches through the pipelined path when `pipelined` is enabled;
  ## see the `seq[PgParam]` overload for the batch timeout and `maxWaiters`
  ## semantics.
  if pool.config.pipelined:
    let fut = newFuture[CommandResult]("PgPool.exec.pipelined")
    let op = PendingPoolOp(
      kind: popExec,
      sql: sql,
      paramsInline: params,
      hasInline: true,
      timeout: timeout,
      execFut: fut,
    )
    pool.enqueuePendingOp(op)
    return await pool.awaitPendingOp(op, fut)
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.exec(sql, params, timeout = timeout))

proc query*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[QueryResult] {.async.} =
  ## Execute a query with typed parameters using a pooled connection.
  ## When `pipelined` is enabled, the operation is batched with other concurrent
  ## calls and sent in a single TCP write.
  ##
  ## In pipelined mode a batch runs under a single timeout, so a finite
  ## `timeout` may be widened to the largest finite timeout among the ops it is
  ## batched with. An op with no timeout (`ZeroDuration`) is batched separately
  ## and stays unlimited. A finite `timeout` is measured from enqueue (queue
  ## dwell included); when `maxWaiters >= 0`, enqueue itself rejects with
  ## `pekQueueFull` once `pendingOps` reaches that depth.
  ##
  ## A pipelined wait that exceeds `timeout` raises `PgTimeoutError`, not
  ## `PgPoolError`, so `except PgPoolError` alone misses it — catch
  ## `PgTimeoutError` first (see `acquire`).
  if pool.config.pipelined:
    let fut = newFuture[QueryResult]("PgPool.query.pipelined")
    let op = PendingPoolOp(
      kind: popQuery,
      sql: sql,
      params: params,
      resultFormat: resultFormat,
      timeout: timeout,
      queryFut: fut,
    )
    pool.enqueuePendingOp(op)
    return await pool.awaitPendingOp(op, fut)
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.query(sql, params, resultFormat = resultFormat, timeout = timeout)
  )

proc query*(
    pool: PgPool,
    sql: string,
    params: seq[PgParamInline],
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[QueryResult] {.async.} =
  ## Execute a query with heap-alloc-free inline parameters using a pooled
  ## connection. Batches through the pipelined path when `pipelined` is enabled;
  ## see the `seq[PgParam]` overload for the batch timeout and `maxWaiters`
  ## semantics.
  if pool.config.pipelined:
    let fut = newFuture[QueryResult]("PgPool.query.pipelined")
    let op = PendingPoolOp(
      kind: popQuery,
      sql: sql,
      paramsInline: params,
      hasInline: true,
      resultFormat: resultFormat,
      timeout: timeout,
      queryFut: fut,
    )
    pool.enqueuePendingOp(op)
    return await pool.awaitPendingOp(op, fut)
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.query(sql, params, resultFormat = resultFormat, timeout = timeout)
  )

proc queryEach*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    callback: RowCallback,
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[int64] {.async.} =
  ## Execute a query with typed parameters using a pooled connection, invoking `callback` once per row.
  ##
  ## Row lifetime: the `Row` passed to `callback` is only valid for the
  ## duration of that single invocation. To retain a row beyond the callback,
  ## call `row.clone()` to get a detached copy.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.queryEach(sql, params, callback, resultFormat, timeout)
  )

proc queryRowOpt*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[Option[Row]] {.async.} =
  ## Execute a query and return the first row, or `none` if no rows.
  let conn = await pool.acquireInternal()
  return
    await pool.runAndRelease(conn, conn.queryRowOpt(sql, params, resultFormat, timeout))

proc queryRow*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[Row] {.async.} =
  ## Execute a query and return the first row.
  ## Raises `PgNoRowsError` if no rows are returned.
  let conn = await pool.acquireInternal()
  return
    await pool.runAndRelease(conn, conn.queryRow(sql, params, resultFormat, timeout))

proc queryValue*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[string] {.async.} =
  ## Execute a query and return the first column of the first row as a string.
  ## Raises `PgNoRowsError` if no rows are returned, or `PgNullError` if the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.queryValue(sql, params, timeout))

proc queryValue*[T](
    pool: PgPool,
    _: typedesc[T],
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[T] {.async.} =
  ## Execute a query and return the first column of the first row as `T`.
  ## Raises `PgNoRowsError` if no rows are returned, or `PgNullError` if the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.queryValue(T, sql, params, timeout))

proc queryValueOpt*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[Option[string]] {.async.} =
  ## Execute a query and return the first column of the first row as a string.
  ## Returns `none` if no rows or the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.queryValueOpt(sql, params, timeout))

proc queryValueOpt*[T](
    pool: PgPool,
    _: typedesc[T],
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[Option[T]] {.async.} =
  ## Execute a query and return the first column of the first row as `T`.
  ## Returns `none` if no rows or the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.queryValueOpt(T, sql, params, timeout))

proc queryValueOrDefault*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    default: string = "",
    timeout: Duration = ZeroDuration,
): Future[string] {.async.} =
  ## Execute a query and return the first column of the first row as a string.
  ## Returns `default` if no rows or the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.queryValueOrDefault(sql, params, default, timeout)
  )

proc queryValueOrDefault*[T](
    pool: PgPool,
    _: typedesc[T],
    sql: string,
    params: seq[PgParam] = @[],
    default: T,
    timeout: Duration = ZeroDuration,
): Future[T] {.async.} =
  ## Execute a query and return the first column of the first row as `T`.
  ## Returns `default` if no rows or the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.queryValueOrDefault(T, sql, params, default, timeout)
  )

proc queryValueOrDefault*[T](
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    default: T,
    timeout: Duration = ZeroDuration,
): Future[T] {.async.} =
  ## Execute a query and return the first column of the first row as `T`,
  ## inferring `T` from `default`.
  ## Returns `default` if no rows or the value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.queryValueOrDefault(sql, params, default, timeout)
  )

proc queryExists*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[bool] {.async.} =
  ## Execute a query and return whether any rows exist.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.queryExists(sql, params, timeout))

proc queryColumn*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[seq[string]] {.async.} =
  ## Execute a query and return the first column of all rows as strings.
  ## Raises `PgNullError` if any value is NULL.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.queryColumn(sql, params, timeout))

proc simpleQuery*(
    pool: PgPool, sql: string, timeout: Duration = ZeroDuration
): Future[seq[QueryResult]] {.async.} =
  ## Execute one or more SQL statements via the simple query protocol using a
  ## pooled connection. See ``PgConnection.simpleQuery`` for semantics —
  ## multi-statement, no parameters, no plan cache.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.simpleQuery(sql, timeout))

proc simpleExec*(
    pool: PgPool, sql: string, timeout: Duration = ZeroDuration
): Future[CommandResult] {.async.} =
  ## Execute a side-effect SQL command via the simple query protocol using a
  ## pooled connection. See ``PgConnection.simpleExec`` for semantics — no
  ## parameters, no plan cache, last command tag returned.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.simpleExec(sql, timeout))

proc execInTransaction*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    timeout: Duration = ZeroDuration,
): Future[CommandResult] {.async.} =
  ## Execute a statement inside a pipelined transaction with typed parameters.
  ## Returned rows (e.g. ``RETURNING``) are discarded undecoded; read them with
  ## ``queryInTransaction``.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(conn, conn.execInTransaction(sql, params, timeout))

proc execInTransaction*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    opts: TransactionOptions,
    timeout: Duration = ZeroDuration,
): Future[CommandResult] {.async.} =
  ## Execute a statement inside a pipelined transaction with options
  ## (isolation / access mode / deferrable) applied to the BEGIN. Returned rows
  ## (e.g. ``RETURNING``) are discarded undecoded; read them with
  ## ``queryInTransaction``.
  let conn = await pool.acquireInternal()
  return
    await pool.runAndRelease(conn, conn.execInTransaction(sql, params, opts, timeout))

proc queryInTransaction*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[QueryResult] {.async.} =
  ## Execute a query inside a pipelined transaction with typed parameters.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.queryInTransaction(sql, params, resultFormat, timeout)
  )

proc queryInTransaction*(
    pool: PgPool,
    sql: string,
    params: seq[PgParam] = @[],
    opts: TransactionOptions,
    resultFormat: ResultFormat = rfAuto,
    timeout: Duration = ZeroDuration,
): Future[QueryResult] {.async.} =
  ## Execute a query inside a pipelined transaction with options
  ## (isolation / access mode / deferrable) applied to the BEGIN.
  let conn = await pool.acquireInternal()
  return await pool.runAndRelease(
    conn, conn.queryInTransaction(sql, params, opts, resultFormat, timeout)
  )

proc notify*(
    pool: PgPool,
    channel: string,
    payload: string = "",
    timeout: Duration = ZeroDuration,
): Future[void] {.async.} =
  ## Send a NOTIFY on `channel` with optional `payload` using a pooled connection.
  let conn = await pool.acquireInternal()
  await pool.runAndRelease(conn, conn.notify(channel, payload, timeout))

macro withTransaction*(pool: PgPool, args: varargs[untyped]): untyped =
  ## Execute `body` inside a BEGIN/COMMIT transaction using a pooled connection.
  ## On exception, ROLLBACK is issued automatically. A COMMIT the server rolled
  ## back raises `PgQueryError` (`25P02`), as in the `PgConnection` overload.
  ## Using `return` inside the body is a compile-time error.
  ##
  ## Usage:
  ##   pool.withTransaction(conn):
  ##     conn.exec(...)
  ##   pool.withTransaction(conn, seconds(5)):
  ##     conn.exec(...)
  ##   pool.withTransaction(conn, TransactionOptions(isolation: ilSerializable)):
  ##     conn.exec(...)
  ##   pool.withTransaction(conn, opts, seconds(5)):
  ##     conn.exec(...)
  ##
  ## **Warning:** Inside the body, use `conn.exec(...)` / `conn.query(...)`
  ## directly — not `pool.exec(...)` / `pool.query(...)`. Pool methods acquire
  ## a separate connection, so those statements would run outside this transaction.
  ## Do not issue transaction-control SQL (`COMMIT`, `ROLLBACK`, ...) inside
  ## the body either: as in the `PgConnection` overload, a transaction the
  ## body ended raises `PgStateError` in place of the COMMIT.
  ##
  ## **Timeout semantics:** The `timeout` argument applies *per-call* to
  ## BEGIN, COMMIT, and ROLLBACK only — it does **not** bound `body` operations
  ## or `pool.acquire()`. Worst-case wall-clock = acquire(unbounded) +
  ## BEGIN(≤timeout) + body(unbounded) + COMMIT(≤timeout)
  ## \[+ ROLLBACK(≤timeout) on failure\]. Use `withTransactionDeadline` for a
  ## single wall-clock deadline covering acquire, BEGIN, body, and COMMIT.
  var connIdent, body: NimNode
  var beginSql: NimNode
  var txTimeout: NimNode
  case args.len
  of 2:
    connIdent = args[0]
    body = args[1]
    beginSql = newStrLitNode("BEGIN")
    txTimeout = bindSym"ZeroDuration"
  of 3:
    connIdent = args[0]
    body = args[2]
    (beginSql, txTimeout) = buildTxBeginAndTimeout(args[1])
  of 4:
    connIdent = args[0]
    let opts = args[1]
    txTimeout = args[2]
    body = args[3]
    beginSql = newCall(bindSym"buildBeginSql", opts)
  else:
    error(
      "withTransaction expects (conn, body), (conn, timeout, body), (conn, opts, body), or (conn, opts, timeout, body)",
      args[0],
    )

  body = checkNoBodyEscape(body, "withTransaction", "COMMIT/ROLLBACK")

  let poolExpr = pool
  let poolSym = macroSym(nskLet, "pool")
  let eSym = macroSym(nskLet, "e")
  let dSym = macroSym(nskLet, "d")
  let cancelSym = macroSym(nskLet, "cancel")
  let bodyErrSym = macroSym(nskVar, "bodyErr")
  let bodyDefectSym = macroSym(nskVar, "bodyDefect")
  let resetSessionAndReleaseSym = bindSym"resetSessionAndRelease"
  let invalidateCancelSym = bindSym"invalidateScopeOnCancel"
  let bodyCleanup = buildRollbackCleanup(connIdent, txTimeout)
  let commitSym = bindSym"commitTx"
  let releaseCall = quote:
    `resetSessionAndReleaseSym`(`poolSym`, `connIdent`)
  let releaseBlock = buildReleaseAndReraise(releaseCall, bodyErrSym, bodyDefectSym)
  # asyncdispatch-safe release (see `buildReleaseAndReraise`).
  result = quote:
    let `poolSym` = `poolExpr`
    let `connIdent` = await `poolSym`.acquire()
    var `bodyErrSym`: ref CatchableError = nil
    var `bodyDefectSym`: ref Defect = nil
    try:
      discard await `connIdent`.simpleExec(`beginSql`, timeout = `txTimeout`)
      try:
        `body`
        await `commitSym`(`connIdent`, `txTimeout`)
      except CancelledError as `cancelSym`:
        # Skip ROLLBACK on cancel; invalidate so release() discards.
        `invalidateCancelSym`(`connIdent`)
        raise `cancelSym`
      except CatchableError as `eSym`:
        `bodyCleanup`
        raise `eSym`
      except Defect as `dSym`:
        `bodyCleanup`
        `bodyDefectSym` = `dSym`
    except CatchableError as `eSym`:
      `bodyErrSym` = `eSym`
    except Defect as `dSym`:
      `bodyDefectSym` = `dSym`
    `releaseBlock`

macro withTransactionRetry*(
    pool: PgPool, retryOpts: RetryOptions, args: varargs[untyped]
): untyped =
  ## Execute `body` inside a BEGIN/COMMIT transaction on a pooled connection,
  ## re-running the whole transaction when it fails with a retryable error
  ## (by default the serialization_failure / deadlock_detected SQLSTATEs — see
  ## `RetryOptions`). The pooled connection is acquired once and reused across
  ## attempts; a ROLLBACK between attempts returns it to a clean `tsIdle` state.
  ## On a non-retryable error, or once `maxAttempts` is exhausted, the last
  ## exception propagates. A COMMIT the server rolled back raises `PgQueryError`
  ## (`25P02`), retried as in the `PgConnection` overload.
  ## Using `return` inside the body is a compile-time error.
  ##
  ## Usage:
  ##   pool.withTransactionRetry(RetryOptions(maxAttempts: 3), conn):
  ##     await conn.exec(...)
  ##   pool.withTransactionRetry(RetryOptions(...), conn, seconds(5)):
  ##     await conn.exec(...)
  ##   pool.withTransactionRetry(RetryOptions(...), conn, TransactionOptions(isolation: ilSerializable)):
  ##     await conn.exec(...)
  ##   pool.withTransactionRetry(RetryOptions(...), conn, opts, seconds(5)):
  ##     await conn.exec(...)
  ##
  ## **Idempotency:** `body` runs once per attempt, so it must be safe to re-run;
  ## non-database side effects are repeated on every retry. See `withTransaction`
  ## for the timeout semantics and the in-body `conn.exec(...)` warning.
  var connIdent, body: NimNode
  var beginSql: NimNode
  var txTimeout: NimNode
  case args.len
  of 2:
    connIdent = args[0]
    body = args[1]
    beginSql = newStrLitNode("BEGIN")
    txTimeout = bindSym"ZeroDuration"
  of 3:
    connIdent = args[0]
    body = args[2]
    (beginSql, txTimeout) = buildTxBeginAndTimeout(args[1], "withTransactionRetry")
  of 4:
    connIdent = args[0]
    let opts = args[1]
    txTimeout = args[2]
    body = args[3]
    beginSql = newCall(bindSym"buildBeginSql", opts)
  else:
    error(
      "withTransactionRetry expects (retryOpts, conn, body), (retryOpts, conn, timeout, body), (retryOpts, conn, opts, body), or (retryOpts, conn, opts, timeout, body)",
      args[0],
    )

  body = checkNoBodyEscape(body, "withTransactionRetry", "COMMIT/ROLLBACK")

  let poolExpr = pool
  let poolSym = macroSym(nskLet, "pool")
  let retryOptsSym = macroSym(nskLet, "retryOpts")
  let bodyErrSym = macroSym(nskVar, "bodyErr")
  let bodyDefectSym = macroSym(nskVar, "bodyDefect")
  let eSym = macroSym(nskLet, "e")
  let dSym = macroSym(nskLet, "d")
  let resetSessionAndReleaseSym = bindSym"resetSessionAndRelease"
  let loop = buildRetryTxLoop(connIdent, retryOptsSym, beginSql, txTimeout, body)
  let releaseCall = quote:
    `resetSessionAndReleaseSym`(`poolSym`, `connIdent`)
  let releaseBlock = buildReleaseAndReraise(releaseCall, bodyErrSym, bodyDefectSym)
  # Evaluate retryOpts before acquire(): a raise would otherwise leak the
  # pooled connection. Release is asyncdispatch-safe (see `buildReleaseAndReraise`).
  result = quote:
    let `poolSym` = `poolExpr`
    let `retryOptsSym` = `retryOpts`
    let `connIdent` = await `poolSym`.acquire()
    var `bodyErrSym`: ref CatchableError = nil
    var `bodyDefectSym`: ref Defect = nil
    try:
      `loop`
    except CatchableError as `eSym`:
      `bodyErrSym` = `eSym`
    except Defect as `dSym`:
      `bodyDefectSym` = `dSym`
    `releaseBlock`

type PoolTxDeadlineState = ref tuple[
  acquired: Option[PgConnection], released, abandoned, committed: bool
]
  ## What a pool deadline transaction's timeout handler shares with its body
  ## proc. Passed in, not captured: a loop around the macro reuses the caller's
  ## env slots, so an abandoned call's late acquire would read the next call's.

macro withTransactionDeadline*(pool: PgPool, args: varargs[untyped]): untyped =
  ## Execute `body` inside a BEGIN/COMMIT transaction bounded by a single
  ## wall-clock deadline that covers `pool.acquire()`, BEGIN, the body, and
  ## COMMIT together. A COMMIT the server rolled back raises `PgQueryError`
  ## (`25P02`), as in `withTransaction`.
  ##
  ## Usage:
  ##   pool.withTransactionDeadline(conn, seconds(5)):
  ##     await conn.exec(...)
  ##   pool.withTransactionDeadline(conn, TransactionOptions(...), seconds(5)):
  ##     await conn.exec(...)
  ##
  ## **On deadline exceeded:** `PgTimeoutError` is raised. Under chronos the
  ## body future is cancelled: a connection with a request in flight is
  ## invalidated (server-side CancelRequest, dropped on release), while one
  ## that unwinds cleanly (grace ROLLBACK succeeded) returns to the pool
  ## healthy. The grace ROLLBACK only runs in that second shape — the deadline
  ## expiring between statements; a cancellation inside a statement is caught
  ## there and invalidates the connection, so the cleanup skips it. Under
  ## asyncdispatch the still-running body keeps the connection, which is retired
  ## `csClosed` without a ROLLBACK and dropped on its eventual release. Whenever
  ## ROLLBACK is skipped, dropping the connection is what ends the server-side
  ## transaction. If the timeout fires while still waiting for `acquire()`,
  ## chronos cancels that acquire. Under asyncdispatch it stays queued,
  ## counting toward `maxWaiters`, until it gets a connection or its own
  ## `acquireTimeout` expires. A connection it still gets goes straight back to
  ## the pool: the body never runs, so a caller that retries does not run it
  ## twice. A deadline that expires after COMMIT, during the pool's session
  ## reset, raises nothing: the transaction committed. The reset runs on in the
  ## background, bounded by `resetQueryTimeout`, as on any release.
  ##
  ## This holds for the acquire phase too: a deadline that expires while
  ## waiting for `acquire()` raises `PgTimeoutError`, not
  ## `PgPoolError(pekAcquireTimeout)` as a bare `acquire()` would. An
  ## `except PgPoolError` clause alone therefore misses it — catch
  ## `PgTimeoutError` first (see `acquire`). `retryAdvice` returns `raRetry`
  ## for both timeout types.
  ##
  ## **Edge case — acquire-completion race:** under asyncdispatch the only
  ## preemption point is `await`, but the outer `wait` may still fire its
  ## timeout on the same tick the body finishes. To avoid a false-positive
  ## `PgTimeoutError` in that window, the timeout handler checks
  ## `bodyFut.completed()` (success only) and, when true, returns normally
  ## instead of reporting a timeout. A still-running or failed body falls
  ## through to the standard invalidate-and-raise path. This narrows but
  ## does not eliminate the race — a `PgTimeoutError` from this macro
  ## still does **not** guarantee the transaction was rolled back if the
  ## body was mid-flight when the timer won; it only guarantees the
  ## *caller* gave up waiting.
  ##
  ## **On other body exceptions:** ROLLBACK runs with `rollbackGrace`. A body
  ## `Defect` is re-raised wrapped in `PgPoolError` (Defect as `parent`).
  ##
  ## **Warning:** Inside the body, use `conn.exec(...)` / `conn.query(...)`
  ## directly — not `pool.exec(...)` / `pool.query(...)`. Pool methods acquire
  ## a separate connection, so those statements would run outside this transaction.
  var connIdent, body: NimNode
  var beginSql: NimNode
  var deadline: NimNode
  case args.len
  of 3:
    # (conn, deadline, body)
    connIdent = args[0]
    deadline = args[1]
    body = args[2]
    beginSql = newStrLitNode("BEGIN")
  of 4:
    # (conn, opts, deadline, body)
    connIdent = args[0]
    beginSql = newCall(bindSym"buildBeginSql", args[1])
    deadline = args[2]
    body = args[3]
  else:
    error(
      "withTransactionDeadline expects (conn, deadline, body) or (conn, opts, deadline, body)",
      args[0],
    )

  body = checkNoBodyEscape(body, "withTransactionDeadline", "COMMIT/ROLLBACK")

  let poolExpr = pool
  let poolSym = macroSym(nskLet, "pool")
  let eSym = macroSym(nskLet, "e")
  let dSym = macroSym(nskLet, "d")
  let cancelSym = macroSym(nskLet, "cancel")
  let totalDurSym = macroSym(nskLet, "totalDur")
  let deadlineMomentSym = macroSym(nskLet, "deadlineMoment")
  let bodyFnSym = macroSym(nskProc, "poolTxBodyDeadline")
  let bodyFutSym = macroSym(nskLet, "bodyFut")
  let poolArgSym = macroSym(nskParam, "pool")
  let deadlineArgSym = macroSym(nskParam, "deadlineMoment")
  let stateSym = macroSym(nskVar, "txState")
  let stateArgSym = macroSym(nskParam, "txState")
  let stateTypeSym = bindSym"PoolTxDeadlineState"
  let cancelledSym = macroSym(nskLet, "cancelled")
  let bodyErrSym = macroSym(nskVar, "bodyErr")
  let bodyDefectSym = macroSym(nskVar, "bodyDefect")
  let releaseErrSym = macroSym(nskLet, "releaseErr")
  let resetSessionAndReleaseSym = bindSym"resetSessionAndRelease"
  let releaseReclaimedSym = bindSym"releaseReclaimed"
  let invalidateCancelSym = bindSym"invalidateScopeOnCancel"
  let timeoutErrSym = bindSym"AsyncTimeoutError"
  let waitSym = bindSym"waitKeepingOutcome"
  let remainingSym = bindSym"remainingDeadlineDuration"
  let normalizeTimeoutSym = bindSym"normalizeTimeout"
  let deadlineAfterSym = bindSym"deadlineAfter"
  let graceSym = bindSym"rollbackGrace"
  let retireSym = bindSym"retireOnTimeout"
  let bodyCleanup = buildRollbackCleanup(connIdent, graceSym)
  let commitSym = bindSym"commitTx"

  # asyncdispatch-safe release (see `buildReleaseAndReraise`): `released` is
  # set on release, success or failure, as the old try/finally did.
  result = quote:
    let `poolSym` = `poolExpr`
    let `totalDurSym` = `normalizeTimeoutSym`(`deadline`)
    let `deadlineMomentSym` = `deadlineAfterSym`(Moment.now(), `totalDurSym`)
    var `stateSym`: `stateTypeSym`
    new(`stateSym`)
    proc `bodyFnSym`(
        `poolArgSym`: PgPool, `deadlineArgSym`: Moment, `stateArgSym`: `stateTypeSym`
    ): Future[void] {.async.} =
      let `connIdent` = await `poolArgSym`.acquire()
      if `stateArgSym`.abandoned:
        # asyncdispatch: the deadline gave up on this acquire but could not
        # cancel it; the caller was told it timed out, so open no transaction.
        `releaseReclaimedSym`(`connIdent`)
        return
      `stateArgSym`.acquired = some(`connIdent`)
      var `bodyErrSym`: ref CatchableError = nil
      var `bodyDefectSym`: ref Defect = nil
      try:
        discard await `connIdent`.simpleExec(
          `beginSql`, timeout = `remainingSym`(`deadlineArgSym`)
        )
        try:
          `body`
          await `commitSym`(`connIdent`, `remainingSym`(`deadlineArgSym`))
          `stateArgSym`.committed = true
        except CancelledError as `cancelSym`:
          # Skip ROLLBACK on body-cancel; the outer handler aborts server-side.
          raise `cancelSym`
        except CatchableError as `eSym`:
          `bodyCleanup`
          raise `eSym`
        except Defect as `dSym`:
          `bodyCleanup`
          `bodyDefectSym` = `dSym`
      except CancelledError as `cancelledSym`:
        # Chronos deadline cancel: invalidate so release() discards.
        `invalidateCancelSym`(`connIdent`)
        `bodyErrSym` = `cancelledSym`
      except CatchableError as `eSym`:
        `bodyErrSym` = `eSym`
      except Defect as `dSym`:
        `bodyDefectSym` = `dSym`
      try:
        await `resetSessionAndReleaseSym`(`poolArgSym`, `connIdent`)
      except CancelledError as `cancelSym`:
        # Already released: mark so the outer handler doesn't double-invalidate.
        `stateArgSym`.released = true
        raise `cancelSym`
      except Defect as `dSym`:
        `stateArgSym`.released = true
        # Wrap the Defect (see runAndReleaseImpl) unless it shadows the body error.
        if `bodyErrSym` == nil and `bodyDefectSym` == nil:
          raise newPoolError(pekDefectWrapped, `dSym`.msg, `dSym`)
      except CatchableError as `releaseErrSym`:
        # Already released: re-raise only when the body succeeded.
        `stateArgSym`.released = true
        if `bodyErrSym` == nil and `bodyDefectSym` == nil:
          raise `releaseErrSym`
      `stateArgSym`.released = true
      if `bodyErrSym` != nil:
        raise `bodyErrSym`
      if `bodyDefectSym` != nil:
        # Wrap the Defect (see runAndReleaseImpl): chronos re-raises raw
        # Defects eagerly.
        raise newPoolError(pekDefectWrapped, `bodyDefectSym`.msg, `bodyDefectSym`)

    let `bodyFutSym` = `bodyFnSym`(`poolSym`, `deadlineMomentSym`, `stateSym`)
    try:
      await `waitSym`(`bodyFutSym`, `totalDurSym`)
    except `timeoutErrSym`:
      # Use `completed()` (= finished and *not* failed), not `finished()`:
      # under chronos, `wait` cancels the inner future before raising
      # `AsyncTimeoutError`, leaving it in finished+failed (CancelledError)
      # state. Treating that as "done" would re-raise CancelledError
      # instead of the intended PgTimeoutError. Only a genuine success-on-
      # the-same-tick should suppress the timeout report.
      if `bodyFutSym`.completed():
        discard
      elif `stateSym`.committed:
        # Only the session reset was left, and a timeout would invite a retry
        # that commits again. bodyFn still releases the conn.
        discard
      elif `stateSym`.acquired.isNone:
        `stateSym`.abandoned = true
        raise newException(
          PgTimeoutError, "withTransactionDeadline (pool): acquire timed out"
        )
      elif `stateSym`.released:
        # chronos: cancellation already ran bodyFn's release (set
        # `released`), so the conn is back in the pool and must not be
        # invalidated here.
        raise newException(PgTimeoutError, "withTransactionDeadline (pool) exceeded")
      else:
        # asyncdispatch: bodyFn still owns the conn and cannot be cancelled, so
        # retirement is owed to that ownership rather than to the wire.
        # `retireOnTimeout` marks it csClosed unconditionally, so release()
        # discards it and the orphan cannot commit a timed-out transaction.
        `retireSym`(`stateSym`.acquired.get, "withTransactionDeadline (pool) exceeded")

macro withTransactionRetryDeadline*(
    pool: PgPool, retryOpts: RetryOptions, args: varargs[untyped]
): untyped =
  ## Execute `body` inside a BEGIN/COMMIT transaction on a pooled connection,
  ## bounded by a single wall-clock deadline that is **shared across all retry
  ## attempts** (covering `acquire()`, BEGIN, body, and COMMIT of every attempt),
  ## re-running the whole transaction on a retryable error while budget remains.
  ##
  ## Usage:
  ##   pool.withTransactionRetryDeadline(RetryOptions(maxAttempts: 3), conn, seconds(5)):
  ##     await conn.exec(...)
  ##   pool.withTransactionRetryDeadline(RetryOptions(...), conn, TransactionOptions(...), seconds(5)):
  ##     await conn.exec(...)
  ##
  ## Each attempt acquires a *fresh* connection (the previous one is released by
  ## the per-attempt `finally`), so a failed/poisoned connection is dropped by
  ## the pool's health check rather than reused. Worst-case wall-clock is
  ## `deadline`, not `maxAttempts * deadline`.
  ##
  ## **On deadline exceeded:** `PgTimeoutError` is raised — never retried. This
  ## holds for the acquire phase too: a deadline that expires while waiting
  ## for `acquire()` raises `PgTimeoutError`, not
  ## `PgPoolError(pekAcquireTimeout)` as a bare `acquire()` would. An
  ## `except PgPoolError` clause alone therefore misses it — catch
  ## `PgTimeoutError` first (see `acquire`). `retryAdvice` returns `raRetry`
  ## for both timeout types. The in-flight connection, and a deadline that
  ## expires after COMMIT, are handled as in `withTransactionDeadline`.
  ## **On a retryable error:**
  ## ROLLBACK runs with `rollbackGrace` and the transaction is retried if budget
  ## remains. A COMMIT the server rolled back (`25P02`) is retried as in
  ## `withTransactionRetry`.
  ## See `withTransactionDeadline` for the acquire-race / `completed()`
  ## rationale and the in-body `conn.exec(...)` warning. **Idempotency:** `body`
  ## runs once per attempt; non-database side effects repeat. Using `return`
  ## inside the body is a compile-time error.
  ##
  ## **On a `Defect` raised by the body:** re-raised wrapped in `PgPoolError`
  ## (`parent` = Defect), never retried; see `withTransactionDeadline`.
  var connIdent, body: NimNode
  var beginSql: NimNode
  var deadline: NimNode
  case args.len
  of 3:
    connIdent = args[0]
    deadline = args[1]
    body = args[2]
    beginSql = newStrLitNode("BEGIN")
  of 4:
    connIdent = args[0]
    beginSql = newCall(bindSym"buildBeginSql", args[1])
    deadline = args[2]
    body = args[3]
  else:
    error(
      "withTransactionRetryDeadline expects (retryOpts, conn, deadline, body) or (retryOpts, conn, opts, deadline, body)",
      args[0],
    )

  body = checkNoBodyEscape(body, "withTransactionRetryDeadline", "COMMIT/ROLLBACK")

  let poolExpr = pool
  let poolSym = macroSym(nskLet, "pool")
  let retryOptsSym = macroSym(nskLet, "retryOpts")
  let eSym = macroSym(nskLet, "e")
  let dSym = macroSym(nskLet, "d")
  let cancelSym = macroSym(nskLet, "cancel")
  let totalDurSym = macroSym(nskLet, "totalDur")
  let deadlineMomentSym = macroSym(nskLet, "deadlineMoment")
  let bodyFnSym = macroSym(nskProc, "poolTxBodyRetryDeadline")
  let poolArgSym = macroSym(nskParam, "pool")
  let deadlineArgSym = macroSym(nskParam, "deadlineMoment")
  let stateSym = macroSym(nskVar, "txState")
  let stateArgSym = macroSym(nskParam, "txState")
  let stateTypeSym = bindSym"PoolTxDeadlineState"
  let cancelledSym = macroSym(nskLet, "cancelled")
  let bodyErrSym = macroSym(nskVar, "bodyErr")
  let bodyDefectSym = macroSym(nskVar, "bodyDefect")
  let releaseErrSym = macroSym(nskLet, "releaseErr")
  let resetSessionAndReleaseSym = bindSym"resetSessionAndRelease"
  let releaseReclaimedSym = bindSym"releaseReclaimed"
  let invalidateCancelSym = bindSym"invalidateScopeOnCancel"
  let remainingSym = bindSym"remainingDeadlineDuration"
  let normalizeTimeoutSym = bindSym"normalizeTimeout"
  let deadlineAfterSym = bindSym"deadlineAfter"
  let graceSym = bindSym"rollbackGrace"
  let retireSym = bindSym"retireOnTimeout"
  # The pool variant acquires a fresh connection per attempt, so its cleanup
  # (ROLLBACK + release) happens inside bodyFn; the outer loop adds no cleanup
  # and omits the conn-state retry gate (connForStateCheck = nil).
  # See withTransactionDeadline for the released/isNone branch rationale.
  # Both timeout branches are the same here: `released` already says whether
  # the body unwound and released, and a body that did not is retired whatever
  # the wire looks like.
  let timeoutElse = quote:
    if `stateSym`.committed:
      # See withTransactionDeadline: the attempt committed, so report success.
      break
    elif `stateSym`.acquired.isNone:
      `stateSym`.abandoned = true
      raise newException(
        PgTimeoutError, "withTransactionRetryDeadline (pool): acquire timed out"
      )
    elif `stateSym`.released:
      raise newException(PgTimeoutError, "withTransactionRetryDeadline (pool) exceeded")
    else:
      `retireSym`(
        `stateSym`.acquired.get, "withTransactionRetryDeadline (pool) exceeded"
      )
  let loop = buildRetryDeadlineLoop(
    newCall(bodyFnSym, poolSym, deadlineMomentSym, stateSym),
    retryOptsSym,
    deadlineMomentSym,
    connForStateCheck = nil,
    timeoutStillRunning = timeoutElse,
    timeoutUnwound = timeoutElse.copyNimTree(),
    catchableCleanup = newStmtList(),
  )
  let bodyCleanup = buildRollbackCleanup(connIdent, graceSym)
  let commitSym = bindSym"commitTx"
  result = quote:
    let `poolSym` = `poolExpr`
    let `retryOptsSym` = `retryOpts`
    let `totalDurSym` = `normalizeTimeoutSym`(`deadline`)
    let `deadlineMomentSym` = `deadlineAfterSym`(Moment.now(), `totalDurSym`)
    var `stateSym`: `stateTypeSym`
    new(`stateSym`)
    proc `bodyFnSym`(
        `poolArgSym`: PgPool, `deadlineArgSym`: Moment, `stateArgSym`: `stateTypeSym`
    ): Future[void] {.async.} =
      `stateArgSym`.acquired = none(PgConnection)
      `stateArgSym`.released = false
      `stateArgSym`.committed = false
      let `connIdent` = await `poolArgSym`.acquire()
      if `stateArgSym`.abandoned:
        # See withTransactionDeadline: a timeout never retries, so this is the
        # last attempt and its late conn goes straight back.
        `releaseReclaimedSym`(`connIdent`)
        return
      `stateArgSym`.acquired = some(`connIdent`)
      # asyncdispatch-safe release (see withTransactionDeadline).
      var `bodyErrSym`: ref CatchableError = nil
      var `bodyDefectSym`: ref Defect = nil
      try:
        discard await `connIdent`.simpleExec(
          `beginSql`, timeout = `remainingSym`(`deadlineArgSym`)
        )
        try:
          `body`
          await `commitSym`(`connIdent`, `remainingSym`(`deadlineArgSym`))
          `stateArgSym`.committed = true
        except CancelledError as `cancelSym`:
          # See withTransactionDeadline — skip ROLLBACK on body-cancel.
          raise `cancelSym`
        except CatchableError as `eSym`:
          `bodyCleanup`
          raise `eSym`
        except Defect as `dSym`:
          `bodyCleanup`
          `bodyDefectSym` = `dSym`
      except CancelledError as `cancelledSym`:
        # Chronos deadline cancel: invalidate so release() discards.
        `invalidateCancelSym`(`connIdent`)
        `bodyErrSym` = `cancelledSym`
      except CatchableError as `eSym`:
        `bodyErrSym` = `eSym`
      except Defect as `dSym`:
        `bodyDefectSym` = `dSym`
      try:
        await `resetSessionAndReleaseSym`(`poolArgSym`, `connIdent`)
      except CancelledError as `cancelSym`:
        # Already released: mark so the outer handler doesn't double-invalidate.
        `stateArgSym`.released = true
        raise `cancelSym`
      except Defect as `dSym`:
        `stateArgSym`.released = true
        # Wrap the Defect (see runAndReleaseImpl) unless it shadows the body error.
        if `bodyErrSym` == nil and `bodyDefectSym` == nil:
          raise newPoolError(pekDefectWrapped, `dSym`.msg, `dSym`)
      except CatchableError as `releaseErrSym`:
        # Already released: re-raise only when the body succeeded.
        `stateArgSym`.released = true
        if `bodyErrSym` == nil and `bodyDefectSym` == nil:
          raise `releaseErrSym`
      `stateArgSym`.released = true
      if `bodyErrSym` != nil:
        raise `bodyErrSym`
      if `bodyDefectSym` != nil:
        # Wrap the Defect (see runAndReleaseImpl): chronos re-raises raw
        # Defects eagerly.
        raise newPoolError(pekDefectWrapped, `bodyDefectSym`.msg, `bodyDefectSym`)

    `loop`

macro withPipeline*(pool: PgPool, pipeline, body: untyped): untyped =
  ## Acquire a connection, create a Pipeline, execute body, then release.
  ## `pipeline` and the acquired `conn` are available in the body.
  ##
  ## Body `return` / `break` / `continue` escaping to an enclosing loop are
  ## rejected at compile time (see `withConnection`).
  let body = checkNoBodyEscape(body, "withPipeline", "the connection release")
  let poolSym = macroSym(nskLet, "pool")
  let connSym = macroSym(nskLet, "conn")
  let connAlias = ident("conn")
  let bodyErrSym = macroSym(nskVar, "bodyErr")
  let bodyDefectSym = macroSym(nskVar, "bodyDefect")
  let eSym = macroSym(nskLet, "e")
  let dSym = macroSym(nskLet, "d")
  let releaseCall = quote:
    `poolSym`.resetSessionAndRelease(`connSym`)
  let releaseBlock = buildReleaseAndReraise(releaseCall, bodyErrSym, bodyDefectSym)
  result = quote:
    block:
      let `poolSym` = `pool`
      let `connSym` = await `poolSym`.acquire()
      # The body's `conn` is a template: a routine never becomes a closure env
      # field, so no spellable name enters the caller's env (see `macroSym`).
      template `connAlias`(): untyped {.used.} =
        `connSym`

      let `pipeline` = newPipeline(`connSym`)
      var `bodyErrSym`: ref CatchableError = nil
      var `bodyDefectSym`: ref Defect = nil
      try:
        `body`
      except CatchableError as `eSym`:
        `bodyErrSym` = `eSym`
      except Defect as `dSym`:
        `bodyDefectSym` = `dSym`
      `releaseBlock`

proc close*(pool: PgPool, timeout = ZeroDuration): Future[void] {.async.} =
  ## Close the pool: stop the maintenance loop, fail queued acquires and
  ## pipelined operations with `pekClosed`, and close the idle connections. An
  ## acquire already dialing or pinging fails once that dial or ping ends; a
  ## checked-out connection is closed when released.
  ##
  ## When `timeout > ZeroDuration`, `timeout` is a single deadline shared by
  ## both the drain of `activeCount()` and the background-task drain; one
  ## that `isUnbounded`, such as `InfiniteDuration`, waits for both with no
  ## deadline. Pending background closes still running when the deadline
  ## elapses are cancelled so close() returns promptly. The idle connections,
  ## closed between the two drains, are not cut short: closing one sends
  ## Terminate and waits for no reply. Without a timeout (or
  ## `ZeroDuration`), close() does not wait for `activeCount()` and the
  ## background drain waits unbounded.
  ##
  ## A session reset still running from a release is cut short at once, its
  ## connection closed: the pool would close it once the reset ended anyway.
  ##
  ## asyncdispatch cannot cancel a future: there the maintenance loop, and
  ## background tasks still running at the deadline, outlive close() until
  ## their current sleep, connect, ping, reset or close ends. A running reset
  ## is one of the background tasks drained, each of its round trips bounded
  ## by `resetQueryTimeout`. A connection they open or ping after close() is
  ## closed, not kept.
  pool.closed = true

  let hasDeadline = timeout > ZeroDuration
  let closeDeadline =
    if hasDeadline:
      Moment.now().deadlineAfter(timeout)
    else:
      Moment.now()

  # Stop maintenance loop
  if pool.maintenanceTask != nil and not pool.maintenanceTask.finished:
    await cancelAndWaitPumped(pool.maintenanceTask)

  # Fail all waiters. PgPoolError (not bare PgError) so a waiter failed
  # by close() matches acquire()'s documented error contract. Skip waiters whose
  # future is already finished (e.g. a chronos timeout/cancel that hasn't yet run
  # `settleAbandonedWaiter`): `fail()` on a finished future is a no-op on chronos
  # and a Defect on asyncdispatch.
  while pool.waiters.len > 0:
    let waiter = pool.waiters.popFirst()
    if not waiter.isAbandoned:
      waiter.fut.fail(newPoolError(pekClosed, "Pool closed"))
  pool.waiterCount = 0

  # Fail all pending pipeline ops
  pool.dispatchScheduled = false
  let closeErr = newPoolError(pekClosed, "Pool closed")
  while pool.pendingOps.len > 0:
    let op = pool.pendingOps.popFirst()
    failPendingOp(op, closeErr)

  # After the waiters are failed, so the slots these free go to no one. A
  # release from here on skips the reset (`releaseImpl` checks `pool.closed`).
  let resets = pool.pendingResets
  pool.pendingResets.setLen(0)
  var cancels: seq[Future[void]]
  for f in resets:
    if not f.finished:
      cancels.add(cancelAndWaitPumped(f))
  await allFutures(cancels)
  # Uncancelled on asyncdispatch: the drain below waits for them.
  pool.pendingBackgroundTasks.add(resets)

  # Wait for activeCount() to drain: borrows, and the dials and pings holding a
  # slot (bounded by closeDeadline; the last poll sleeps only to the deadline)
  if hasDeadline:
    while pool.active > 0:
      let remaining = closeDeadline - Moment.now()
      if remaining <= ZeroDuration:
        break
      await sleepAsync(min(remaining, milliseconds(50)))

  # Close all idle connections in parallel. `tracedClose` swallows its own
  # errors (routing them to the tracer), so a failure in one close does not
  # short-circuit the rest or escape this proc. Not bounded by closeDeadline:
  # they start after the drain above, often at the deadline, so cutting them
  # there would drop every Terminate; and an idle close waits for no reply.
  var closeFuts: seq[Future[void]]
  while pool.idle.len > 0:
    let pc = pool.idle.popFirst()
    pool.metrics.closeCount.inc
    closeFuts.add(pool.tracedClose(pc.conn, byUser = true))
  await allFutures(closeFuts)

  # Yield once after closing idle connections and before draining background
  # tasks, but only when a borrow is still outstanding. A conn handed off to a
  # waiter on the same tick its acquire was abandoned leaves that acquire's
  # continuation scheduled but not yet resumed, so the loops above can't see it;
  # when it runs it does settleAbandonedWaiter -> releaseReclaimed() -> closeNoWait,
  # pushing a fresh Terminate task. A yield lets that continuation enqueue the
  # task before the drain below rather than after close() returns.
  #
  # Such a not-yet-resumed acquire holds an `active` slot, so `active == 0` means
  # there is no abandoned-handoff continuation to wait for and the yield is pure
  # overhead. This covers the same-tick case the drain must not miss; a later
  # release of a still-live borrow follows the documented `close()` contract
  # (closed on release) and is not awaited here.
  if pool.active > 0:
    await sleepAsync(ZeroDuration)

  # Drain fire-and-forget tasks (closeNoWait, orphaned-connect closes). Late
  # release() may push more mid-await; snapshot-and-clear preserves them.
  # Bounded by closeDeadline: without it, a stuck close pins close() past
  # `timeout`.
  while pool.pendingBackgroundTasks.len > 0:
    let pending = pool.pendingBackgroundTasks
    pool.pendingBackgroundTasks.setLen(0)
    if hasDeadline:
      let remaining = closeDeadline - Moment.now()
      if remaining > ZeroDuration:
        try:
          await allFutures(pending).wait(normalizeTimeout(remaining))
        except AsyncTimeoutError:
          discard
      for f in pending:
        if not f.finished:
          await cancelAndWaitPumped(f)
    else:
      await allFutures(pending)
