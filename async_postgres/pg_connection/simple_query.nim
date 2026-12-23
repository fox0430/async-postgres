## Simple Query Protocol: ``simpleQuery``/``simpleExec``/``ping``, ``checkReady``,
## cancel helpers (``cancel``/``invalidateOnTimeout``), ``checkSessionAttrs``,
## ``quoteIdentifier``, and ``quoteLiteral``. Layer between ``buffer_io``/``ssl``
## and ``lifecycle``.
##
## Internal module: not part of the public API. Import the `pg_connection` hub instead.

import std/[options, strutils, tables, typetraits]

import ../[async_backend, pg_errors, pg_gensym, pg_protocol, pg_types]
import ../pg_types/row_mapping
import types, buffer_io, ssl

when hasAsyncDispatch:
  import std/asyncnet

# QueryResult helpers

proc len*(qr: QueryResult): int {.inline.} =
  ## Return the number of rows in the query result.
  int(qr.rowCount)

proc columnIndex*(qr: QueryResult, name: string): int =
  ## Find the index of a column by name in a query result. A duplicated name
  ## resolves to its first column, as in ``columnIndex(fields, …)``.
  qr.fields.columnIndex(name)

proc rows*(qr: QueryResult): seq[Row] =
  ## Return all rows as lightweight Row views into the flat buffer.
  if qr.data == nil:
    return @[]
  result = newSeq[Row](qr.rowCount)
  for i in 0 ..< qr.rowCount:
    result[i] = initRow(qr.data, i)

iterator items*(qr: QueryResult): Row =
  ## Iterate over all rows in the query result.
  if qr.data != nil:
    for i in 0 ..< qr.rowCount:
      yield initRow(qr.data, i)

proc to*[T: object | tuple | ref object](qr: QueryResult, _: typedesc[seq[T]]): seq[T] =
  ## Read every row into a ``T`` as ``to(Row, T)`` does, matching the columns
  ## once for the whole result — including one with no rows, which still
  ## reports a field that has no column or a tuple of the wrong length. A
  ## statement that returns no columns, such as an ``UPDATE`` without
  ## ``RETURNING`` or ``SELECT FROM t``, raises ``PgTypeError``.
  ##
  ## .. code-block:: nim
  ##   let users = (await conn.query("SELECT id, name FROM users")).to(seq[User])
  # Nil data means no RowDescription; `SELECT FROM t` sends one with no fields.
  if qr.data == nil or qr.data.numCols == 0:
    raise newException(
      PgTypeError,
      name(T) &
        ": the statement returns no columns (an INSERT, UPDATE or DELETE needs RETURNING)",
    )
  var cols: seq[int]
  resolveRowColumns(qr.data, T, cols)
  result = newSeqOfCap[T](qr.rowCount)
  for i in 0 ..< qr.rowCount:
    result.add(mapRow(initRow(qr.data, i), T, cols))

# State assertion

proc checkReady*(conn: PgConnection) =
  ## Assert that the connection is in `csReady` before starting an operation.
  ##
  ## Closed: `PgStateError` for a deliberate `close()`, `PgConnectionError` for
  ## a lost connection — only the second is worth reconnecting. Any other
  ## non-ready state (`csBusy`, …) is a live connection already in use, almost
  ## always driven concurrently, and raises `PgStateError`.
  # Check ``closedByUser`` first: ``close()`` sets it while still ``csReady``.
  conn.checkNotClosed()
  if conn.state == csReady:
    when defined(pgStateChecks):
      conn.checkBorrowable()
    return
  raise newException(
    PgStateError,
    "Connection is not ready (state: " & $conn.state &
      "); a single connection cannot be used concurrently",
  )

proc checkTxIdle*(conn: PgConnection) =
  ## Reject entry to a top-level BEGIN/COMMIT scope when a transaction is
  ## already active: nested BEGIN is a server-side no-op, so the inner COMMIT
  ## would confirm the outer transaction's work. Use `withSavepoint` to nest.
  if conn.txStatus == tsIdle:
    return
  raise newException(
    PgStateError,
    "Connection already has an active transaction (txStatus: " & $conn.txStatus &
      "); use withSavepoint for nested scopes",
  )

# Identifier / literal escaping

proc quoteIdentifier*(s: string): string =
  ## Quote a SQL identifier (e.g. table/channel name) with double quotes, escaping embedded quotes.
  ## Raises ``ValueError`` for an embedded NUL byte (same as ``quoteLiteral``).
  if '\0' in s:
    raise newException(ValueError, "SQL identifier contains a NUL byte")
  "\"" & s.replace("\"", "\"\"") & "\""

proc quoteLiteral*(s: string): string =
  ## Quote a SQL string literal for simple-query SQL, escaping embedded quotes
  ## as ``''``. Backslash-bearing input is emitted in `` E'...'`` form with the
  ## backslashes doubled, so the result parses identically under either
  ## ``standard_conforming_strings`` setting (with ``off`` the standard parser
  ## treats ``\`` as an escape, which plain quoting cannot contain). That form
  ## carries a leading space, as libpq's ``PQescapeLiteral`` does, so a result
  ## concatenated directly after an identifier or numeric constant cannot merge
  ## into it (``LIKE`` & ``E'a\\b'`` would otherwise lex as ``likee``).
  ##
  ## Bytes are scanned individually, which relies on the pinned UTF8
  ## ``client_encoding``. A switch is only detected after the fact, so do not
  ## send a ``SET client_encoding`` in the same query or pipeline: under SJIS,
  ## BIG5, GBK or UHC a trail byte ``0x5C`` would be read as a backslash.
  ##
  ## Raises ``ValueError`` for an embedded NUL byte: the wire protocol
  ## terminates the query string there, so it cannot be represented.
  if '\0' in s:
    raise newException(ValueError, "SQL literal contains a NUL byte")
  if '\\' notin s:
    return "'" & s.replace("'", "''") & "'"
  result = " E'"
  for c in s:
    case c
    of '\'':
      result.add("''")
    of '\\':
      result.add("\\\\")
    else:
      result.add(c)
  result.add('\'')

# Simple Query Protocol entry points

proc simpleQueryImpl(
    conn: PgConnection, sql: string
): Future[seq[QueryResult]] {.async.} =
  conn.checkReady()
  let msg = encodeQuery(sql)
  conn.markBusy()
  await conn.sendMsg(msg)

  var results: seq[QueryResult]
  var current = QueryResult()

  conn.pumpUntilReady(current.data, addr current.rowCount):
    case pumpMsg.kind
    of bmkRowDescription:
      current =
        QueryResult(fields: pumpMsg.fields, data: newRowData(int16(pumpMsg.fields.len)))
      current.data.fields = current.fields
    of bmkCommandComplete:
      current.commandTag = pumpMsg.commandTag
      results.add(current)
      current = QueryResult()
    of bmkEmptyQueryResponse:
      results.add(QueryResult())
    else:
      discard
  do:
    discard

  return results

proc simpleExecImpl(conn: PgConnection, sql: string): Future[string] {.async.} =
  conn.checkReady()
  let msg = encodeQuery(sql)
  conn.markBusy()
  await conn.sendMsg(msg)
  var commandTag = ""
  conn.pumpUntilReady:
    case pumpMsg.kind
    of bmkCommandComplete:
      commandTag = pumpMsg.commandTag
    of bmkRowDescription, bmkEmptyQueryResponse:
      discard
    else:
      discard
  do:
    discard
  return commandTag

# Cancellation (out-of-band CancelRequest over a separate socket)

proc sendCancelRequest(side: PgConnection, msg: seq[byte]) {.async.} =
  ## Write ``msg`` on the cancel connection ``side``.
  when hasChronos:
    if side.sslEnabled:
      try:
        await side.writer.write(msg)
      except AsyncStreamError as e:
        raise newException(PgUnavailableError, "CancelRequest not sent: " & e.msg, e)
    else:
      var sent = 0
      try:
        sent = await side.transport.write(msg)
      except TransportError as e:
        raise socketError(e)
      if sent < msg.len:
        # chronos reports a peer's reset as a short write, not an error.
        raise newException(
          PgUnavailableError, "CancelRequest not sent: connection reset by peer"
        )
  elif hasAsyncDispatch:
    try:
      await side.socket.sendRawBytes(msg)
    except CancelledError as e:
      raise e
    except OSError as e:
      raise socketError(e)
    except CatchableError as e:
      # A TLS write failure, which is no OSError.
      raise newException(PgUnavailableError, "CancelRequest not sent: " & e.msg, e)

proc awaitServerClose(side: PgConnection) {.async.} =
  ## Wait for the server to hang up the cancel connection ``side``. How it
  ## does is not judged: the request is already out.
  try:
    when hasChronos:
      var b: byte
      if side.sslEnabled:
        discard await side.reader.readOnce(addr b, 1)
      else:
        discard await side.transport.readOnce(addr b, 1)
    elif hasAsyncDispatch:
      discard await side.socket.recv(1)
  except CancelledError as e:
    raise e
  except CatchableError:
    discard

const cancelTimeoutMs = 10_000
  ## Floor on the bound of a whole cancel, dial to hang-up: ``connectTimeout``
  ## may be unset, and a cancel spawned by a timeout has no caller to give up on it.

proc cancelRound(
    side: PgConnection,
    targets: seq[DialTarget],
    sslHost: string,
    overTls: bool,
    msg: seq[byte],
    abandoned: ref bool,
) {.async.} =
  ## Dial the cancel connection ``side`` (``targets`` empty: what its host
  ## resolves to), send ``msg`` and wait for the hang-up.
  var toDial = targets
  if toDial.len == 0:
    toDial = await resolveTargets(side.host, side.port)
  # As libpq's cancel: the session's keepalive and tcp_user_timeout too.
  let dialed = await dialTargets(toDial, dialUserTimeout(side.config))
  side.attachTransport(dialed.stream, dialed.target, sslHost)
  try:
    configureDialed(dialed, side.config)
    # Only on asyncdispatch, whose `wait` cannot stop a dial that lands late.
    if abandoned[]:
      return
    # The socket may have changed hands; the key is as secret as the password.
    checkPeer(dialed, side.config)
    if overTls:
      await side.negotiateSSL(side.config, sslHost)
    await side.sendCancelRequest(msg)
    await side.awaitServerClose()
  finally:
    await side.closeTransport()

proc cancelWithin(conn: PgConnection, timeout: Duration) {.async.} =
  ## ``cancel`` giving up after ``timeout``.
  # Before encoding: a missing or bad key is the connection's, not a type fault.
  if conn.cancelKey.len == 0:
    raise newException(PgConnectionError, "no cancellation key received")
  if conn.cancelKey.len notin MinCancelKeyLen .. MaxCancelKeyLen:
    raise newException(
      PgConnectionError,
      "cancellation key of " & $conn.cancelKey.len & " bytes; expected " &
        $MinCancelKeyLen & " to " & $MaxCancelKeyLen,
    )
  let msg = encodeCancelRequest(conn.pid, conn.cancelKey)
  # The session's own address: another the host resolves to may be another
  # server, which would ignore the request.
  let targets = conn.cancelTarget
  # Taken before the dial, like the key: a reconnect may replace them meanwhile.
  let overTls = conn.sslEnabled
  let sslHost = conn.sslHost
  var config = conn.config
  # Not the user's connection: its teardown errors are not theirs to trace.
  config.tracer = nil
  if overTls:
    if config.sslMode in {sslAllow, sslPrefer}:
      # The session got TLS from this server: an 'N' now is no reason to send
      # the key in the clear. Nor does require check a CA the session did not.
      config.sslMode = sslRequire
      config.sslRootCert = ""
    if not config.verifiesServerCert:
      # Unused without a CA: left set, every cancel would print the notice again.
      config.sslCrlFile = ""
      config.sslCrlDir = ""
  let side = newPgConnection(conn.host, conn.port, config)
  let abandoned = new(bool)
  try:
    await side.cancelRound(targets, sslHost, overTls, msg, abandoned).wait(
      normalizeTimeout(timeout)
    )
  except AsyncTimeoutError as e:
    # asyncdispatch's `wait` leaves the round running: closing the socket ends
    # the I/O it is stuck in.
    abandoned[] = true
    await side.closeTransport()
    raise
      newException(PgTimeoutError, "CancelRequest not answered within " & $timeout, e)

proc cancel*(conn: PgConnection): Future[void] =
  ## Send a CancelRequest over a separate connection to abort the running
  ## query, then wait for the server to close that connection, as libpq does:
  ## the request is then no longer in flight to hit a later query.
  ##
  ## A TLS session sends it over TLS, checked as the session was and never
  ## falling back to plaintext: the secret key must not cross the wire less
  ## protected than the session that delivered it.
  ##
  ## Raises ``PgTimeoutError`` if the whole exchange takes longer than
  ## ``connectTimeout`` or 10 seconds, whichever is longer, and
  ## ``PgConnectionError`` if the server sent no ``BackendKeyData`` or the
  ## key is not 4 to 256 bytes. The TLS connection reads ``sslCrlFile`` and
  ## ``sslCrlDir`` again: if they have become unreadable or expired, or now
  ## revoke the server's certificate, that is a ``PgSecurityError`` and no
  ## request is sent. So is a server that, under ``sslCertRequired``, no longer
  ## asks for the client certificate, or one that no longer runs as
  ## ``requirePeer``; if the user database cannot be read to tell, that is a
  ## ``PgUnavailableError``.
  # A link that needs a long `connectTimeout` needs it for the cancel's dial
  # and handshake too.
  conn.cancelWithin(max(milliseconds(cancelTimeoutMs), conn.config.connectTimeout))

proc cancelNoWait*(conn: PgConnection) =
  ## Schedule a best-effort CancelRequest without waiting. For use in timeout handlers.
  ## Whatever fails it (see ``cancel``) is not reported.
  proc doCancel() {.async.} =
    try:
      await conn.cancel()
    except CatchableError:
      discard

  asyncSpawn doCancel()

proc closeTransportNoWait(conn: PgConnection) =
  ## Best-effort transport teardown without waiting. Not fire-and-forget:
  ## ``closeTransport`` publishes the in-flight teardown on the connection, so
  ## a later ``close`` joins this one instead of racing it, and a test can
  ## await the same future rather than sleeping.
  proc doClose() {.async.} =
    try:
      await conn.closeTransport()
    except CatchableError:
      discard

  asyncSpawn doClose()

proc invalidateWire(conn: PgConnection, releaseTransport: bool, reuseIfSettled = true) =
  ## Sole owner of "a round trip died mid-flight, so this connection can no
  ## longer be reused". Every timeout and cancellation handler comes here, so
  ## the policy lives once and must be idempotent: one expired deadline reaches
  ## it once per nested frame the cancellation passes through.
  ##
  ## ``wireSettled`` decides both effects, since both answer one question: is
  ## the backend owed a reply this frame will never read? If so the server may
  ## still be working (abort it) and the next read would land mid-reply (retire
  ## it). Only a settled wire is provably on a message boundary, and only then
  ## may a ``csBusy`` connection be handed back. The ambiguous case retires on
  ## purpose: a needless reconnect is cheaper than silently corrupting an
  ## unrelated borrower's results.
  ##
  ## ``reuseIfSettled = false`` says the wire is not the whole story — the
  ## frame that timed out is still live on the socket, so a settled wire proves
  ## nothing about what it does next.
  if conn.wireSettled:
    if reuseIfSettled:
      if conn.state == csBusy:
        # Taken busy and drained since: every op books its writes before its
        # first await, so a settled wire means the last `ReadyForQuery` was
        # read and the frame died before the op reset the state. Hand a healthy
        # connection back rather than retiring it.
        conn.markReady()
      elif conn.state == csClosed and releaseTransport:
        # The read path can flip `csClosed` while leaving the socket up.
        conn.closeTransportNoWait()
      return
    # Retiring a settled wire: the backend is parked on a message boundary, so
    # there is nothing for a CancelRequest to abort and no counters to clear.
  else:
    # Only the first frame to claim the outstanding replies may dial, or every
    # frame the cancellation passes through opens its own socket for one query.
    conn.clearWireDebt()
    conn.cancelNoWait()
  conn.markClosed()
  if releaseTransport:
    # `closeTransport` awaits an in-flight teardown, so a repeat from an outer
    # frame joins that one rather than starting a second.
    conn.closeTransportNoWait()

proc invalidateOnTimeout*(conn: PgConnection, reason: string) =
  ## Invalidate a timed-out round trip and raise ``PgTimeoutError``.
  ##
  ## For the frame that was driving the wire, so what the wire owes decides
  ## what it leaves behind. The transport is left alone: the caller is still in
  ## scope, so the pool's ``release`` or the user's ``close`` tears it down.
  ##
  ## On asyncdispatch ``wait`` cannot cancel the future it gave on, so the
  ## timed-out operation stays live on the socket, still reading into the
  ## shared receive buffer. A settled wire says nothing about that orphan: the
  ## connection is retired regardless, and the read path's ``csClosed`` check
  ## ends it.
  conn.invalidateWire(releaseTransport = false, reuseIfSettled = not hasAsyncDispatch)
  raise newException(PgTimeoutError, reason)

proc retireOnTimeout*(conn: PgConnection, reason: string) =
  ## Invalidate a timed-out scope whose body is still running, and raise
  ## ``PgTimeoutError``.
  ##
  ## Retirement is owed to ownership, not to the wire: a `wait` that cannot
  ## cancel what it gave on (asyncdispatch) leaves the body holding the
  ## connection, free to ``COMMIT`` a transaction the caller was told had timed
  ## out. So this one never hands the connection back.
  conn.invalidateWire(releaseTransport = false, reuseIfSettled = false)
  raise newException(PgTimeoutError, reason)

proc invalidateOnCancel*(conn: PgConnection, releaseTransport = true) =
  ## Invalidate a cancelled round trip.
  ##
  ## The request went out and its ``ReadyForQuery`` was never drained, so the
  ## stream is desynchronised and no later operation recovers it. Leaving
  ## ``csBusy`` instead made every subsequent call fail ``checkReady`` with a
  ## ``PgStateError`` no reconnect loop acts on.
  ##
  ## ``releaseTransport`` says whether this frame is the last one that knows
  ## about the connection: true for the operation wrappers, which cancellation
  ## unwinds past, false for frames that still hand the connection back.
  ##
  ## Whoever runs first decides, not the nesting: a cancellation inside an
  ## awaited operation is claimed by that operation's wrapper, so an enclosing
  ## frame's call finds the counters zeroed and is a no-op. A cancellation
  ## landing between operations leaves a settled wire, which this keeps; scope
  ## frames go through ``invalidateScopeOnCancel`` for that case.
  conn.invalidateWire(releaseTransport)

proc invalidateScopeOnCancel*(conn: PgConnection) =
  ## ``invalidateOnCancel`` for the transaction and savepoint macros, which
  ## skip the ROLLBACK on cancel. A cancellation landing between statements
  ## leaves a settled wire inside the scope's transaction, so the connection is
  ## retired: handed back, it would run the caller's next statements in, or
  ## commit, the abandoned transaction. That holds for a body that swallows the
  ## cancel too, so the retirement never waits on who catches it.
  ##
  ## An expired deadline scope enclosing the macro takes the connection back
  ## for its own ROLLBACK (``reclaimRetiredInScope``).
  conn.invalidateOnCancel(releaseTransport = false)
  if conn.state == csReady and conn.txStatus != tsIdle:
    conn.markRetiredInScope()

proc reclaimRetiredInScope*(conn: PgConnection) =
  ## Undo ``invalidateScopeOnCancel`` for an expired deadline scope whose body
  ## unwound, right before the scope's ROLLBACK: whatever cancelled the macro
  ## nested in the body, that ROLLBACK ends the work it abandoned. A connection
  ## retired for any other reason stays retired.
  if conn.retiredInScope and not conn.closedByUser and conn.isConnected():
    conn.markReady()

proc waitKeepingOutcome*[T](fut: Future[T], timeout: Duration): Future[T] =
  ## ``wait`` for callers that still read ``fut`` (``await``, ``completed()``,
  ## ``read()``) after an ``AsyncTimeoutError``. On asyncdispatch the default
  ## ``onOrphan`` clears a late failure — one landing on the timer's tick is
  ## cleared before the timeout handler runs — so ``fut`` would read as a
  ## success holding a default value.
  ##
  ## The caller owns the orphan's outcome: nothing drains it, so a late success
  ## keeps the value it delivered — a ``PgConnection`` that only the caller can
  ## hand back — and a late failure stays readable for a later ``completed()`` /
  ## ``failed()`` check.
  when hasAsyncDispatch:
    fut.wait(
      timeout,
      proc(orphan: Future[T]) {.gcsafe.} =
        discard,
    )
  else:
    fut.wait(normalizeTimeout(timeout))

template awaitOrInvalidate*(
    connExpr: PgConnection,
    dest: untyped,
    fut: untyped,
    timeout: Duration,
    reason: static string,
) {.macroSymLocals.} =
  ## Await ``fut`` with optional timeout. ``AsyncTimeoutError`` invalidates via
  ## ``invalidateOnTimeout``; a cancellation via ``invalidateOnCancel`` and is
  ## re-raised.
  if timeout > ZeroDuration:
    try:
      dest = await fut.wait(normalizeTimeout(timeout))
    except AsyncTimeoutError:
      connExpr.invalidateOnTimeout(reason)
    except CancelledError as timedCancel:
      connExpr.invalidateOnCancel()
      raise timedCancel
  else:
    try:
      dest = await fut
    except CancelledError as cancel:
      connExpr.invalidateOnCancel()
      raise cancel

template awaitVoidOrInvalidate*(
    connExpr: PgConnection, fut: untyped, timeout: Duration, reason: static string
) {.macroSymLocals.} =
  ## Void-returning variant of `awaitOrInvalidate` for `Future[void]` sites
  ## (e.g. `close` on a prepared statement or cursor).
  if timeout > ZeroDuration:
    try:
      await fut.wait(normalizeTimeout(timeout))
    except AsyncTimeoutError:
      connExpr.invalidateOnTimeout(reason)
    except CancelledError as timedCancel:
      connExpr.invalidateOnCancel()
      raise timedCancel
  else:
    try:
      await fut
    except CancelledError as cancel:
      connExpr.invalidateOnCancel()
      raise cancel

template tracedSimpleExec*(
    conn: PgConnection,
    stmt: string,
    timeout: Duration,
    reason: static string,
    tag: untyped,
    check: untyped,
) =
  ## ``simpleExec``'s traced, timeout-bounded core, storing the last tag in
  ## ``tag``. ``check`` runs inside the trace, so ``onQueryEnd`` reports what it
  ## raises.
  # Not `sql`: a template param would also replace the `sql:` field name below.
  withConnTracing(
    conn,
    onQueryStart,
    onQueryEnd,
    TraceQueryStartData(sql: stmt, isExec: true),
    TraceQueryEndData,
    TraceQueryEndData(commandTag: tag),
  ):
    awaitOrInvalidate(conn, tag, simpleExecImpl(conn, stmt), timeout, reason)
    check

proc simpleExec*(
    conn: PgConnection, sql: string, timeout: Duration = ZeroDuration
): Future[CommandResult] {.async.} =
  ## Simple-query exec (one ``Query`` msg, no Parse/Bind). Parameter-less only;
  ## verbatim SQL — quote via ``quoteIdentifier``. Returns last tag.
  ## On timeout, the connection is retired (csClosed) unless the wire had
  ## settled (asyncdispatch always retires: the timed-out op stays on the socket).
  var tag: string
  tracedSimpleExec(conn, sql, timeout, "simpleExec timed out", tag):
    discard
  return initCommandResult(tag)

proc simpleQuery*(
    conn: PgConnection, sql: string, timeout: Duration = ZeroDuration
): Future[seq[QueryResult]] {.async.} =
  ## Simple-query multi-statement exec. One ``QueryResult`` per ``;``-separated stmt,
  ## text rows, no params/cache. Verbatim SQL — only trusted input; quote via
  ## ``quoteIdentifier``.
  ## On timeout, the connection is retired (csClosed) unless the wire had
  ## settled (asyncdispatch always retires: the timed-out op stays on the socket).
  var results: seq[QueryResult]
  var totalRows: int32
  var lastTag: string
  # For multi-statement queries (e.g. "SELECT 1; SELECT 2"), the trace end hook
  # receives the aggregated row count and only the last command tag.
  withConnTracing(
    conn,
    onQueryStart,
    onQueryEnd,
    TraceQueryStartData(sql: sql, isExec: false),
    TraceQueryEndData,
    TraceQueryEndData(commandTag: lastTag, rowCount: totalRows),
  ):
    awaitOrInvalidate(
      conn, results, simpleQueryImpl(conn, sql), timeout, "simpleQuery timed out"
    )

    for r in results:
      totalRows += r.rowCount
      if r.commandTag.len > 0:
        lastTag = r.commandTag

  return results

# Liveness check

proc ping*(conn: PgConnection, timeout = ZeroDuration): Future[void] =
  ## Lightweight health check using an empty simple query.
  ## Sends Query("") -> expects EmptyQueryResponse + ReadyForQuery.
  ## On timeout, the connection is retired (csClosed) unless the wire had
  ## settled (asyncdispatch always retires: the timed-out op stays on the socket).
  proc perform(): Future[void] {.async.} =
    conn.checkReady()
    if not conn.isConnected():
      conn.markClosed()
      raise newException(PgUnavailableError, "Connection is not established")
    conn.markBusy()
    await conn.sendMsg(encodeQuery(""))

    conn.pumpUntilReady:
      case pumpMsg.kind
      of bmkEmptyQueryResponse: discard
      else: discard
    do:
      discard

  if timeout > ZeroDuration:
    proc withTimeout(): Future[void] {.async.} =
      try:
        await perform().wait(normalizeTimeout(timeout))
      except AsyncTimeoutError:
        conn.invalidateOnTimeout("Ping timed out")

    withTimeout()
  else:
    perform()

# Multi-host failover probe

proc bytesToString*(data: seq[byte]): string =
  result = newString(data.len)
  for i in 0 ..< data.len:
    result[i] = char(data[i])

proc probeBool(conn: PgConnection, sql, trueLiteral: string): Future[bool] {.async.} =
  ## Probe single value against ``trueLiteral``; raise if empty/NULL (fail host, don't default).
  let results = await conn.simpleQuery(sql)
  if results.len > 0 and results[0].rowCount > 0:
    let val = results[0].rows[0][0]
    if val.isSome:
      return bytesToString(val.get) == trueLiteral
  raise
    newException(PgConnectionError, "probe \"" & sql & "\" returned no usable result")

proc isPhysicalReplication*(config: ConnConfig): bool =
  ## Whether ``config`` opens a physical replication connection: its
  ## ``replication`` is true as the server's ``parse_bool`` reads it (any case,
  ## a prefix of ``true`` or ``yes``, ``on``, ``1``). The last one given wins,
  ## as on the server. Sibling-only: the hub does not re-export it.
  for (k, v) in config.extraParams:
    if k == "replication":
      let b = v.toLowerAscii
      result =
        b.len > 0 and ("true".startsWith(b) or "yes".startsWith(b)) or b in ["on", "1"]

proc isPhysicalReplicationConn(conn: PgConnection): bool =
  ## Physical replication cannot run ``SELECT``.
  conn.config.isPhysicalReplication

proc inRecovery(conn: PgConnection): Future[bool] {.async.} =
  ## Recovery state: ``in_hot_standby`` (PG14+) else ``pg_is_in_recovery()``;
  ## physical replication falls back to ``SHOW transaction_read_only`` (approximation).
  let ihs = conn.serverParams.getOrDefault("in_hot_standby", "")
  if ihs.len > 0:
    return ihs == "on"
  if conn.isPhysicalReplicationConn:
    return await conn.probeBool("SHOW transaction_read_only", "on")
  return await conn.probeBool("SELECT pg_catalog.pg_is_in_recovery()", "t")

proc isReadOnly(conn: PgConnection): Future[bool] {.async.} =
  ## Read-only state: ``default_transaction_read_only``/``in_hot_standby`` (PG14+, no query) else ``SHOW``.
  let dtro = conn.serverParams.getOrDefault("default_transaction_read_only", "")
  let ihs = conn.serverParams.getOrDefault("in_hot_standby", "")
  if dtro.len > 0 and ihs.len > 0:
    return dtro == "on" or ihs == "on"
  return await conn.probeBool("SHOW transaction_read_only", "on")

proc checkSessionAttrs*(
    conn: PgConnection, attrs: TargetSessionAttrs
): Future[bool] {.async.} =
  ## Check ``target_session_attrs`` (libpq semantics). ``tsaPreferStandby`` always
  ## matches standalone; failover handles preference. Raises on indeterminate probe.
  case attrs
  of tsaAny, tsaPreferStandby:
    return true
  of tsaReadWrite:
    return not await conn.isReadOnly()
  of tsaReadOnly:
    return await conn.isReadOnly()
  of tsaPrimary:
    return not await conn.inRecovery()
  of tsaStandby:
    return await conn.inRecovery()
