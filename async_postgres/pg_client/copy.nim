## COPY IN / COPY OUT via the simple-query protocol, including the streaming
## `copyInStream` / `copyOutStream` variants that move data through callbacks,
## and `copyInRows` / `copyOutRows`, which write and read typed rows in binary
## COPY.
##
## Internal module: not part of the public API. Import the `pg_client` hub instead.

import std/[options, typetraits]

import ../[async_backend, pg_protocol, pg_types]
import ../pg_connection/[types, buffer_io, simple_query]
import ../pg_types/[copy_rows, copy_out_rows]
import core, prepared, transaction

proc takeBufferedCopyInError(conn: PgConnection): ref PgQueryError =
  ## Consume complete messages already in the receive buffer and return the
  ## server's ErrorResponse, if one is buffered. Call only with no read in
  ## flight: `nextMessage` also sees the slot a background read reserves.
  while (let opt = conn.nextMessage(); opt.isSome):
    if opt.get.kind == bmkErrorResponse:
      return newPgQueryError(opt.get.errorFields)
  nil

proc pollCopyInError(
    conn: PgConnection, watch: RecvWatch
): Future[ref PgQueryError] {.async.} =
  ## Non-blocking check, between COPY IN batches, for an unsolicited server
  ## ErrorResponse aborting the COPY (constraint violation, disk full, …).
  ##
  ## Returns the error — in which case `watch` has been consumed and the caller
  ## must drain to ReadyForQuery and raise — or `nil`, leaving `watch` armed to
  ## keep watching. A transport failure on the background read is re-raised.
  ## Only ever parses after the in-flight read has settled, so it never reads
  ## the read's uninitialised buffer tail.
  if not watch.ready:
    return nil
  await watch.take()
  let err = conn.takeBufferedCopyInError()
  if err != nil:
    return err
  # Only a partial / non-error message buffered so far — resume watching.
  watch.rearm(conn)
  return nil

proc drainToReady(conn: PgConnection) {.async.} =
  ## Discard buffered/incoming backend messages until ReadyForQuery, commit the
  ## transaction status it carries, and return the connection to csReady. Used to
  ## resynchronise once a COPY has otherwise concluded (server abort, callback
  ## CopyFail response, callback-side COPY OUT error). A transport failure here is
  ## re-raised after `fillRecvBuf` has already marked the connection csClosed;
  ## callers that want to surface a previously captured error instead use
  ## `drainToReadyBestEffort`, which swallows that secondary failure.
  block drainLoop:
    while true:
      while (let opt = conn.nextMessage(); opt.isSome):
        let pumpMsg = opt.get
        if pumpMsg.kind == bmkReadyForQuery:
          conn.txStatus = pumpMsg.txStatus
          if conn.state != csClosed:
            conn.markReady()
          break drainLoop
      await conn.fillRecvBuf()

proc drainToReadyBestEffort(conn: PgConnection) {.async.} =
  ## `drainToReady`, but swallow a secondary transport failure so a previously
  ## captured error (a server abort or a callback failure) stays the one that is
  ## surfaced. A `CancelledError` still propagates — cancellation must never be
  ## swallowed.
  try:
    await conn.drainToReady()
  except CancelledError as e:
    raise e
  except CatchableError:
    discard

proc raiseBufferedCopyInAbort(conn: PgConnection) {.async.} =
  ## A server can abort in the same read as CopyInResponse. Those bytes are
  ## already buffered, and a background read would wait for data the server will
  ## not send again; call before arming the watch to raise that abort.
  let err = conn.takeBufferedCopyInError()
  if err != nil:
    await conn.drainToReadyBestEffort()
    raise err

proc drainLeftoverToReady(conn: PgConnection) {.async.} =
  ## Drain the protocol-violation ErrorResponse + ReadyForQuery that a
  ## non-standard backend may send after a server-aborted COPY when our
  ## CopyDone/CopyFail arrived after it left copy-in mode; leaving it buffered
  ## would desync the stream. No-op against PostgreSQL. Only blocks when a
  ## partial message is already buffered. Errors are swallowed so the original
  ## COPY error stays surfaced; cancellation propagates.
  try:
    while (let opt = conn.nextMessage(); opt.isSome):
      if opt.get.kind == bmkReadyForQuery:
        conn.txStatus = opt.get.txStatus
        return
    if conn.recvBufLen() > 0:
      await conn.drainToReadyBestEffort()
  except CancelledError as e:
    raise e
  except CatchableError:
    discard

proc abortCopyWatch(conn: PgConnection, watch: RecvWatch) =
  ## An unrecoverable transport failure (or a teardown) mid-COPY: abandon the
  ## in-flight watch read and mark the connection csClosed so the now
  ## protocol-desynced connection is never reused (the next caller must reconnect
  ## rather than see a misleading busy state). Call immediately before re-raising
  ## — on chronos `cancel` schedules the read's cancellation, so no further
  ## await / recvBuf access may run before unwinding. `cancel` is a no-op when the
  ## watch read has already been consumed.
  watch.cancel()
  conn.markClosed()

proc copyInRawImpl(
    conn: PgConnection, sql: string, data: seq[byte]
): Future[string] {.async.} =
  conn.checkReady()
  let msg = encodeQuery(sql)
  conn.markBusy()
  await conn.sendMsg(msg)

  var commandTag = ""
  # Server-abort error detected by pollCopyInError during the CopyData send
  # loop; kept separate from the pumps' own injected `queryError`.
  var abortError: ref PgQueryError

  # Outer block splits the two exits: CopyInResponse → continue to send;
  # ReadyForQuery fallthrough → return (template already raised any queryError).
  block waitCopyIn:
    conn.pumpUntilReady:
      case pumpMsg.kind
      of bmkCopyInResponse:
        break waitCopyIn
      of bmkCopyOutResponse:
        # Wrong direction; keep draining to ReadyForQuery, then raise there.
        if queryError == nil:
          queryError = newException(
            PgQueryError, "COPY IN got a COPY ... TO STDOUT statement; use copyOut"
          )
      of bmkRowDescription, bmkCommandComplete, bmkEmptyQueryResponse:
        # Not a COPY statement; keep draining to ReadyForQuery, then raise there.
        if queryError == nil:
          queryError = newException(
            PgQueryError, "COPY IN requires a COPY ... FROM STDIN statement"
          )
      else:
        discard
    do:
      discard

    return commandTag

  await conn.raiseBufferedCopyInAbort()

  # Send CopyData in batches, slicing from the input buffer, while watching for
  # an early server ErrorResponse so a doomed COPY stops streaming instead of
  # blindly sending the whole input and only learning of the failure after
  # CopyDone.
  const maxPayload = copyBatchSize - 5 # leave room for CopyData header
  conn.clearSendBuf()
  let watch = conn.startRecvWatch()
  var offset = 0
  try:
    while offset < data.len:
      let endIdx = min(offset + maxPayload - 1, data.len - 1)
      conn.appendCopyData(data.toOpenArray(offset, endIdx))
      offset = endIdx + 1
      if conn.sendBufLen >= copyBatchSize:
        await conn.sendBufMsg()
        conn.clearSendBuf()
        abortError = await conn.pollCopyInError(watch)
        if abortError != nil:
          conn.clearSendBuf()
          break
    if abortError == nil:
      # Final non-blocking abort check before CopyDone (mirrors the
      # callback-error path's final poll), so CopyDone is never a stray message.
      abortError = await conn.pollCopyInError(watch)
      if abortError == nil:
        # Flush remaining data + CopyDone in one send
        conn.appendCopyDone()
        await conn.sendBufMsg()
        conn.clearSendBuf()
  except CatchableError as e:
    # Transport failure mid-stream: the protocol is out of sync, so invalidate
    # the connection and surface the original error.
    conn.abortCopyWatch(watch)
    raise e

  if abortError != nil:
    # Server aborted the COPY mid-stream (already consumed by pollCopyInError):
    # the backend has left copy-in mode, so drain to ReadyForQuery and raise,
    # mirroring copyInStreamImpl. (The second pump cannot surface it.)
    conn.clearSendBuf()
    await conn.drainToReadyBestEffort()
    raise abortError

  # Settle the in-flight watch read before parsing: on normal completion it
  # carries the CommandComplete/ReadyForQuery response; on an early error it was
  # already consumed (`watch.pending` is false) and the remaining bytes drain
  # via fillRecvBuf.
  if watch.pending:
    await watch.take()

  # Wait for CommandComplete + ReadyForQuery
  try:
    conn.pumpUntilReady:
      case pumpMsg.kind
      of bmkCommandComplete:
        commandTag = pumpMsg.commandTag
      else:
        discard
    do:
      discard
  except PgQueryError as e:
    # Drain the stray protocol-violation response trailing a late CopyDone
    # after a server abort, so the connection stays usable.
    await conn.drainLeftoverToReady()
    raise e

  return commandTag

proc copyIn*(
    conn: PgConnection, sql: string, data: seq[byte], timeout: Duration = ZeroDuration
): Future[CommandResult] {.async.} =
  ## Execute COPY ... FROM STDIN with a single contiguous ``seq[byte]``.
  ## Avoids the copy that the ``openArray[byte]`` overload performs.
  ##
  ## A server-side abort (constraint violation, disk full, …) is detected
  ## between batches, so a doomed COPY stops streaming early and raises the
  ## server's ``PgQueryError`` instead of sending the whole input first.
  ##
  ## A statement that is not ``COPY ... FROM STDIN`` (e.g. ``COPY ... TO
  ## STDOUT`` or a plain query) raises ``PgQueryError`` instead of silently
  ## succeeding without sending any data.
  var tag: string
  withConnTracing(
    conn,
    onCopyStart,
    onCopyEnd,
    TraceCopyStartData(sql: sql, direction: tcdIn),
    TraceCopyEndData,
    TraceCopyEndData(commandTag: tag),
  ):
    awaitOrInvalidate(
      conn, tag, copyInRawImpl(conn, sql, data), timeout, "COPY IN timed out"
    )
  return initCommandResult(tag)

proc copyIn*(
    conn: PgConnection,
    sql: string,
    data: openArray[byte],
    timeout: Duration = ZeroDuration,
): Future[CommandResult] =
  ## Execute COPY ... FROM STDIN with a single contiguous buffer.
  ## Slices `data` into CopyData messages internally.
  ## Returns the command result (e.g. "COPY 5").
  let dataCopy = @data # copy openArray to seq before async boundary
  copyIn(conn, sql, dataCopy, timeout)

proc copyIn*(
    conn: PgConnection, sql: string, data: string, timeout: Duration = ZeroDuration
): Future[CommandResult] =
  ## Execute COPY ... FROM STDIN with text data as a string.
  ## Converts to bytes internally; avoids manual toOpenArrayByte.
  var bytes = newSeq[byte](data.len)
  if data.len > 0:
    bytes.writeBytesAt(0, data.toOpenArrayByte(0, data.high))
  copyIn(conn, sql, bytes, timeout)

proc copyIn*(
    conn: PgConnection,
    sql: string,
    data: seq[seq[byte]],
    timeout: Duration = ZeroDuration,
): Future[CommandResult] =
  ## Execute COPY ... FROM STDIN via simple query protocol.
  ## Concatenates chunks and delegates to the ``seq[byte]`` overload.
  ## Returns the command result (e.g. "COPY 5").
  var totalLen = 0
  for chunk in data:
    totalLen += chunk.len
  var combined = newSeq[byte](totalLen)
  var offset = 0
  for chunk in data:
    combined.writeBytesAt(offset, chunk)
    offset += chunk.len
  copyIn(conn, sql, combined, timeout)

proc copyInStreamImpl(
    conn: PgConnection, sql: string, callback: CopyInCallback
): Future[CopyInInfo] {.async.} =
  conn.checkReady()
  let msg = encodeQuery(sql)
  conn.markBusy()
  await conn.sendMsg(msg)

  var info = CopyInInfo()
  # Server-abort error detected by pollCopyInError during the CopyData send
  # loop; kept separate from the pumps' own injected `queryError`.
  var abortError: ref PgQueryError

  # Outer block splits the two exits; see `copyInRawImpl`.
  block waitCopyIn:
    conn.pumpUntilReady:
      case pumpMsg.kind
      of bmkCopyInResponse:
        info.format = pumpMsg.copyFormat
        info.columnFormats = pumpMsg.copyColumnFormats
        break waitCopyIn
      of bmkCopyOutResponse:
        # Wrong direction; keep draining to ReadyForQuery, then raise there.
        if queryError == nil:
          queryError = newException(
            PgQueryError,
            "COPY IN got a COPY ... TO STDOUT statement; use copyOutStream",
          )
      of bmkRowDescription, bmkCommandComplete, bmkEmptyQueryResponse:
        # Not a COPY statement; keep draining to ReadyForQuery, then raise there.
        if queryError == nil:
          queryError = newException(
            PgQueryError, "COPY IN requires a COPY ... FROM STDIN statement"
          )
      else:
        discard
    do:
      discard

    return info

  await conn.raiseBufferedCopyInAbort()

  # Pull data from the callback and send as CopyData in batches, watching for an
  # early server ErrorResponse so a doomed COPY stops pulling/streaming instead
  # of draining the whole callback and only failing after CopyDone.
  const batchThreshold = copyBatchSize
  var callbackError: ref CatchableError = nil
  conn.clearSendBuf()
  let watch = conn.startRecvWatch()
  try:
    while true:
      var chunk: seq[byte]
      try:
        chunk = await callback()
        if chunk.len == 0:
          break
        conn.appendCopyData(chunk)
      except CancelledError as e:
        # Cancellation (e.g. a `wait()`-driven timeout tearing down the stream)
        # is not a recoverable callback failure: let it reach the outer handler,
        # which abandons the watch read and invalidates the connection rather
        # than attempting CopyFail on a future that is being unwound.
        raise e
      except CatchableError as e:
        # A callback failure — or a local error encoding its chunk (e.g. an
        # oversized chunk that overflows the CopyData length field) — is
        # recoverable: the transport is still healthy, so CopyFail can abort the
        # COPY cleanly (handled below). Only these errors take this path —
        # transport failures must not be sent CopyFail.
        callbackError = e
        break
      if conn.sendBufLen >= batchThreshold:
        await conn.sendBufMsg()
        conn.clearSendBuf()
        abortError = await conn.pollCopyInError(watch)
        if abortError != nil:
          break
  except CatchableError as e:
    # Transport failure on the send or on the background watch read
    # (`pollCopyInError` re-raises those). The recv side is already gone, so
    # attempting CopyFail would only raise a secondary send error and mask the
    # real failure — abandon the watch read, invalidate the connection and
    # surface the original error.
    conn.abortCopyWatch(watch)
    raise e

  if abortError != nil:
    # Server aborted the COPY mid-stream (already detected; watch consumed). In
    # the simple-query protocol the backend has left copy-in mode and will emit
    # ReadyForQuery, so neither CopyDone nor CopyFail is needed — drain and raise.
    # If the transport dies before the drain reaches ReadyForQuery the connection
    # is already csClosed; surface the server's error, not that secondary failure.
    conn.clearSendBuf()
    await conn.drainToReadyBestEffort()
    raise abortError
  elif callbackError != nil:
    # The callback raised. Flushing pending data is pointless, but before
    # sending CopyFail check whether the server already aborted the COPY in the
    # window between the last `pollCopyInError` rearm and the raise: if it did,
    # the backend has left copy-in mode and a CopyFail would be a stray message
    # that desyncs the stream, so drain the abort and surface the server's error
    # instead of the callback's.
    conn.clearSendBuf()
    try:
      abortError = await conn.pollCopyInError(watch)
    except CatchableError as e:
      # `pollCopyInError` re-raises a transport failure on the watch read. The
      # recv side is gone, so (like the outer handler and copyInRawImpl) abandon
      # the watch read, invalidate the connection and surface the transport
      # failure rather than attempting CopyFail.
      conn.abortCopyWatch(watch)
      raise e
    if abortError != nil:
      # Backend already left copy-in mode; drain its abort and surface the
      # server's error, preferring it over a secondary transport failure here.
      await conn.drainToReadyBestEffort()
      raise abortError
    # Transport healthy and the backend still in copy-in mode: abort cleanly.
    try:
      await conn.sendMsg(encodeCopyFail(callbackError.msg))
    except CatchableError as e:
      # Transport is gone before CopyFail was delivered; invalidate the
      # connection and surface the transport failure.
      conn.abortCopyWatch(watch)
      raise e
    # CopyFail was sent; fold the in-flight watch read to receive its response
    # and drain. `take` consumes the watch read here, so on failure there is
    # nothing left to abandon — just invalidate the connection. If the transport
    # dies the abort was already delivered, so surface the original callback error
    # rather than the secondary transport failure.
    try:
      if watch.pending:
        await watch.take()
      await conn.drainToReady()
      # Drain any protocol-violation response trailing a stray CopyFail sent
      # after the backend had already left copy-in mode.
      await conn.drainLeftoverToReady()
    except CancelledError as e:
      # Cancellation tears the operation down: invalidate and propagate it rather
      # than masking it with the callback error.
      conn.markClosed()
      raise e
    except CatchableError:
      conn.markClosed()
      raise callbackError
    raise callbackError
  else:
    # Normal completion: final non-blocking abort check before CopyDone
    # (mirrors the callback-error path's final poll).
    try:
      abortError = await conn.pollCopyInError(watch)
    except CatchableError as e:
      # Transport failure on the background watch read: the recv side is gone,
      # so abandon the watch read, invalidate the connection and surface the
      # transport failure.
      conn.abortCopyWatch(watch)
      raise e
    if abortError != nil:
      conn.clearSendBuf()
      await conn.drainToReadyBestEffort()
      raise abortError
    # Flush remaining data + CopyDone in one send
    conn.appendCopyDone()
    try:
      await conn.sendBufMsg()
    except CatchableError as e:
      # Transport failure on the final CopyDone flush: the protocol is out of
      # sync, so abandon the watch read, invalidate the connection and surface
      # the original error. Mirrors copyInRawImpl and the outer handler.
      conn.abortCopyWatch(watch)
      raise e
    conn.clearSendBuf()

  # Settle the in-flight watch read (normal completion) before parsing.
  if watch.pending:
    await watch.take()

  # Wait for CommandComplete + ReadyForQuery
  try:
    conn.pumpUntilReady:
      case pumpMsg.kind
      of bmkCommandComplete:
        info.commandTag = pumpMsg.commandTag
      else:
        discard
    do:
      discard
  except PgQueryError as e:
    # Drain the stray protocol-violation response trailing a late CopyDone
    # after a server abort, so the connection stays usable.
    await conn.drainLeftoverToReady()
    raise e

  return info

proc copyInStream*(
    conn: PgConnection,
    sql: string,
    callback: CopyInCallback,
    timeout: Duration = ZeroDuration,
): Future[CopyInInfo] {.async.} =
  ## Execute COPY ... FROM STDIN via simple query protocol, streaming data
  ## from ``callback``. The callback is called repeatedly; returning an empty
  ## ``seq[byte]`` signals EOF. If the callback raises, CopyFail is sent and
  ## the connection returns to csReady.
  ##
  ## Oversized chunk raises ``PgTypeError`` via CopyFail.
  ##
  ## If the server aborts the COPY (constraint violation, disk full, …) while
  ## the client is still streaming, the error is detected between batches and
  ## the COPY stops pulling from ``callback`` instead of draining it in full;
  ## the server's ``PgQueryError`` is then raised. Detection is best-effort —
  ## an error arriving mid-batch only surfaces after the current batch — so a
  ## doomed COPY is bounded by one batch of extra streaming, not the whole input.
  ## On timeout, the connection is retired (csClosed) unless the wire had
  ## settled (asyncdispatch always retires: the timed-out op stays on the socket).
  ##
  ## A statement that is not ``COPY ... FROM STDIN`` raises ``PgQueryError``
  ## instead of silently succeeding without pulling from ``callback``.
  var info: CopyInInfo
  withConnTracing(
    conn,
    onCopyStart,
    onCopyEnd,
    TraceCopyStartData(sql: sql, direction: tcdIn),
    TraceCopyEndData,
    TraceCopyEndData(commandTag: info.commandTag),
  ):
    awaitOrInvalidate(
      conn,
      info,
      copyInStreamImpl(conn, sql, callback),
      timeout,
      "COPY IN stream timed out",
    )
  return info

declareAsyncCallback(
  CopyInRowsCallback[T],
  proc(): Future[seq[T]],
  "Callback supplying the next batch of rows to `copyInRowsStream`. Return an empty seq to finish.",
)

template makeCopyInRowsCallback*(T: typedesc, body: untyped): CopyInRowsCallback[T] =
  ## Create a ``CopyInRowsCallback[T]`` that works with both asyncdispatch and
  ## chronos. ``body`` must evaluate to ``seq[T]``; an empty one finishes.
  ##
  ## .. code-block:: nim
  ##   var page = 0
  ##   let cb = makeCopyInRowsCallback(User):
  ##     inc page
  ##     await fetchUsers(page) # empty past the last page
  ##   discard await conn.copyInRowsStream("users", cb)
  when hasChronos:
    CopyInRowsCallback[T](
      proc(): Future[seq[T]] {.async: (raises: [CatchableError]).} =
        body
    )
  else:
    CopyInRowsCallback[T](
      proc(): Future[seq[T]] {.async.} =
        body
    )

type CopyRowsPlanner = proc(
  fields: seq[FieldDescription]
): (CopyRowsPlan, CopyInCallback) {.gcsafe, raises: [CatchableError].}
  ## The plan for the target's described columns and the callback streaming
  ## the rows by it.

const rowsChunkCap = copyBatchSize + 65536
  ## Headroom for the row that crosses `copyBatchSize`.

proc describeColumns(
    conn: PgConnection, sql: string
): Future[seq[FieldDescription]] {.async.} =
  ## Describe ``sql`` as the unnamed statement, traced as a prepare.
  conn.checkReady()
  var stmt: PreparedStatement
  withConnTracing(
    conn,
    onPrepareStart,
    onPrepareEnd,
    TracePrepareStartData(name: "", sql: sql),
    TracePrepareEndData,
    TracePrepareEndData(),
  ):
    stmt = await conn.describeImpl("", sql)
  return stmt.fields

proc enumTypes(conn: PgConnection, oids: seq[int32]): Future[seq[int32]] {.async.} =
  ## Those of ``oids`` that are enum types.
  var list = ""
  for oid in oids:
    if list.len > 0:
      list.add(',')
    list.add($cast[uint32](oid))
  # As int4, an OID past 2^31 comes back negative, as Describe reports it.
  let res = await conn.simpleQuery(
    "SELECT oid::pg_catalog.int4 FROM pg_catalog.pg_type WHERE typtype = 'e' AND " &
      "oid = ANY ('{" & list & "}'::pg_catalog.oid[])"
  )
  var enums: seq[int32]
  for row in res[0].rows:
    enums.add(row.getInt(0))
  return enums

proc copyInRowsSteps(
    conn: PgConnection, target, selected: string, planner: CopyRowsPlanner
): Future[CommandResult] {.async.} =
  ## Describe ``target``, check the plan against it, then COPY the rows.
  let fields = await conn.describeColumns("SELECT " & selected & " FROM " & target)
  let (plan, callback) = planner(fields)
  if plan.enumChecks.len > 0:
    var oids: seq[int32]
    for c in plan.enumChecks:
      oids.add(c.oid)
    let enums = await conn.enumTypes(oids)
    plan.checkEnumColumns(enums)
  var sql = "COPY " & target & " ("
  for i, n in plan.columns:
    if i > 0:
      sql.add(", ")
    sql.add(quoteIdentifier(n))
  sql.add(") FROM STDIN (FORMAT binary)")
  let info = await conn.copyInStream(sql, callback)
  return initCommandResult(info.commandTag)

proc copyInRowsImpl(
    conn: PgConnection,
    table, schema: string,
    columns: seq[string],
    positional: bool,
    planner: CopyRowsPlanner,
): Future[CommandResult] {.async.} =
  if positional and columns.len == 0:
    raise newException(
      PgTypeError, "copyInRows: rows without field names need the columns named"
    )
  checkNoNul(table, "table name")
  checkNoNul(schema, "schema name")
  for i, c in columns:
    checkNoNul(c, "column name")
    if c in columns.toOpenArray(0, i - 1):
      raise newException(PgTypeError, "copyInRows: column \"" & c & "\" is named twice")
  var target = quoteIdentifier(table)
  if schema.len > 0:
    target = quoteIdentifier(schema) & "." & target
  var selected = ""
  if columns.len == 0:
    selected = "*"
  for i, c in columns:
    if i > 0:
      selected.add(", ")
    selected.add(quoteIdentifier(c))
  conn.checkReady()
  if conn.txStatus != tsIdle:
    return await conn.copyInRowsSteps(target, selected, planner)
  # Hold the Describe's lock, which pins the column types, until the COPY.
  var res: CommandResult
  conn.withTransaction:
    res = await conn.copyInRowsSteps(target, selected, planner)
  return res

proc copyInRowsTimed(
    conn: PgConnection,
    table, schema: string,
    columns: seq[string],
    positional: bool,
    planner: CopyRowsPlanner,
    timeout: Duration,
): Future[CommandResult] {.async.} =
  var res: CommandResult
  awaitOrInvalidate(
    conn,
    res,
    copyInRowsImpl(conn, table, schema, columns, positional, planner),
    timeout,
    "COPY IN timed out",
  )
  return res

proc copyInRowsStream*[T: object | tuple | ref object](
    conn: PgConnection,
    table: string,
    callback: CopyInRowsCallback[T],
    columns: openArray[string] = [],
    schema = "",
    timeout: Duration = ZeroDuration,
): Future[CommandResult] =
  ## `copyInRows`, pulling rows from ``callback`` in batches until it returns
  ## an empty one, gathered into sends of about 256 KiB.
  ##
  ## ``callback`` is first called once the columns are checked and the COPY
  ## has started. If it raises, the COPY is aborted as for an unwritable
  ## value and its error is raised; row indexes in errors count across batches.
  let given = columns.len > 0
  let planner: CopyRowsPlanner = proc(
      fields: seq[FieldDescription]
  ): (CopyRowsPlan, CopyInCallback) =
    let plan = planCopyRows[T](fields, given)
    var batch: seq[T]
    var next, base = 0
    var started, finished = false
    let pull = makeCopyInCallback:
      var buf: seq[byte]
      if not finished:
        buf = newSeqOfCap[byte](rowsChunkCap)
        if not started:
          buf.addCopyBinaryHeader()
          started = true
        while buf.len < copyBatchSize:
          if next == batch.len:
            base += batch.len
            next = 0
            batch = await callback()
            if batch.len == 0:
              buf.addCopyBinaryTrailer()
              finished = true
              break
          encodeCopyRows(buf, batch, next, plan, copyBatchSize, base)
      buf
    (plan, pull)
  copyInRowsTimed(
    conn, table, schema, @columns, T is tuple and not isNamedTuple(T), planner, timeout
  )

proc copyInRows*[T: object | tuple | ref object](
    conn: PgConnection,
    table: string,
    rows: sink seq[T],
    columns: openArray[string] = [],
    schema = "",
    timeout: Duration = ZeroDuration,
): Future[CommandResult] =
  ## Write ``rows`` to ``table`` with ``COPY ... FROM STDIN (FORMAT binary)``;
  ## ``affectedRows`` is the number of rows written.
  ##
  ## Each field goes to the column its name matches by ``to``'s rules
  ## (``createdAt`` writes ``created_at``; ``pgColumn``, ``pgSkip``). Without
  ## ``columns`` every field must match a column; with them, each column must
  ## be matched and other fields are skipped. An unnamed tuple writes
  ## ``columns`` by position. ``table`` and ``schema`` are quoted: pass a
  ## schema in ``schema``, not as ``"schema.table"``.
  ##
  ## Binary COPY would read a mismatched payload as another value, so each
  ## field's type is checked against a Describe of the target first; outside
  ## a transaction both run in one. A field of type ``F`` may be written to:
  ##
  ## - ``int`` / ``int16`` / ``int32`` / ``int64``: smallint, integer, bigint
  ##   or numeric; a value out of the column's range fails.
  ## - ``float32`` / ``float64``: real or double precision; a value that
  ##   overflows real or underflows to 0 fails.
  ## - ``bool``: boolean. ``seq[byte]``: bytea.
  ## - ``string``: text, varchar, char(n), name, json, jsonb, xml, uuid (its
  ##   text form) or numeric (a plain decimal).
  ## - ``DateTime``: timestamp (its UTC wall clock), timestamptz (its instant,
  ##   whatever the session ``TimeZone``) or date (its UTC calendar day).
  ## - ``JsonNode``: json or jsonb.
  ## - an enum without a ``toPgBinaryParam``: its ``$`` label (not its
  ##   ``toPgParam``), to text, varchar, char(n), name or an enum type.
  ## - ``seq`` of an integer type or ``DateTime``, or of ``Option`` of one:
  ##   an array of any of the column types above for the element.
  ## - ``Option[F]``: as ``F``, ``none`` as NULL.
  ## - a type with a ``toPgBinaryParam``: a column of the type it encodes,
  ##   any text type for a text type, any text array type for a text array.
  ## - a distinct type without one (a domain): as its base type, not through
  ##   its ``toPgParam``.
  ##
  ## Composite types, arrays of enums, hstore and arrays of ranges are not
  ## supported, nor are strings for types outside PostgreSQL's own.
  ##
  ## A mismatch raises ``PgTypeError`` before the COPY. A value that cannot be
  ## written (out of range, uninitialized ``DateTime``, ``nil`` row) aborts it
  ## with CopyFail, writing no row and leaving the connection usable, and
  ## raises ``PgTypeError`` naming the row, field and column. On timeout the
  ## connection is retired unless the wire had settled, and always inside a
  ## transaction this call opened.
  ##
  ## .. code-block:: nim
  ##   type User = object
  ##     id {.pgSkip.}: int64
  ##     name: string
  ##     createdAt: DateTime
  ##
  ##   let res = await conn.copyInRows("users", users)
  ##   echo res.affectedRows
  var rows = rows
  var sent = false
  let callback = makeCopyInRowsCallback(T):
    if sent:
      newSeq[T]()
    else:
      sent = true
      move rows
  copyInRowsStream(conn, table, callback, columns, schema, timeout)

proc copyOutImpl(conn: PgConnection, sql: string): Future[CopyResult] {.async.} =
  conn.checkReady()
  let msg = encodeQuery(sql)
  conn.markBusy()
  await conn.sendMsg(msg)

  var cr = CopyResult()
  var sawCopyOut = false

  conn.pumpUntilReady:
    case pumpMsg.kind
    of bmkCopyOutResponse:
      sawCopyOut = true
      cr.format = pumpMsg.copyFormat
      cr.columnFormats = pumpMsg.copyColumnFormats
    of bmkCopyInResponse:
      # Wrong direction: the backend waits for our CopyData, so send
      # CopyFail before draining — a plain drain would deadlock.
      if queryError == nil:
        queryError = newException(
          PgQueryError, "COPY OUT got a COPY ... FROM STDIN statement; use copyIn"
        )
      try:
        await conn.sendMsg(encodeCopyFail("COPY OUT got a COPY FROM STDIN statement"))
      except CatchableError as e:
        # CopyFail undelivered: protocol out of sync, invalidate.
        conn.markClosed()
        raise e
    of bmkCopyData:
      cr.data.add(move(pumpMsg.copyData))
    of bmkCopyDone:
      discard
    of bmkRowDescription, bmkEmptyQueryResponse:
      # Not a COPY statement; keep draining to ReadyForQuery, then raise there.
      if queryError == nil:
        queryError =
          newException(PgQueryError, "COPY OUT requires a COPY ... TO STDOUT statement")
    of bmkCommandComplete:
      if sawCopyOut:
        cr.commandTag = pumpMsg.commandTag
      elif queryError == nil:
        # Completed without entering copy-out mode (e.g. INSERT/SET).
        queryError =
          newException(PgQueryError, "COPY OUT requires a COPY ... TO STDOUT statement")
    else:
      discard
  do:
    discard

  return cr

proc copyOut*(
    conn: PgConnection, sql: string, timeout: Duration = ZeroDuration
): Future[CopyResult] {.async.} =
  ## Execute COPY ... TO STDOUT via simple query protocol.
  ## Collects all CopyData messages and returns them in a CopyResult, so the
  ## whole output is held in memory; use ``copyOutStream`` for large exports.
  ## On timeout, the connection is retired (csClosed) unless the wire had
  ## settled (asyncdispatch always retires: the timed-out op stays on the socket).
  ##
  ## A statement that is not ``COPY ... TO STDOUT`` raises ``PgQueryError``;
  ## a ``COPY ... FROM STDIN`` statement is aborted with CopyFail instead of
  ## deadlocking.
  var cr: CopyResult
  withConnTracing(
    conn,
    onCopyStart,
    onCopyEnd,
    TraceCopyStartData(sql: sql, direction: tcdOut),
    TraceCopyEndData,
    TraceCopyEndData(commandTag: cr.commandTag),
  ):
    awaitOrInvalidate(conn, cr, copyOutImpl(conn, sql), timeout, "COPY OUT timed out")
  return cr

proc copyOutStreamImpl(
    conn: PgConnection, sql: string, callback: CopyOutCallback
): Future[CopyOutInfo] {.async.} =
  conn.checkReady()
  let msg = encodeQuery(sql)
  conn.markBusy()
  await conn.sendMsg(msg)

  var info = CopyOutInfo()
  var sawCopyOut = false

  conn.pumpUntilReady:
    case pumpMsg.kind
    of bmkCopyOutResponse:
      sawCopyOut = true
      info.format = pumpMsg.copyFormat
      info.columnFormats = pumpMsg.copyColumnFormats
    of bmkCopyInResponse:
      # Wrong direction: the backend waits for our CopyData, so send
      # CopyFail before draining — a plain drain would deadlock.
      if queryError == nil:
        queryError = newException(
          PgQueryError, "COPY OUT got a COPY ... FROM STDIN statement; use copyInStream"
        )
      try:
        await conn.sendMsg(encodeCopyFail("COPY OUT got a COPY FROM STDIN statement"))
      except CatchableError as e:
        # CopyFail undelivered: protocol out of sync, invalidate.
        conn.markClosed()
        raise e
    of bmkCopyData:
      if queryError != nil:
        # Misuse error pending; don't feed a doomed callback.
        continue
      try:
        await callback(move(pumpMsg.copyData))
      except CancelledError as e:
        # Cancellation tears the operation down; do not run the recovery
        # drain (more I/O on a future being unwound). The COPY OUT is left
        # mid-stream so the protocol is out of sync — invalidate the
        # connection (the next caller must reconnect rather than see a
        # misleading busy state) and propagate the cancellation as-is.
        conn.markClosed()
        raise e
      except CatchableError as e:
        # The callback raised. Drain remaining messages until ReadyForQuery
        # to keep the protocol in sync, then re-raise the callback error. If
        # the transport dies during the drain, `fillRecvBuf` has already
        # invalidated the connection (csClosed); surface the original
        # callback error rather than that secondary transport failure.
        await conn.drainToReadyBestEffort()
        raise e
    of bmkCopyDone:
      discard
    of bmkRowDescription, bmkEmptyQueryResponse:
      # Not a COPY statement; keep draining to ReadyForQuery, then raise there.
      if queryError == nil:
        queryError =
          newException(PgQueryError, "COPY OUT requires a COPY ... TO STDOUT statement")
    of bmkCommandComplete:
      if sawCopyOut:
        info.commandTag = pumpMsg.commandTag
      elif queryError == nil:
        # Completed without entering copy-out mode (e.g. INSERT/SET).
        queryError =
          newException(PgQueryError, "COPY OUT requires a COPY ... TO STDOUT statement")
    else:
      discard
  do:
    discard

  return info

proc copyOutStream*(
    conn: PgConnection,
    sql: string,
    callback: CopyOutCallback,
    timeout: Duration = ZeroDuration,
): Future[CopyOutInfo] {.async.} =
  ## Execute COPY ... TO STDOUT via simple query protocol, streaming each
  ## CopyData chunk through `callback`. The callback is awaited, providing
  ## natural TCP backpressure.
  ##
  ## If the callback raises, COPY OUT has no client->server abort (CopyFail is
  ## COPY IN only), so the remaining CopyData is drained up to ReadyForQuery to
  ## keep the protocol in sync; the connection returns to csReady and stays
  ## usable, and the callback's error is then re-raised. Because the server
  ## still streams the whole result before ReadyForQuery, a callback failure on
  ## an early chunk of a large COPY can mean draining a substantial amount of
  ## data before the error surfaces — cancel the query out-of-band (`cancel`)
  ## if you need to abort a large COPY OUT promptly. On timeout the connection
  ## is retired (csClosed) unless the wire had settled (asyncdispatch always
  ## retires: the timed-out op stays on the socket).
  ##
  ## A statement that is not ``COPY ... TO STDOUT`` raises ``PgQueryError``
  ## without invoking ``callback``; ``COPY ... FROM STDIN`` is aborted with
  ## CopyFail instead of deadlocking.
  var info: CopyOutInfo
  withConnTracing(
    conn,
    onCopyStart,
    onCopyEnd,
    TraceCopyStartData(sql: sql, direction: tcdOut),
    TraceCopyEndData,
    TraceCopyEndData(commandTag: info.commandTag),
  ):
    awaitOrInvalidate(
      conn,
      info,
      copyOutStreamImpl(conn, sql, callback),
      timeout,
      "COPY OUT stream timed out",
    )
  return info

declareAsyncCallback(
  CopyOutRowsCallback[T],
  proc(rows: seq[T]): Future[void],
  "Callback receiving each batch of rows from `copyOutRowsStream`.",
)

template makeCopyOutRowsCallback*(T: typedesc, body: untyped): CopyOutRowsCallback[T] =
  ## Create a ``CopyOutRowsCallback[T]`` that works with both asyncdispatch and
  ## chronos. Inside ``body``, the rows are available as ``batch: seq[T]``.
  ##
  ## .. code-block:: nim
  ##   let cb = makeCopyOutRowsCallback(User):
  ##     for u in batch:
  ##       echo u.name
  ##   discard await conn.copyOutRowsStream("SELECT id, name FROM users", cb)
  when hasChronos:
    CopyOutRowsCallback[T](
      proc(batch {.inject.}: seq[T]) {.async: (raises: [CatchableError]).} =
        body
    )
  else:
    CopyOutRowsCallback[T](
      proc(batch {.inject.}: seq[T]) {.async.} =
        body
    )

template chunkCallback(body: untyped): CopyOutCallback =
  ## ``makeCopyOutCallback`` for generic bodies, where an injected ``data``
  ## would bind to the ``data`` procs in scope instead.
  when hasChronos:
    CopyOutCallback(
      proc(chunk {.inject.}: sink seq[byte]) {.async: (raises: [CatchableError]).} =
        body
    )
  else:
    CopyOutCallback(
      proc(chunk {.inject.}: sink seq[byte]) {.async.} =
        body
    )

type
  CopyOutRowsPlan = object
    reader: CopyOutRowsReader ## For the query's described columns.
    callback: CopyOutCallback ## Decodes the rows with ``reader``.
    cols: seq[int] ## Per field, its column (see ``resolveRowColumns``).
    stringCols: seq[int] ## Columns read with ``getStr``.

  CopyOutRowsPlanner = proc(fields: seq[FieldDescription]): CopyOutRowsPlan {.
    gcsafe, raises: [CatchableError]
  .}

proc planCopyOut[T](fields: seq[FieldDescription]): CopyOutRowsPlan =
  ## The reader for ``fields`` with ``T``'s fields matched to them.
  result.reader = newCopyOutRowsReader(fields)
  result.reader.resolveCopyColumns(T, result.cols)
  result.reader.checkColumnTypes(T, result.cols)
  result.stringCols = result.reader.stringColumns(T, result.cols)

func copyOutSql(sql: string): string =
  ## ``COPY (sql) TO STDOUT (FORMAT binary)``. Run only once a Describe has
  ## parsed ``sql`` as one statement. Trailing ``;`` and whitespace are cut
  ## without lexing, which cannot know how ``standard_conforming_strings``
  ## reads ``\'``; a quote ending at the last ``;`` would be unclosed.
  var last = sql.len
  while last > 0 and sql[last - 1] in {';', ' ', '\t', '\n', '\r', '\f', '\v'}:
    dec last
  # The newline ends a trailing line comment.
  "COPY (" & sql[0 ..< last] & "\n) TO STDOUT (FORMAT binary)"

proc copyOutRowsSteps(
    conn: PgConnection, sql: string, planner: CopyOutRowsPlanner
): Future[CommandResult] {.async.} =
  ## Describe ``sql``, match the row type to it, then COPY the rows out.
  let fields = await conn.describeColumns(sql)
  if fields.len == 0:
    raise newException(
      PgTypeError,
      "copyOutRows: the query returns no columns (a statement without RETURNING, " &
        "or a SELECT with no target list?)",
    )
  let plan = planner(fields)
  let candidates = plan.reader.enumCandidates(plan.stringCols)
  let enums =
    if candidates.len > 0:
      await conn.enumTypes(candidates)
    else:
      newSeq[int32]()
  plan.reader.checkStringColumns(plan.stringCols, enums)
  let info = await conn.copyOutStream(copyOutSql(sql), plan.callback)
  if not plan.reader.finished:
    raise newException(
      PgProtocolError, "binary COPY OUT: the stream ended before its trailer"
    )
  return initCommandResult(info.commandTag)

proc copyOutRowsImpl(
    conn: PgConnection, sql: string, planner: CopyOutRowsPlanner
): Future[CommandResult] {.async.} =
  checkNoNul(sql, "query")
  conn.checkReady()
  if conn.txStatus != tsIdle:
    return await conn.copyOutRowsSteps(sql, planner)
  # Hold the Describe's locks, which pin a relation's column types, until
  # the COPY. A function's result type is not locked.
  var res: CommandResult
  conn.withTransaction:
    res = await conn.copyOutRowsSteps(sql, planner)
  return res

proc copyOutRowsTimed(
    conn: PgConnection, sql: string, planner: CopyOutRowsPlanner, timeout: Duration
): Future[CommandResult] {.async.} =
  var res: CommandResult
  awaitOrInvalidate(
    conn, res, copyOutRowsImpl(conn, sql, planner), timeout, "COPY OUT timed out"
  )
  return res

proc copyOutRowsStream*[T: object | tuple | ref object](
    conn: PgConnection,
    sql: string,
    callback: CopyOutRowsCallback[T],
    timeout: Duration = ZeroDuration,
): Future[CommandResult] =
  ## `copyOutRows`, handing the rows to ``callback`` in batches of about
  ## 256 KiB on the wire instead of collecting them; ``affectedRows`` is the
  ## number of rows read. A batch waits for its 256 KiB or the end of the
  ## rows, so a query that yields rows slowly reaches ``callback`` late.
  ##
  ## ``callback`` is awaited before more rows are read. If it raises, the
  ## rest of the COPY is drained as for ``copyOutStream`` and its error is
  ## raised.
  ##
  ## Outside a transaction, any error rolls back the transaction this call
  ## opened, so a data-modifying statement is undone even after its rows
  ## reached ``callback``. Open a transaction around the call to decide that.
  let planner: CopyOutRowsPlanner = proc(
      fields: seq[FieldDescription]
  ): CopyOutRowsPlan =
    var plan = planCopyOut[T](fields)
    let reader = plan.reader
    var cols = plan.cols
    var batch: seq[T]
    var bytes = 0
    let push = chunkCallback:
      bytes += chunk.len
      reader.feed(chunk)
      while reader.next():
        batch.add(reader.decodeCopyRow(T, cols))
      if batch.len > 0 and (bytes >= copyBatchSize or reader.finished):
        bytes = 0
        await callback(move batch)
        batch = @[]
    plan.callback = push
    plan
  copyOutRowsTimed(conn, sql, planner, timeout)

proc copyOutRows*[T: object | tuple | ref object](
    conn: PgConnection, sql: string, _: typedesc[T], timeout: Duration = ZeroDuration
): Future[seq[T]] {.async.} =
  ## Read the rows of the query ``sql`` as ``T`` with ``COPY (sql) TO STDOUT
  ## (FORMAT binary)``. ``sql`` is a ``SELECT``, ``VALUES``, ``TABLE`` or a
  ## data-modifying statement with ``RETURNING``, without parameters.
  ##
  ## Each row is read as ``to(row, T)`` reads a query's, with every column in
  ## binary as under ``rfBinary``: a column only the text format can read
  ## (an array over a domain, for one) raises ``PgTypeError``. ``sql`` is
  ## described first, so these raise before the COPY: a field that matches
  ## no column; a scalar field (an integer, float, ``bool``, ``DateTime``,
  ## ``JsonNode``, ``seq[byte]``, ``PgNumeric``, ...) over a column type its
  ## accessor refuses; a string field over a column ``getStr`` cannot render
  ## from binary (``regclass``, ``uuid``, ``json``, ``float8``, ``bytea``, an
  ## extension type such as ``hstore``), which needs a cast to text in the
  ## query. Other fields (a user ``get``, arrays, ranges, composites) are
  ## checked on the first row, after the statement has run.
  ## Outside a transaction both run in one, which keeps the types of a
  ## table's or view's columns from changing in between; a function's result
  ## type is not held, and binary COPY carries no column types to check it
  ## by. A trailing ``;`` is dropped, but not one followed by a comment.
  ##
  ## An error reading a row names it. COPY OUT cannot be aborted
  ## from the client, so the rest of the rows are drained first and the
  ## connection stays usable; cancel the query out of band (``cancel``) to
  ## stop a large one sooner. On timeout the connection is retired unless the
  ## wire had settled, and always inside a transaction this call opened.
  ## Use ``copyOutRowsStream`` not to hold every row in memory.
  ##
  ## .. code-block:: nim
  ##   type User = object
  ##     id: int64
  ##     name: string
  ##     createdAt: DateTime
  ##
  ##   let users = await conn.copyOutRows(
  ##     "SELECT id, name, created_at FROM users", User)
  var all: seq[T]
  let planner: CopyOutRowsPlanner = proc(
      fields: seq[FieldDescription]
  ): CopyOutRowsPlan =
    var plan = planCopyOut[T](fields)
    let reader = plan.reader
    var cols = plan.cols
    plan.callback = chunkCallback:
      reader.feed(chunk)
      while reader.next():
        all.add(reader.decodeCopyRow(T, cols))
    plan
  discard await copyOutRowsTimed(conn, sql, planner, timeout)
  return all
