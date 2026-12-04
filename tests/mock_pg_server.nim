## In-process PostgreSQL wire-protocol mock server.
##
## Starts a TCP listener on 127.0.0.1 (or a given host, e.g. ``::1``) with an
## ephemeral port and lets test code script arbitrary byte sequences back to a
## real `PgConnection`. Used to exercise code paths that a real PostgreSQL
## server would never reproduce on demand: mid-message disconnects, malformed
## responses, truncated frames, stalled senders, etc.
##
## Works with both `chronos` and `asyncdispatch` via the same unified API.
## The chronos and asyncdispatch branches expose identical `MockServer` /
## `MockClient` types and procs so tests can be backend-agnostic.

import std/heapqueue

import ../async_postgres/[async_backend, pg_connection, pg_errors, pg_protocol]

when hasAsyncDispatch:
  from std/monotimes import getMonoTime, ticks
  from std/os import sleep

proc farTimerCount*(): int =
  ## Timers queued on the event loop and due over a day out, including
  ## chronos' cleared ones: those stay queued until they come due. Nearer ones
  ## earlier tests left can come due mid-test.
  when hasChronos:
    let horizon = Moment.now() + hours(24)
    let loop = getThreadDispatcher()
    for i in 0 ..< loop.timers.len:
      if loop.timers[i].finishAt > horizon:
        inc result
  else:
    let horizon = getMonoTime().ticks + int64(hours(24))
    let loop = getGlobalDispatcher()
    for i in 0 ..< loop.timers.len:
      if loop.timers[i].finishAt.ticks > horizon:
        inc result

proc holdTimer*(): Future[void] =
  ## A timer pending for a minute, as a running server always has one. chronos
  ## drops a cleared timer only from the head of the queue, so one due later
  ## stays queued behind this; without it, `farTimerCount` misses that leak.
  sleepAsync(seconds(60))

when hasAsyncDispatch:
  proc blockPast*(deadline: Moment) =
    ## Block the event loop until `deadline` has passed, so every timer due by
    ## then fires in the next poll, in deadline order.
    sleep(max(0, toMilliseconds(deadline - Moment.now())) + 50)

when hasAsyncDispatch:
  import std/asyncnet
  from std/nativesockets import Domain, SockType, Protocol
  when defined(posix):
    import std/os

# Types and low-level transport

type AutoKeepaliveResult* =
  tuple[msgType: char, receive: int64, flush: int64, apply: int64]

when defined(windows):
  from std/winlean import nil

when hasChronos:
  import chronos/streams/asyncstream

  type
    MockServer* = object
      server: StreamServer
      port*: int

    MockClient* = StreamTransport

  proc startMockServer*(host = "127.0.0.1"): MockServer =
    let server = createStreamServer(initTAddress(host, 0))
    MockServer(server: server, port: int(server.localAddress().port))

  when defined(posix):
    proc startMockServerUnix*(socketPath: string): MockServer =
      ## Listen on the Unix-domain socket ``socketPath`` (AF_UNIX). The caller
      ## creates the directory and removes the socket file afterwards.
      let server = createStreamServer(initTAddress(socketPath))
      MockServer(server: server, port: 0)

  proc accept*(ms: MockServer): Future[MockClient] =
    ms.server.accept()

  proc closeServer*(ms: MockServer) {.async.} =
    await ms.server.closeWait()

  proc closeClient*(client: MockClient) {.async.} =
    when defined(windows):
      # Winsock resets a socket closed with a read pending, as chronos keeps
      # one, and the peer drops what it has not read. Shut down sends first
      # so the close is a FIN.
      if not client.closed():
        const SdSend = 1.cint
        discard winlean.shutdown(winlean.SocketHandle(client.fd), SdSend)
    await client.closeWait()

  proc readN*(client: MockClient, n: int): Future[seq[byte]] {.async.} =
    result = newSeq[byte](n)
    var offset = 0
    while offset < n:
      let bytesRead = await client.readOnce(addr result[offset], n - offset)
      if bytesRead == 0:
        raise newException(CatchableError, "Connection closed prematurely")
      offset += bytesRead

  proc sendBytes*(client: MockClient, data: seq[byte]) {.async.} =
    if data.len > 0:
      discard await client.write(data)

  proc defectWriter*(): AsyncStreamWriter =
    ## A writer whose write path raises a Defect from its synchronous prelude,
    ## emulating a transport failure while dispatching SQL (e.g. the
    ## release-path reset or a transaction ROLLBACK cleanup).
    result = AsyncStreamWriter(
      vtbl: AsyncStreamWriterVtbl(
        atEof: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        stopped: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        running: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        failed: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        write: proc(
            w: AsyncStreamWriter, pbytes: pointer, nbytes: int
        ): Future[void] {.async: (raises: [CancelledError, AsyncStreamError]).} =
          raise newException(AssertionDefect, "boom"),
        finish: proc(
            w: AsyncStreamWriter
        ) {.async: (raises: [CancelledError, AsyncStreamError]).} =
          discard,
        close: proc(w: AsyncStreamWriter) {.async: (raises: []).} =
          discard,
      )
    )

  proc countingWriter*(defectAt: int): AsyncStreamWriter =
    ## A writer that succeeds for the first `defectAt - 1` writes and raises a
    ## Defect from the `defectAt`-th one on — used to let COMMIT succeed while
    ## the release-path reset SQL (the next write) fails.
    let count = new int
    result = AsyncStreamWriter(
      vtbl: AsyncStreamWriterVtbl(
        atEof: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        stopped: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        running: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        failed: proc(w: AsyncStreamWriter): bool {.gcsafe, raises: [].} =
          false,
        write: proc(
            w: AsyncStreamWriter, pbytes: pointer, nbytes: int
        ): Future[void] {.async: (raises: [CancelledError, AsyncStreamError]).} =
          inc count[]
          if count[] >= defectAt:
            raise newException(AssertionDefect, "boom")
          discard,
        finish: proc(
            w: AsyncStreamWriter
        ) {.async: (raises: [CancelledError, AsyncStreamError]).} =
          discard,
        close: proc(w: AsyncStreamWriter) {.async: (raises: []).} =
          discard,
      )
    )

elif hasAsyncDispatch:
  type
    MockServer* = object
      socket: AsyncSocket
      port*: int

    MockClient* = AsyncSocket

  proc startMockServer*(host = "127.0.0.1"): MockServer =
    let domain = if ':' in host: Domain.AF_INET6 else: Domain.AF_INET
    let sock = newAsyncSocket(domain, buffered = false)
    sock.setSockOpt(OptReuseAddr, true)
    sock.bindAddr(Port(0), host)
    let port = int(sock.getLocalAddr()[1])
    sock.listen()
    MockServer(socket: sock, port: port)

  when defined(posix):
    proc startMockServerUnix*(socketPath: string): MockServer =
      ## Listen on the Unix-domain socket ``socketPath`` (AF_UNIX). The caller
      ## creates the directory and removes the socket file afterwards.
      # bindUnix fails on a stale file left by an earlier run.
      try:
        removeFile(socketPath)
      except OSError:
        discard
      let sock = newAsyncSocket(
        Domain.AF_UNIX, SockType.SOCK_STREAM, Protocol.IPPROTO_IP, buffered = false
      )
      sock.bindUnix(socketPath)
      sock.listen()
      MockServer(socket: sock, port: 0)

  proc accept*(ms: MockServer): Future[MockClient] =
    ms.socket.accept()

  proc closeServer*(ms: MockServer) {.async.} =
    ms.socket.close()

  proc closeClient*(client: MockClient) {.async.} =
    client.close()

  proc readN*(client: MockClient, n: int): Future[seq[byte]] {.async.} =
    result = newSeq[byte](n)
    var offset = 0
    while offset < n:
      let data = await client.recv(n - offset)
      if data.len == 0:
        raise newException(CatchableError, "Connection closed prematurely")
      copyMem(addr result[offset], addr data[0], data.len)
      offset += data.len

  proc sendBytes*(client: MockClient, data: seq[byte]) {.async.} =
    if data.len > 0:
      await client.send(cast[string](data))

when defined(posix):
  from std/posix import nil

  proc sendSegmentsNow*(client: MockClient, segments: openArray[seq[byte]]) =
    ## Send each of `segments` as its own TCP segment before returning, so the
    ## peer cannot run between them. Consecutive `sendBytes` calls do not
    ## guarantee this: asyncdispatch defers each write to a later poll, and
    ## Nagle may hold a later segment until the peer ACKs an earlier one.
    when hasChronos:
      let fd = posix.SocketHandle(client.fd)
    elif hasAsyncDispatch:
      let fd = client.getFd()
    var one: cint = 1
    doAssert posix.setsockopt(
      fd,
      cint(posix.IPPROTO_TCP),
      posix.TCP_NODELAY,
      addr one,
      posix.SockLen(sizeof(one)),
    ) == 0, "setsockopt(TCP_NODELAY) failed"
    for seg in segments:
      doAssert seg.len > 0
      let n = posix.send(fd, unsafeAddr seg[0], seg.len, posix.MSG_NOSIGNAL)
      doAssert n == seg.len, "short or failed send"

elif defined(windows):
  proc sendSegmentsNow*(client: MockClient, segments: openArray[seq[byte]]) =
    ## Winsock twin of the POSIX `sendSegmentsNow`.
    const IpprotoTcp = 6.cint # winsock2.h; not in winlean
    when hasChronos:
      let fd = winlean.SocketHandle(client.fd)
    elif hasAsyncDispatch:
      let fd = client.getFd()
    var one: cint = 1
    doAssert winlean.setsockopt(
      fd, IpprotoTcp, winlean.TCP_NODELAY, addr one, winlean.SockLen(sizeof(one))
    ) == 0, "setsockopt(TCP_NODELAY) failed"
    for seg in segments:
      doAssert seg.len > 0
      let n = winlean.send(fd, unsafeAddr seg[0], cint(seg.len), 0)
      doAssert n == seg.len, "short or failed send"

# Message-building helpers

proc buildBackendMsg*(msgType: char, body: openArray[byte]): seq[byte] =
  ## Wrap `body` with a backend message header (1 type byte + 4 length bytes).
  result = @[byte(msgType)]
  result.addInt32(int32(4 + body.len))
  result.add(@body)

proc buildAuthOk*(): seq[byte] =
  buildBackendMsg('R', @[byte 0, 0, 0, 0])

proc buildAuthCleartextPassword*(): seq[byte] =
  buildBackendMsg('R', @[byte 0, 0, 0, 3])

proc buildAuthMD5Password*(salt: array[4, byte] = [1'u8, 2, 3, 4]): seq[byte] =
  buildBackendMsg('R', @[byte 0, 0, 0, 5] & @salt)

proc buildAuthSASL*(mechanisms: seq[string] = @["SCRAM-SHA-256"]): seq[byte] =
  ## AuthenticationSASL (R, subtype 10): advertise SASL mechanism names as a
  ## null-terminated list followed by a final null terminator.
  var body: seq[byte]
  body.addInt32(10)
  for m in mechanisms:
    for c in m:
      body.add(byte(c))
    body.add(0'u8)
  body.add(0'u8) # mechanism list terminator
  buildBackendMsg('R', body)

proc buildAuthSASLContinue*(data: string): seq[byte] =
  ## AuthenticationSASLContinue (R, subtype 11): SCRAM server-first data.
  var body: seq[byte]
  body.addInt32(11)
  for c in data:
    body.add(byte(c))
  buildBackendMsg('R', body)

proc buildAuthSASLFinal*(data: string): seq[byte] =
  ## AuthenticationSASLFinal (R, subtype 12): SCRAM server-final data (``v=...``).
  var body: seq[byte]
  body.addInt32(12)
  for c in data:
    body.add(byte(c))
  buildBackendMsg('R', body)

proc parseSaslInitialClientFirst*(body: seq[byte]): string =
  ## Given a SASLInitialResponse body (mechanism cstring + int32 length +
  ## client-first bytes), return the client-first message as a string.
  var i = 0
  while i < body.len and body[i] != 0'u8: # skip mechanism cstring
    inc i
  inc i # skip the null terminator
  i += 4 # skip the int32 length prefix
  result = newString(body.len - i)
  for j in 0 ..< result.len:
    result[j] = char(body[i + j])

proc buildParameterStatus*(name, value: string): seq[byte] =
  var body: seq[byte]
  for c in name:
    body.add(byte(c))
  body.add(0'u8)
  for c in value:
    body.add(byte(c))
  body.add(0'u8)
  buildBackendMsg('S', body)

proc buildBackendKeyData*(pid, secretKey: int32): seq[byte] =
  var body: seq[byte]
  body.addInt32(pid)
  body.addInt32(secretKey)
  buildBackendMsg('K', body)

proc buildBackendKeyData*(pid: int32, key: openArray[byte]): seq[byte] =
  ## Protocol 3.2 form: a key of any length.
  var body: seq[byte]
  body.addInt32(pid)
  body.add(key)
  buildBackendMsg('K', body)

proc buildNegotiateProtocolVersion*(
    version: int32, options: openArray[string] = []
): seq[byte] =
  ## ``version`` is the full number the server sends, e.g. 196608 for 3.0.
  var body: seq[byte]
  body.addInt32(version)
  body.addInt32(int32(options.len))
  for o in options:
    for c in o:
      body.add(byte(c))
    body.add(0'u8)
  buildBackendMsg('v', body)

proc buildReadyForQuery*(status: char = 'I'): seq[byte] =
  buildBackendMsg('Z', @[byte(status)])

proc buildRowDescriptionFields*(
    cols: openArray[tuple[name: string, typeOid: int32, typeSize: int16]]
): seq[byte] =
  ## RowDescription ('T') with the given text-format columns.
  var body: seq[byte]
  body.addInt16(int16(cols.len)) # field count
  for c in cols:
    body.addCString(c.name)
    body.addInt32(0) # table OID
    body.addInt16(0) # column attribute number
    body.addInt32(c.typeOid) # type OID
    body.addInt16(c.typeSize) # type size
    body.addInt32(-1) # type modifier
    body.addInt16(0) # format code (text)
  buildBackendMsg('T', body)

proc buildRowDescription*(colName: string): seq[byte] =
  ## RowDescription with a single text-format `text` column.
  buildRowDescriptionFields(@[(colName, 25'i32, -1'i16)])

proc buildDataRowText*(cols: openArray[string]): seq[byte] =
  ## DataRow ('D') with text-format columns. Does not emit SQL NULL.
  var body: seq[byte]
  body.addInt16(int16(cols.len)) # column count
  for c in cols:
    body.addInt32(int32(c.len))
    for ch in c:
      body.add(byte(ch))
  buildBackendMsg('D', body)

proc buildDataRowOpt*(cols: openArray[string], isNull: openArray[bool]): seq[byte] =
  ## DataRow ('D') with text-format columns where ``isNull[i]`` emits SQL NULL
  ## (int32 -1) for column ``i`` instead of ``cols[i]``. Lengths must match.
  ## Used for commands like READ_REPLICATION_SLOT that report nonexistent or
  ## unreserved state as NULL columns rather than zero rows.
  doAssert cols.len == isNull.len, "cols/isNull length mismatch"
  var body: seq[byte]
  body.addInt16(int16(cols.len)) # column count
  for i, c in cols:
    if isNull[i]:
      body.addInt32(-1)
    else:
      body.addInt32(int32(c.len))
      for ch in c:
        body.add(byte(ch))
  buildBackendMsg('D', body)

proc buildDataRow*(value: string): seq[byte] =
  ## DataRow with a single text-format column.
  buildDataRowText([value])

proc queryText*(body: seq[byte]): string =
  ## Extract the SQL string from a Query ('Q') message body (a single cstring).
  decodeCString(body, 0)[0]

proc buildCommandComplete*(tag: string): seq[byte] =
  var body: seq[byte]
  for c in tag:
    body.add(byte(c))
  body.add(0'u8)
  buildBackendMsg('C', body)

proc buildEmptyQueryResponse*(): seq[byte] =
  ## EmptyQueryResponse: paired with a trailing ReadyForQuery, this is what a
  ## real server answers `stopListening`'s empty stop query with.
  buildBackendMsg('I', newSeq[byte]())

proc buildNotificationResponse*(pid: int32, channel, payload: string): seq[byte] =
  ## NotificationResponse: pid, channel cstring, payload cstring.
  var body: seq[byte]
  body.addInt32(pid)
  for c in channel:
    body.add(byte(c))
  body.add(0'u8)
  for c in payload:
    body.add(byte(c))
  body.add(0'u8)
  buildBackendMsg('A', body)

proc buildErrorResponse*(sqlState, message: string, severity = "ERROR"): seq[byte] =
  ## Minimal ErrorResponse with severity 'S', sqlstate 'C', message 'M'.
  var body: seq[byte]
  body.add(byte('S'))
  for c in severity:
    body.add(byte(c))
  body.add(0'u8)
  body.add(byte('C'))
  for c in sqlState:
    body.add(byte(c))
  body.add(0'u8)
  body.add(byte('M'))
  for c in message:
    body.add(byte(c))
  body.add(0'u8)
  body.add(0'u8) # field list terminator
  buildBackendMsg('E', body)

proc buildPreV3Error*(text: string): seq[byte] =
  ## Pre-3.0 error, as the postmaster reports a failed fork: 'E' and
  ## NUL-terminated text, no length.
  result = @[byte('E')]
  for c in text:
    result.add(byte(c))
  result.add(0'u8)

# Replication (CopyBothResponse / CopyData) builders and decoders, shared by the
# replication test suites.

proc buildCopyBothResponse*(): seq[byte] =
  ## CopyBothResponse: format(1=binary) + numCols(0).
  var body: seq[byte]
  body.add(1'u8)
  body.addInt16(0'i16)
  buildBackendMsg('W', body)

proc buildCopyData*(payload: openArray[byte]): seq[byte] =
  buildBackendMsg('d', payload)

proc buildXLogData*(startLsn, walEnd, sendTime: int64, walData: seq[byte]): seq[byte] =
  ## CopyData('w' + startLsn + walEnd + sendTime + walData).
  var payload: seq[byte]
  payload.add(byte('w'))
  payload.addInt64(startLsn)
  payload.addInt64(walEnd)
  payload.addInt64(sendTime)
  payload.add(walData)
  buildCopyData(payload)

proc buildKeepalive*(walEnd, sendTime: int64, replyRequested: bool): seq[byte] =
  ## CopyData('k' + walEnd + sendTime + replyRequested).
  var payload: seq[byte]
  payload.add(byte('k'))
  payload.addInt64(walEnd)
  payload.addInt64(sendTime)
  payload.add(if replyRequested: 1'u8 else: 0'u8)
  buildCopyData(payload)

proc buildCopyDone*(): seq[byte] =
  @[byte('c'), 0'u8, 0'u8, 0'u8, 4'u8]

proc decodeStandbyStatus*(body: seq[byte]): tuple[receive, flush, apply: int64] =
  ## Frontend CopyData body for a Standby Status Update:
  ## 'r' + receive(8) + flush(8) + apply(8) + clock(8) + replyRequested(1).
  doAssert body.len == 1 + 8 + 8 + 8 + 8 + 1, "unexpected standby status size"
  doAssert body[0] == byte('r'), "expected standby status type byte 'r'"
  (decodeInt64(body, 1), decodeInt64(body, 9), decodeInt64(body, 17))

# Frontend readers

proc drainStartupMessage*(client: MockClient) {.async.} =
  ## Consume the initial StartupMessage sent by the client (no type byte,
  ## 4-byte length prefix).
  let lenBuf = await readN(client, 4)
  let msgLen = decodeInt32(lenBuf, 0)
  if msgLen > 4:
    discard await readN(client, msgLen - 4)

func startupPairs(body: openArray[byte]): seq[(string, string)] =
  ## The key/value pairs after the version in a StartupMessage body.
  var i = 4
  var pair: seq[string]
  var cur = ""
  while i < body.len:
    if body[i] == 0'u8:
      if cur.len == 0 and pair.len == 0:
        break # terminator
      pair.add(cur)
      cur = ""
      if pair.len == 2:
        result.add((pair[0], pair[1]))
        pair.setLen(0)
    else:
      cur.add(char(body[i]))
    inc i

proc readStartupMessage*(
    client: MockClient
): Future[tuple[version: int32, params: seq[(string, string)]]] {.async.} =
  ## Read the StartupMessage, returning the version it requests and its pairs.
  let lenBuf = await readN(client, 4)
  let msgLen = decodeInt32(lenBuf, 0)
  let body = await readN(client, msgLen - 4)
  result.version = decodeInt32(body, 0)
  result.params = startupPairs(body)

proc drainFrontendMessage*(
    client: MockClient
): Future[tuple[msgType: char, body: seq[byte]]] {.async.} =
  ## Read a single post-startup frontend message: 1 type byte, int32 length, body.
  let head = await readN(client, 1)
  result.msgType = char(head[0])
  let lenBuf = await readN(client, 4)
  let msgLen = decodeInt32(lenBuf, 0)
  if msgLen > 4:
    result.body = await readN(client, msgLen - 4)

proc drainOneExtended*(client: MockClient) {.async.} =
  ## Read frontend messages through the next Sync.
  while true:
    let (t, _) = await drainFrontendMessage(client)
    if t == 'S':
      break

proc closedByPeer*(client: MockClient, timeout = seconds(2)): Future[bool] {.async.} =
  ## Whether the client's side closes the socket within `timeout` of the last
  ## byte; anything it sends first (a Terminate) is read past. A reset counts:
  ## Winsock resets a socket chronos closes with its read still posted.
  try:
    while true:
      discard await client.readN(1).wait(timeout)
  except AsyncTimeoutError:
    return false
  except CancelledError as e:
    raise e
  except CatchableError:
    return true

proc drainThroughCopyDone*(client: MockClient) {.async.} =
  ## Read frontend messages through the client's CopyDone. A stop writes its
  ## final status first; closing before CopyDone arrives can fail that write.
  while true:
    let m = await drainFrontendMessage(client)
    if m.msgType == 'c':
      break

proc runAutoKeepaliveServer*(
    client: MockClient,
    startLsn, walEnd, keepaliveWalEnd: int64,
    walData: seq[byte],
    endStream: bool = true,
): Future[AutoKeepaliveResult] {.async.} =
  ## Server-side helper for auto-keepalive reply tests. Drains the
  ## START_REPLICATION query, sends CopyBothResponse + XLogData +
  ## PrimaryKeepalive(replyRequested=true), captures the client's Standby Status
  ## Update reply, and optionally ends the stream with CopyDone + ReadyForQuery
  ## (consuming the client's CopyDone reply). Returns the decoded reply fields.
  discard await drainFrontendMessage(client) # START_REPLICATION
  var burst: seq[byte]
  burst.add(buildCopyBothResponse())
  burst.add(buildXLogData(startLsn, walEnd, 0, walData))
  burst.add(buildKeepalive(keepaliveWalEnd, 0, replyRequested = true))
  await sendBytes(client, burst)
  let reply = await drainFrontendMessage(client)
  var observed: AutoKeepaliveResult
  observed.msgType = reply.msgType
  if reply.msgType == 'd':
    let ssu = decodeStandbyStatus(reply.body)
    observed.receive = ssu.receive
    observed.flush = ssu.flush
    observed.apply = ssu.apply
  if endStream:
    var tail: seq[byte]
    tail.add(buildCopyDone())
    tail.add(buildReadyForQuery('I'))
    await sendBytes(client, tail)
    await drainThroughCopyDone(client)
  return observed

# Full handshake shortcut

proc sendFullHandshake*(
    client: MockClient,
    pid: int32 = 1234,
    secretKey: int32 = 5678,
    params: seq[(string, string)] = @[],
) {.async.} =
  ## Send AuthOk + ParameterStatus* + BackendKeyData + ReadyForQuery in one
  ## round-trip. Use after `drainStartupMessage` and before the client's first
  ## real query.
  var resp: seq[byte]
  resp.add(buildAuthOk())
  for (k, v) in params:
    resp.add(buildParameterStatus(k, v))
  resp.add(buildBackendKeyData(pid, secretKey))
  resp.add(buildReadyForQuery('I'))
  await sendBytes(client, resp)

proc acceptAndReady*(
    ms: MockServer,
    pid: int32 = 1234,
    secretKey: int32 = 5678,
    params: seq[(string, string)] = @[],
): Future[MockClient] {.async.} =
  ## End-to-end helper: accept a client and complete startup + handshake,
  ## reporting `params` via ParameterStatus during the handshake. On return
  ## the client is positioned at `csReady` with no outstanding requests.
  let client = await ms.accept()
  await drainStartupMessage(client)
  await sendFullHandshake(client, pid, secretKey, params)
  client

# Client side

proc mockConfig*(port: int, password = ""): ConnConfig =
  ConnConfig(
    host: "127.0.0.1",
    port: port,
    user: "test",
    database: "test",
    password: password,
    sslMode: sslDisable,
  )

proc closedPort*(): Future[int] {.async.} =
  ## A port nothing listens on: a dial to it is refused at once.
  let ms = startMockServer()
  result = ms.port
  await closeServer(ms)

proc connectError*(cfg: ConnConfig): Future[ref PgConnectionError] {.async.} =
  ## The error `connect(cfg)` raises, nil if it connects.
  try:
    let conn = await connect(cfg)
    await conn.close()
  except PgConnectionError as e:
    return e
