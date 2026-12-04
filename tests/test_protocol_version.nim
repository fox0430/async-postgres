## Protocol version negotiation (3.0 / 3.2) and variable-length cancel keys,
## against an in-process mock server.

import std/[unittest, strutils]

import ../async_postgres/[async_backend, pg_protocol]
import ../async_postgres/pg_connection
from ../async_postgres/pg_connection/types import cancelKey, noteBackendKeyData
import mock_pg_server

const
  V30 = 196608'i32
  V31 = 196609'i32
  V32 = 196610'i32
  Grease = (3'i32 shl 16) or 9999'i32 # 3.9999

proc mockConfig(port: int, maxV = pv30, minV = pv30): ConnConfig =
  ConnConfig(
    host: "127.0.0.1",
    port: port,
    user: "test",
    database: "test",
    password: "pencil",
    sslMode: sslDisable,
    minProtocolVersion: minV,
    maxProtocolVersion: maxV,
  )

proc longKey(n: int): seq[byte] =
  result = newSeq[byte](n)
  for i in 0 ..< n:
    result[i] = byte((i * 7 + 3) and 0xFF)

proc readyTail(key: seq[byte], pid = 4321'i32): seq[byte] =
  ## AuthenticationOk, BackendKeyData, ReadyForQuery.
  result = buildAuthOk()
  result.add(buildBackendKeyData(pid, key))
  result.add(buildReadyForQuery('I'))

proc cause(e: ref CatchableError): ref CatchableError =
  ## The host's own failure inside ``connect``'s fold.
  if e of PgConnectionError and (ref PgConnectionError)(e).attempts.len > 0:
    (ref PgConnectionError)(e).attempts[^1]
  else:
    e

proc bytesUntilClose(client: MockClient): Future[int] {.async.} =
  ## How many bytes the client sends before hanging up.
  try:
    while true:
      discard await readN(client, 1)
      inc result
  except CatchableError:
    discard

type Attempt = object
  requested: int32 ## Version in the StartupMessage.
  conn: PgConnection
  err: ref CatchableError
  ms: MockServer
  st: MockClient

proc attempt(
    cfg: ConnConfig, ms: MockServer, reply: seq[byte], hangUp = false
): Future[Attempt] {.async.} =
  ## Connect with ``cfg``; the server answers the startup with ``reply``.
  proc serve(): Future[(int32, MockClient)] {.async.} =
    let st = await ms.accept()
    let startup = await readStartupMessage(st)
    await sendBytes(st, reply)
    if hangUp:
      await closeClient(st)
    return (startup.version, st)

  let served = serve()
  try:
    result.conn = await connect(cfg)
  except CatchableError as e:
    result.err = e
  let (v, st) = await served
  result.requested = v
  result.ms = ms
  result.st = st

proc attempt(
    reply: seq[byte], maxV = pv30, minV = pv30, hangUp = false
): Future[Attempt] {.async.} =
  let ms = startMockServer()
  return await attempt(mockConfig(ms.port, maxV, minV), ms, reply, hangUp)

proc finish(a: Attempt) {.async.} =
  if a.conn != nil:
    try:
      await a.conn.close()
    except CatchableError:
      discard
  try:
    await closeClient(a.st)
  except CatchableError:
    discard
  await closeServer(a.ms)

proc cancelRequest(a: Attempt): Future[seq[byte]] {.async.} =
  ## The CancelRequest ``cancel`` sends to the same mock server.
  let accepted = a.ms.accept()
  let cancelling = a.conn.cancel()
  let st = await accepted
  let head = await readN(st, 4)
  result = head & await readN(st, int(decodeInt32(head, 0)) - 4)
  await closeClient(st)
  await cancelling

suite "protocol version: startup":
  test "the default requests 3.0":
    let a = waitFor attempt(readyTail(@(encodeInt32(5678))))
    check a.err == nil
    check a.requested == V30
    check a.conn.protocolVersion == pv30
    waitFor finish(a)

  test "3.2 without a negotiation reply runs 3.2 with the server's long key":
    let key = longKey(32)
    let a = waitFor attempt(readyTail(key), maxV = pv32)
    check a.err == nil
    check a.requested == V32
    check a.conn.protocolVersion == pv32
    let req = waitFor cancelRequest(a)
    check req.len == 44
    check decodeInt32(req, 4) == 80877102'i32
    check decodeInt32(req, 8) == 4321'i32
    check req[12 .. ^1] == key
    waitFor finish(a)

  test "3.2 negotiated down to 3.0 sends a 16-byte cancel":
    let a = waitFor attempt(
      buildNegotiateProtocolVersion(V30) & readyTail(@(encodeInt32(5678))), maxV = pv32
    )
    check a.err == nil
    check a.conn.protocolVersion == pv30
    let req = waitFor cancelRequest(a)
    check req.len == 16
    check decodeInt32(req, 12) == 5678'i32
    waitFor finish(a)

  test "3.2 accepts a 4-byte and a 256-byte key":
    for n in [4, 256]:
      checkpoint $n
      let a = waitFor attempt(readyTail(longKey(n)), maxV = pv32)
      check a.err == nil
      check a.conn.cancelKey == longKey(n)
      waitFor finish(a)

  test "3.2 rejects a 257-byte key":
    var tail = buildAuthOk()
    var body: seq[byte]
    body.addInt32(1)
    body.add(longKey(257))
    tail.add(buildBackendMsg('K', body))
    tail.add(buildReadyForQuery('I'))
    let a = waitFor attempt(tail, maxV = pv32)
    check a.err.cause of PgProtocolError
    waitFor finish(a)

  test "3.0 rejects a key that is not 4 bytes":
    let a = waitFor attempt(readyTail(longKey(32)))
    check a.err.cause of PgProtocolError
    check "3.0" in a.err.msg
    waitFor finish(a)

  test "min 3.2 refuses a server that negotiates 3.0, before any password":
    let a = waitFor attempt(
      buildNegotiateProtocolVersion(V30) & buildAuthCleartextPassword(),
      maxV = pv32,
      minV = pv32,
    )
    check a.err of PgSecurityError
    check "min_protocol_version" in a.err.msg
    check retryAdvice(a.err) == raUnclear
    check (waitFor bytesUntilClose(a.st)) == 0
    waitFor finish(a)

  test "invalid negotiation replies are protocol errors":
    let v30 = buildNegotiateProtocolVersion(V30)
    let cases = [
      ("3.1", pv32, buildNegotiateProtocolVersion(V31)),
      ("grease", pv32, buildNegotiateProtocolVersion(Grease)),
      ("higher than requested", pv30, buildNegotiateProtocolVersion(V32)),
      ("no change", pv32, buildNegotiateProtocolVersion(V32)),
      ("to a 3.0 request", pv30, v30),
      ("pre-3.0", pv32, buildNegotiateProtocolVersion(2'i32 shl 16)),
      ("with an option", pv32, buildNegotiateProtocolVersion(V30, ["_pq_.x"])),
      ("twice", pv32, v30 & v30),
      ("after AuthenticationOk", pv32, buildAuthOk() & v30),
    ]
    for (name, maxV, reply) in cases:
      checkpoint name
      let a = waitFor attempt(reply & readyTail(@(encodeInt32(1))), maxV = maxV)
      check a.err.cause of PgProtocolError
      if name == "grease":
        check "grease" in a.err.cause.msg
      waitFor finish(a)

  test "an old server's 0A000 is the startup error, with no 3.0 retry":
    let a = waitFor attempt(
      buildErrorResponse(
        "0A000", "unsupported frontend protocol 3.2: server supports 1.0 to 3.0",
        "FATAL",
      ),
      maxV = pv32,
    )
    check a.err of PgConnectionError
    check "unsupported frontend protocol" in a.err.msg
    # A second dial would wait here for an accept that never comes.
    let next = a.ms.accept()
    waitFor sleepAsync(milliseconds(200))
    check not next.finished
    waitFor finish(a)

  test "a cancel with no key received fails without dialing":
    let a = waitFor attempt(buildAuthOk() & buildReadyForQuery('I'))
    check a.err == nil
    var err: ref CatchableError
    try:
      waitFor a.conn.cancel()
    except CatchableError as e:
      err = e
    check err of PgConnectionError
    check "no cancellation key" in err.msg
    waitFor finish(a)

  test "a cancel with a key of bad length fails without dialing":
    let a = waitFor attempt(buildAuthOk() & buildReadyForQuery('I'))
    check a.err == nil
    for n in [3, 257]:
      checkpoint $n
      a.conn.noteBackendKeyData(1, longKey(n))
      var err: ref CatchableError
      try:
        waitFor a.conn.cancel()
      except CatchableError as e:
        err = e
      check err of PgConnectionError
      check "cancellation key of " & $n & " bytes" in err.msg
    waitFor finish(a)

suite "protocol version: after startup":
  test "a negotiation reply mid-session is a protocol error and closes":
    let a = waitFor attempt(readyTail(@(encodeInt32(1))))
    check a.err == nil
    proc run(a: Attempt): Future[ref CatchableError] {.async.} =
      let q = a.conn.simpleExec("SELECT 1")
      discard await drainFrontendMessage(a.st)
      await sendBytes(
        a.st,
        buildNegotiateProtocolVersion(V30) & buildCommandComplete("SELECT 1") &
          buildReadyForQuery('I'),
      )
      try:
        discard await q
      except CatchableError as e:
        return e

    let err = waitFor run(a)
    check err of PgProtocolError
    check a.conn.state == csClosed
    waitFor finish(a)

suite "protocol version: multi-host":
  proc twoHosts(
      maxV, minV: PgProtocolVersion,
      reply1, reply2: seq[byte],
      attrs = tsaAny,
      secondServes = true,
  ): Future[(int32, int32, PgConnection, ref CatchableError)] {.async.} =
    let ms1 = startMockServer()
    let ms2 = startMockServer()
    var cfg = mockConfig(ms1.port, maxV, minV)
    cfg.hosts = @[
      HostEntry(host: "127.0.0.1", port: ms1.port),
      HostEntry(host: "127.0.0.1", port: ms2.port),
    ]
    cfg.targetSessionAttrs = attrs
    proc serve(
        ms: MockServer, reply: seq[byte]
    ): Future[(int32, MockClient)] {.async.} =
      let st = await ms.accept()
      let startup = await readStartupMessage(st)
      await sendBytes(st, reply)
      return (startup.version, st)

    let s1 = serve(ms1, reply1)
    let s2 = serve(ms2, reply2)
    var conn: PgConnection
    var err: ref CatchableError
    try:
      conn = await connect(cfg)
    except CatchableError as e:
      err = e
    let (v1, st1) = await s1
    let (v2, st2) = await s2
    if conn != nil:
      await conn.close()
    await closeClient(st1)
    await closeClient(st2)
    await closeServer(ms1)
    await closeServer(ms2)
    return (v1, v2, conn, err)

  test "the next host is asked for 3.2 again after one negotiated 3.0":
    var standby = buildNegotiateProtocolVersion(V30) & buildAuthOk()
    standby.add(buildParameterStatus("in_hot_standby", "on"))
    standby.add(buildBackendKeyData(1, 2))
    standby.add(buildReadyForQuery('I'))
    var primary = buildAuthOk()
    primary.add(buildParameterStatus("in_hot_standby", "off"))
    primary.add(buildBackendKeyData(1, longKey(32)))
    primary.add(buildReadyForQuery('I'))
    let (v1, v2, conn, err) =
      waitFor twoHosts(pv32, pv30, standby, primary, attrs = tsaPrimary)
    check err == nil
    check v1 == V32
    check v2 == V32
    check conn.protocolVersion == pv32

  test "min 3.2 fails over past a 3.0 host":
    let (_, _, conn, err) = waitFor twoHosts(
      pv32, pv32, buildNegotiateProtocolVersion(V30), readyTail(longKey(32))
    )
    check err == nil
    check conn.protocolVersion == pv32

  test "min 3.2 against only 3.0 hosts folds into PgSecurityError":
    let v30 = buildNegotiateProtocolVersion(V30)
    let (_, _, _, err) = waitFor twoHosts(pv32, pv32, v30, v30)
    check err of PgSecurityError

suite "protocol version: startup hint":
  const Hint = "a server or pooler that predates protocol negotiation"

  test "a hang-up before any reply carries the hint":
    let a = waitFor attempt(@[], maxV = pv32, hangUp = true)
    check a.err of PgConnectionError
    check Hint in a.err.msg
    check "; protocol 3.2 was requested" in a.err.msg
    check "max_protocol_version=3.0" in a.err.msg
    waitFor finish(a)

  test "08P01 and 0A000 as the first reply carry the hint":
    for code in ["08P01", "0A000"]:
      checkpoint code
      let a = waitFor attempt(
        buildErrorResponse(code, "bad packet header", "FATAL"), maxV = pv32
      )
      check a.err of PgConnectionError
      check a.err.cause.msg.startsWith("FATAL")
      # On its own line, apart from the server's text.
      check "\nprotocol 3.2 was requested; " & Hint in a.err.cause.msg
      waitFor finish(a)

  test "no hint for other codes, a 3.0 request, or after negotiation":
    let tooMany = buildErrorResponse("53300", "too many connections", "FATAL")
    let proto = buildErrorResponse("08P01", "bad packet header", "FATAL")
    let cases = [
      ("53300", pv32, tooMany),
      ("3.0 request", pv30, proto),
      ("after 'v'", pv32, buildNegotiateProtocolVersion(V30) & proto),
    ]
    for (name, maxV, reply) in cases:
      checkpoint name
      let a = waitFor attempt(reply, maxV = maxV)
      check a.err of PgConnectionError
      check Hint notin a.err.msg
      waitFor finish(a)
    let a = waitFor attempt(@[], hangUp = true)
    check Hint notin a.err.msg
    waitFor finish(a)

  test "with min 3.2 the hint does not suggest max 3.0":
    let a = waitFor attempt(@[], maxV = pv32, minV = pv32, hangUp = true)
    check Hint in a.err.msg
    check "max_protocol_version=3.0" notin a.err.msg
    waitFor finish(a)
