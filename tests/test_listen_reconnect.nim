## Regression test for the LISTEN/NOTIFY in-place reconnect path.
##
## Contract under test: after `reconnectInPlace` swaps in a fresh transport, it
## must copy `recvBuf` *and* `recvBufStart` from the new connection as a pair.
## A freshly-connected `PgConnection` has consumed the entire startup/auth
## handshake (AuthOk + ParameterStatus* + BackendKeyData + ReadyForQuery); when
## that handshake arrives in a single packet the bytes stay in `recvBuf` with
## `recvBufStart` pointing past them (no compaction runs after the final
## ReadyForQuery). So a clean post-connect connection satisfies
## `recvBufStart == recvBuf.len` with `recvBuf.len > 0`.
##
## If `reconnectInPlace` copies only `recvBuf` and leaves `recvBufStart` at 0
## (its pre-connect reset value), the connection is left pointing at the front
## of a buffer full of already-consumed auth bytes. The next `nextMessage` — the
## re-`LISTEN` round trip — re-parses them and desyncs, so the headline
## auto-reconnect feature dies on its first re-subscribe.
##
## Regression: `reconnectInPlace` copied `newConn.recvBuf` but not
## `newConn.recvBufStart`. We reconnect with no subscribed channels so the
## re-LISTEN loop is a no-op, isolating the buffer copy, and assert the pairing
## invariant directly — deterministic, no timing dependence on either backend.

import std/[deques, monotimes, unittest, sets, strutils, tables]

import ../async_postgres/async_backend
import ../async_postgres/pg_protocol
import ../async_postgres/pg_connection/[buffer_io, simple_query]
import ../async_postgres/pg_connection {.all.}
import ../async_postgres/pg_connection/notify {.all.}
import ../async_postgres/pg_connection/types {.all.}

import mock_pg_server

import std/importutils
privateAccess(PgConnection)

proc mockConfig(port: int): ConnConfig =
  ConnConfig(
    host: "127.0.0.1", port: port, user: "test", database: "test", sslMode: sslDisable
  )

proc countingProvider(calls: ref int): CredentialsProvider =
  ## Count the calls. Outside the `{.async.}` test bodies, which would take
  ## the `return` as their own.
  makeCredentialsProvider:
    inc calls[]
    return ConnCredentials(password: "tok")

# Every redial first sleeps a backoff step, 1s by default. Restored at the end.
let savedBackoffUnitMs = listenBackoffUnitMs
listenBackoffUnitMs = 50

suite "reconnectInPlace buffer pairing":
  test "recvBufStart stays paired with recvBuf across reconnect":
    var preLen = -1
    var preStart = -1
    var finalState: PgConnState
    var finalLen = -1
    var finalStart = -1

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      proc serverHandler() {.async.} =
        # Connection 1: the original transport the test connects with.
        sc1 = await acceptAndReady(ms)
        # Connection 2: reconnectInPlace closes sc1 and dials again. The whole
        # handshake goes out in one write, so recvBufStart ends past the auth bytes.
        sc2 = await acceptAndReady(ms)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # A freshly connected conn holds the consumed handshake: non-empty buffer,
      # read pointer at the end.
      preLen = conn.recvBuf.len
      preStart = conn.recvBufStart

      # No subscribed channels => the re-LISTEN loop does nothing, so only the
      # buffer/pointer copy is exercised.
      await conn.reconnectInPlace()
      finalState = conn.state
      finalLen = conn.recvBuf.len
      finalStart = conn.recvBufStart

      await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeClient(sc1)
      await closeClient(sc2)
      await closeServer(ms)

    waitFor testBody()
    # Sanity: the scenario is only meaningful if the handshake actually left
    # consumed bytes behind (otherwise recvBufStart == 0 == len trivially).
    check preLen > 0
    check preStart == preLen
    check finalState == csReady
    # The fix: recvBufStart copied alongside recvBuf. Pre-fix this is 0 while
    # finalLen > 0, so the next read would re-parse stale auth bytes and desync.
    check finalLen > 0
    check finalStart == finalLen

suite "reconnectInPlace serverParams pairing":
  test "serverParams and serverParamsBytes follow the fresh connection together":
    ## Regression: `reconnectInPlace` must copy `serverParams` and its byte
    ## counter `serverParamsBytes` as a pair. Dropping the counter copy leaves
    ## the table swapped but the running total at its pre-reconnect value, so
    ## the byte cap is silently wrong for the rest of the connection's life.
    ## We give the two handshakes different ParameterStatus sets and seed a
    ## stale entry before reconnecting, so a table copy that appends, or a
    ## counter left untouched, fails the checks below.
    var preAppMatches = false
    var preBytes = -1
    var finalState: PgConnState
    var finalAppMatches = false
    var finalVersionMatches = false
    var finalStaleGone = false
    var finalBytesExact = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      proc serverHandler() {.async.} =
        # Connection 1: the original transport, with a distinct parameter value.
        sc1 = await acceptAndReady(ms, params = @[("application_name", "old")])
        # Connection 2: the reconnect target. Two parameters make the expected
        # byte total differ from connection 1's, so a stale counter is visible.
        sc2 = await acceptAndReady(
          ms, params = @[("application_name", "new"), ("server_version", "16.1")]
        )

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      preAppMatches = conn.serverParams.getOrDefault("application_name", "") == "old"
      preBytes = conn.serverParamsBytes
      # Seed a stale entry: a swap that appends to (rather than replaces) the
      # table, or that leaves the counter untouched, fails the checks below.
      conn.serverParams["stale"] = "entry"
      conn.serverParamsBytes += "stale".len + "entry".len

      # No subscribed channels => the re-LISTEN loop does nothing, isolating the
      # state copy.
      await conn.reconnectInPlace()
      finalState = conn.state
      finalAppMatches = conn.serverParams.getOrDefault("application_name", "") == "new"
      finalVersionMatches =
        conn.serverParams.getOrDefault("server_version", "") == "16.1"
      finalStaleGone = not conn.serverParams.hasKey("stale")
      finalBytesExact =
        conn.serverParamsBytes ==
        "application_name".len + "new".len + "server_version".len + "16.1".len

      await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeClient(sc1)
      await closeClient(sc2)
      await closeServer(ms)

    waitFor testBody()
    # Sanity: the initial connect really recorded connection 1's parameter set.
    check preAppMatches
    check preBytes == "application_name".len + "old".len
    check finalState == csReady
    # The fix: the table is replaced and the counter is copied from newConn.
    check finalAppMatches
    check finalVersionMatches
    check finalStaleGone
    check finalBytesExact

  test "connectTimeZone follows the fresh connection":
    ## A connect zone left at the old session's makes the new one look changed,
    ## so pool release would discard the conn or SET it to the old zone.
    var finalZoneIsNew = false
    var finalChanged = true

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      proc serverHandler() {.async.} =
        # A failover target whose default zone differs, as with TimeZone=DEFAULT.
        sc1 = await acceptAndReady(ms, params = @[("TimeZone", "Asia/Tokyo")])
        sc2 = await acceptAndReady(ms, params = @[("TimeZone", "UTC")])

      let serverFut = serverHandler()
      var cfg = mockConfig(ms.port)
      cfg.extraParams = @[("TimeZone", "DEFAULT")]
      let conn = await connect(cfg)
      await conn.reconnectInPlace()
      finalZoneIsNew = conn.connectTimeZone == "UTC"
      finalChanged = conn.timeZoneChanged

      await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeClient(sc1)
      await closeClient(sc2)
      await closeServer(ms)

    waitFor testBody()
    check finalZoneIsNew
    check not finalChanged

## Regression target (M-7): when multi-host failover reconnects to a *different*
## host, `reconnectInPlace` must copy `newConn.host`/`newConn.port` too — not just
## `pid`/`secretKey`. `cancel()` dials `conn.host`/`conn.port` with the (updated)
## backend secretKey; leaving host/port stale sends the CancelRequest to the old,
## now-dead host where the new key is unknown, so the cancel silently no-ops.
##
## We use a two-host config [A, B]. The initial connect lands on A; we then take
## A's listener down and `reconnectInPlace`, which dials A (refused) and fails
## over to B. B completes the handshake with a *distinct* pid/secretKey, so the
## connection's identity provably moved. The assertion is that host/port follow
## the transport to B. Pre-fix, port stays at A's while the transport talks to B.

proc failoverConfig(portA, portB: int): ConnConfig =
  ConnConfig(
    host: "127.0.0.1",
    port: portA,
    user: "test",
    database: "test",
    sslMode: sslDisable,
    hosts: @[
      HostEntry(host: "127.0.0.1", port: portA),
      HostEntry(host: "127.0.0.1", port: portB),
    ],
  )

suite "reconnectInPlace host/port failover":
  test "host/port follow the transport when failover picks a new host":
    const
      aPid = 1111'i32
      aSecret = 2222'i32
      bPid = 3333'i32
      bKey = block:
        var k = newSeq[byte](32)
        for i in 0 ..< k.len:
          k[i] = byte(0xA0 + i)
        k
    var portA, portB = -1
    var initialPort = -1
    var initialVersion = pv32
    var finalState: PgConnState
    var finalHostIsLoopback = false
    var finalPort, finalPid = -1
    var finalKeyIsB = false
    var finalVersion = pv30

    proc testBody() {.async.} =
      let msA = startMockServer()
      let msB = startMockServer()
      portA = msA.port
      portB = msB.port
      var scA, scB: MockClient
      proc serverHandler() {.async.} =
        # Connection 1: original transport, served by host A.
        # A negotiates down to 3.0; B speaks 3.2 with a long key.
        scA = await msA.accept()
        await drainStartupMessage(scA)
        await sendBytes(scA, buildNegotiateProtocolVersion(196608))
        await sendFullHandshake(scA, pid = aPid, secretKey = aSecret)
        # Connection 2: the failover target. reconnectInPlace dials A (refused,
        # listener closed below) then B, which answers with a distinct key.
        scB = await msB.accept()
        await drainStartupMessage(scB)
        var resp = buildAuthOk()
        resp.add(buildBackendKeyData(bPid, bKey))
        resp.add(buildReadyForQuery('I'))
        await sendBytes(scB, resp)

      let serverFut = serverHandler()
      var cfg = failoverConfig(msA.port, msB.port)
      cfg.maxProtocolVersion = pv32
      let conn = await connect(cfg)
      # Landed on the first host A.
      initialPort = conn.port
      initialVersion = conn.protocolVersion

      # Take A down so the reconnect's dial to A is refused and failover moves
      # to B. Closing the listener leaves the already-accepted scA untouched.
      await closeServer(msA)
      await conn.reconnectInPlace()
      finalState = conn.state
      finalHostIsLoopback = conn.host == "127.0.0.1"
      finalPort = conn.port
      finalPid = conn.pid
      finalKeyIsB = conn.cancelKey == bKey
      finalVersion = conn.protocolVersion

      await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      try:
        await closeClient(scA)
      except CatchableError:
        discard
      await closeClient(scB)
      await closeServer(msB)

    waitFor testBody()
    # Sanity: the initial connect really used host A, and the two endpoints
    # differ — otherwise "failover changed the host" proves nothing.
    check initialPort == portA
    check portA != portB
    check finalState == csReady
    # pid/secretKey track the new backend (true even pre-fix); asserting them
    # pins down that the transport genuinely moved to B.
    check finalPid == bPid
    check initialVersion == pv30
    check finalKeyIsB
    check finalVersion == pv32
    # The fix: host/port copied from newConn, so they point at B — the host
    # cancel() will dial. Pre-fix, finalPort stays at portA (the dead host).
    check finalHostIsLoopback
    check finalPort == portB

suite "reconnectInPlace TLS field pairing":
  test "serverCertDer and its missing reason are copied from the fresh connection":
    ## Regression: `reconnectInPlace` must overwrite `serverCertDer` from the fresh
    ## connection. Pre-fix the stale DER survived the swap, so any post-reconnect
    ## reader (SCRAM channel binding — since #470 the tls-server-end-point hash is
    ## picked from the cert's own signatureAlgorithm) saw a cert that no longer
    ## matched the live transport.
    var preCertLen = -1
    var finalCertLen = -1
    var missingCleared = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        sc2 = await acceptAndReady(ms)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # Non-TLS mock leaves serverCertDer empty; seeding it distinguishes copy
      # from no-op.
      conn.serverCertDer = @[byte 0xDE, 0xAD, 0xBE, 0xEF]
      conn.serverCertMissing = "stale reason"
      preCertLen = conn.serverCertDer.len

      await conn.reconnectInPlace()
      finalCertLen = conn.serverCertDer.len
      missingCleared = conn.serverCertMissing.len == 0

      await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeClient(sc1)
      await closeClient(sc2)
      await closeServer(ms)

    waitFor testBody()
    check preCertLen == 4
    check finalCertLen == 0
    check missingCleared

suite "reconnectInPlace session state reset":
  ## Regression: reconnectInPlace must clear heldSessionLocks / sessionLockDirty
  ## (fresh backend never had them — else pool release fakes a lock leak) and
  ## sendBuf (symmetry with recvBuf; stale bytes must not survive the swap).
  test "heldSessionLocks / sessionLockDirty / sendBuf cleared across reconnect":
    var preHeld = -1
    var preDirty = false
    var preSendLen = -1
    var finalHeld = -1
    var finalDirty = true
    var finalSendLen = -1

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        sc2 = await acceptAndReady(ms)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # Seed the shape a typed advisoryLock + a partial send would leave.
      conn.heldSessionLocks = 3
      conn.sessionLockDirty = true
      conn.addSync() # stale bytes from a partial send
      preHeld = conn.heldSessionLocks
      preDirty = conn.sessionLockDirty
      preSendLen = conn.sendBuf.len

      await conn.reconnectInPlace()
      finalHeld = conn.heldSessionLocks
      finalDirty = conn.sessionLockDirty
      finalSendLen = conn.sendBuf.len

      await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeClient(sc1)
      await closeClient(sc2)
      await closeServer(ms)

    waitFor testBody()
    # Sanity: seeding took effect (otherwise "reset to 0" proves nothing).
    check preHeld == 3
    check preDirty
    check preSendLen > 0
    check finalHeld == 0
    check not finalDirty
    check finalSendLen == 0

## Regression: `stopListening` must not hang when it races a successful in-place
## reconnect by the listen pump.
##
## When the pump loses its transport it enters the auto-reconnect loop, and the
## moment `reconnectInPlace` swaps in a live transport it used to unconditionally
## restore `csListening`. A `stopListening` issued during that window set its stop
## signal (`csBusy`) only to have it overwritten by the reconnect's csListening,
## so the pump looped straight back into the recv loop and `await listenTask`
## never returned — a permanent hang.
##
## The fix routes the stop through `listenStopRequested`, which the pump checks
## right after `reconnectInPlace` succeeds (before restoring csListening) and at
## every other reconnect-loop yield point. We reproduce the race deterministically
## with the mock server: it withholds the re-LISTEN response until stopListening
## has suspended on the pump, then answers it — so the pump observes the stop just
## as the reconnect completes. The assertion is simply that stopListening returns
## (bounded by a `wait`) and leaves the freshly reconnected connection `csReady`.

suite "stopListening during reconnect":
  test "stopListening returns and leaves csReady when it races a reconnect":
    var finalState: PgConnState
    var finalChannels = -1
    var stopReturned = false
    var finalTaskNil = false
    var finalStopRequested = true
    var finalReconnecting = true

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")
      let reListenSeen = newFuture[void]("reListenSeen")
      let stopIssued = newFuture[void]("stopIssued")

      proc serverHandler() {.async.} =
        # Connection 1: initial connect + first LISTEN.
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1) # LISTEN "x"
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        # Wait until the pump is parked reading sc1, then kill the transport so
        # the pump enters its auto-reconnect loop.
        await pumpStarted
        await closeClient(sc1)
        # Connection 2: the reconnect target. acceptAndReady completes the
        # handshake; reconnectInPlace then re-LISTENs and parks awaiting our
        # response — that read is what `drainFrontendMessage` below observes.
        sc2 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc2) # re-LISTEN "x"
        # Pump is now suspended mid-reconnect (listenReconnecting = true).
        reListenSeen.complete()
        # Hold the LISTEN response until stopListening has suspended on the pump,
        # so the stop and the reconnect's completion genuinely race.
        await stopIssued
        await sendBytes(sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("x")
      pumpStarted.complete()

      try:
        # Wait until the pump is mid-reconnect, then stop. Pre-fix this hangs;
        # every `wait` here turns a regression into a test failure instead of a
        # stuck CI rather than relying on an unbounded await.
        await reListenSeen.wait(seconds(10))
        let stopFut = conn.stopListening()
        stopIssued.complete()
        await stopFut.wait(seconds(10))
        stopReturned = true
        finalState = conn.state
        finalChannels = conn.listenChannels.len
        # The pump must have fully exited and left no stale stop/reconnect state.
        finalTaskNil = conn.listenTask.isNil
        finalStopRequested = conn.listenStopRequested
        finalReconnecting = conn.listenReconnecting
      finally:
        # Always tear down — even if a `wait` above timed out — so a leaked mock
        # server socket can't break later tests in the suite. Unblock the server
        # handler first in case we never reached the stop.
        if not stopIssued.finished:
          stopIssued.complete()
        try:
          await serverFut.wait(seconds(10))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard
        if not sc2.isNil:
          try:
            await closeClient(sc2)
          except CatchableError:
            discard
        await closeServer(ms)

    waitFor testBody()
    # The fix: stopListening returns promptly instead of hanging, and the pump
    # exited without resuming the recv loop, leaving the reconnected connection
    # ready for reuse. Pre-fix `stopReturned` never becomes true (the await never
    # completes); the `wait` would raise first.
    check stopReturned
    check finalState == csReady
    # stopListening stops the pump but does not UNLISTEN, matching its contract.
    check finalChannels == 1
    # The pump handle is released and no stop/reconnect flag leaked — a fix that
    # left either set (e.g. a missed reset on the stop-wins path) would pass the
    # state check above but fail here.
    check finalTaskNil
    check not finalStopRequested
    check not finalReconnecting

  test "stopListening returns csClosed when it races a reconnect that cannot complete":
    # Covers the *other* stop-during-reconnect exit: the pump is mid-reconnect
    # but no live transport is ever restored, so the stop must drive it to
    # csClosed via the post-loop check — not the csReady reconnect-won path the
    # test above exercises. We kill the listener so every dial is refused, wait
    # until the pump is in its reconnect loop, then stop.
    var finalState: PgConnState
    var stopReturned = false
    var finalTaskNil = false
    var finalStopRequested = true
    var finalReconnecting = true

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")

      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1) # LISTEN "x"
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        # Wait until the pump is parked reading sc1, then kill the transport so
        # the pump enters its auto-reconnect loop.
        await pumpStarted
        # Take the listener down first so the pump's reconnect dials are refused
        # outright and it can never restore a live transport (a live listener
        # with no acceptor would instead hang the reconnect handshake).
        await closeServer(ms)
        await closeClient(sc1)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("x")
      pumpStarted.complete()
      await serverFut.wait(seconds(10))

      try:
        # Wait until the pump is inside its reconnect loop (it sleeps one backoff
        # interval before the first dial), so stopListening takes the
        # `listenReconnecting` branch. There is no server-side event to wait on
        # here — the reconnect dials are refused — so poll the flag, bounded so a
        # stuck pump fails rather than hangs.
        var spins = 0
        while not conn.listenReconnecting and spins < 10000:
          inc spins
          await sleepAsync(milliseconds(1))
        # Fail loudly if the window was missed: otherwise stopListening would take
        # the normal path, also land on csClosed via the dead transport, and pass
        # the assertions below without ever exercising the reconnecting branch.
        # `doAssert` (not `check`) because this runs inside an async proc, whose
        # effect signature forbids the `Exception` that `check` can raise.
        doAssert conn.listenReconnecting, "pump never entered its reconnect loop"
        let stopFut = conn.stopListening()
        await stopFut.wait(seconds(10))
        stopReturned = true
        finalState = conn.state
        finalTaskNil = conn.listenTask.isNil
        finalStopRequested = conn.listenStopRequested
        finalReconnecting = conn.listenReconnecting
      finally:
        try:
          await serverFut.wait(seconds(10))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard

    waitFor testBody()
    # The stop won the race before any reconnect completed: the pump exited via
    # the post-loop csClosed path, releasing its handle and clearing both flags.
    check stopReturned
    check finalState == csClosed
    check finalTaskNil
    check not finalStopRequested
    check not finalReconnecting

suite "listenPump async ErrorResponse":
  ## Regression: an asynchronous ErrorResponse delivered to the idle listen pump
  ## must not be silently discarded. PostgreSQL sends a FATAL ErrorResponse (e.g.
  ## 57P01 "terminating connection due to administrator command" on
  ## `pg_terminate_backend`) just before tearing down a backend. The pump's recv
  ## loop used to `discard` every message it got back, so that diagnostic was
  ## dropped on the floor; the loss was only noticed one recv later as the generic
  ## "Connection closed by server", and the server's actual reason never reached
  ## the caller.
  ##
  ## The fix raises the ErrorResponse from the recv loop so its reason drives the
  ## failure path. With channels subscribed the pump reconnects; when reconnection
  ## is then refused, the permanent-death notification must carry the original
  ## FATAL reason, not just a retry count. We reproduce it deterministically: the
  ## mock server completes the LISTEN, sends the FATAL, and closes; we then take
  ## the listener down so the single reconnect attempt is refused and assert the
  ## surfaced `PgListenError.msg` contains the server's reason.

  test "FATAL ErrorResponse reason surfaces in listen death instead of being discarded":
    var errored = false
    var reconnectionAttempted = false
    var finalState: PgConnState

    proc testBody() {.async.} =
      # Locals (not the test-scope vars) so the gcsafe `onListenError` callback
      # closes over stack memory. The captured string never escapes to a global —
      # under the chronos backend assigning a GC'd value to a module-level var
      # makes this async proc non-gcsafe — so its content is asserted in-place
      # below; only the non-GC'd bool/enum results flow out for the final checks.
      var cbErrored = false
      var cbErrMsg = ""
      var cbReconnectionAttempted = false
      let ms = startMockServer()
      var sc1: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")

      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1) # LISTEN "x"
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        # Pump is now parked in its recv loop. Deliver the async FATAL the way
        # `pg_terminate_backend` does — an ErrorResponse, then a close — and let
        # the pump observe it before the socket goes away.
        await pumpStarted
        # Take the listener down first so the pump's single reconnect dial is
        # refused → permanent death (a live listener with no acceptor would
        # instead hang the reconnect handshake).
        await closeServer(ms)
        await sendBytes(
          sc1,
          buildErrorResponse(
            "57P01", "terminating connection due to administrator command"
          ),
        )
        await closeClient(sc1)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # One refused reconnect attempt, minimum backoff: the pump dies permanently
      # so the death notification (carrying the FATAL reason) is observable.
      conn.listenReconnectMaxAttempts = 1
      conn.listenReconnectMaxBackoff = 1
      conn.onListenError(
        proc(err: ref PgListenError) {.gcsafe, raises: [].} =
          cbErrored = true
          cbErrMsg = err.msg
          cbReconnectionAttempted = err.reconnectionAttempted
      )
      await conn.listen("x")
      pumpStarted.complete()

      await serverFut.wait(seconds(10))

      # Poll for the death callback (one backoff step + a refused dial), bounded
      # so a regression that never surfaces the error fails instead of hanging.
      var spins = 0
      while not cbErrored and spins < 5000:
        inc spins
        await sleepAsync(milliseconds(2))

      finalState = conn.state
      errored = cbErrored
      reconnectionAttempted = cbReconnectionAttempted

      # The fix: the previously-discarded ErrorResponse's reason now reaches the
      # caller. Pre-fix the pump swallowed it and reported only a generic
      # transport loss, so this substring was absent. `doAssert` (not `check`)
      # because this runs inside an async proc whose effect signature forbids the
      # Exception `check` can raise.
      doAssert cbErrored, "listen pump never reported permanent death"
      doAssert "terminating connection due to administrator command" in cbErrMsg,
        "FATAL reason was discarded; death message was: " & cbErrMsg
      # Layered under the reconnect-failure context: it took the reconnect path
      # (channels present) and still preserved the original cause.
      doAssert "reconnection failed" in cbErrMsg

      try:
        await conn.close()
      except CatchableError:
        discard

    waitFor testBody()
    check errored
    check reconnectionAttempted
    check finalState == csClosed

proc dropAfterListen(ms: MockServer, pumpStarted: Future[void]) {.async.} =
  ## Serve the first session's LISTEN, then drop it once the pump runs.
  let sc = await acceptAndReady(ms)
  discard await drainFrontendMessage(sc) # LISTEN "x"
  await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
  await pumpStarted
  await closeClient(sc)

suite "listen reconnect after a failed redial":
  ## Regression: the retry loop ran inside the handler of the error that ended
  ## the pump, and on Nim >= 2.2.6 a failed redial there crashed it (SIGSEGV).

  test "a redial that loses the connection is followed by one that succeeds":
    var passed = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      let pumpStarted = newFuture[void]("pumpStarted")
      var sc3: MockClient

      proc serverHandler() {.async.} =
        await dropAfterListen(ms, pumpStarted)
        # Takes the login, then drops the session under the re-LISTEN.
        let sc2 = await acceptAndReady(ms)
        await closeClient(sc2)
        sc3 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc3)
        await sendBytes(sc3, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.listenReconnectMaxAttempts = 3
      conn.listenReconnectMaxBackoff = 1
      var reconnected = false
      conn.onReconnect(
        proc() {.gcsafe, raises: [].} =
          reconnected = true
      )
      await conn.listen("x")
      pumpStarted.complete()

      var spins = 0
      while not reconnected and spins < 3000:
        inc spins
        await sleepAsync(milliseconds(2))
      doAssert reconnected
      doAssert conn.state == csListening

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc3.isNil:
        try:
          await closeClient(sc3)
        except CatchableError:
          discard
      await closeServer(ms)
      passed = true

    waitFor testBody()
    check passed

suite "listen reconnect gives up on a refusal":
  test "a refused login ends an unlimited pump at once":
    var passed = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      let pumpStarted = newFuture[void]("pumpStarted")
      var redials = 0

      proc serverHandler() {.async.} =
        await dropAfterListen(ms, pumpStarted)
        try:
          while true:
            let sc = await ms.accept()
            inc redials
            await drainStartupMessage(sc)
            await sendBytes(
              sc,
              buildErrorResponse(
                "28P01", "password authentication failed for user \"test\"", "FATAL"
              ),
            )
            await closeClient(sc)
        except CatchableError:
          discard

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # No budget at all: only the classification can end the pump.
      conn.listenReconnectMaxAttempts = 0
      conn.listenReconnectMaxBackoff = 1
      var cbErr: ref PgListenError
      conn.onListenError(
        proc(err: ref PgListenError) {.gcsafe, raises: [].} =
          cbErr = err
      )
      await conn.listen("x")
      pumpStarted.complete()

      var spins = 0
      while cbErr == nil and spins < 2500:
        inc spins
        await sleepAsync(milliseconds(2))

      doAssert cbErr != nil, "listen pump kept redialing a refused login"
      doAssert "refusing this config" in cbErr.msg, cbErr.msg
      doAssert "password authentication failed" in cbErr.msg, cbErr.msg
      doAssert cbErr.reconnectionAttempted
      doAssert cbErr.attempts.len == 1
      doAssert not isTransientError(cbErr)
      doAssert conn.state == csClosed
      doAssert redials == 1, $redials
      # Past the next backoff step: another redial would have been counted.
      await sleepAsync(milliseconds(10 * listenBackoffUnitMs))
      doAssert redials == 1, $redials

      try:
        await conn.close()
      except CatchableError:
        discard
      await closeServer(ms)
      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      passed = true

    waitFor testBody()
    check passed

  proc refuseEvery(ms: MockServer) {.async.} =
    ## Answer every startup with a wrong-password refusal.
    try:
      while true:
        let st = await ms.accept()
        await drainStartupMessage(st)
        await sendBytes(
          st, buildErrorResponse("28P01", "password authentication failed", "FATAL")
        )
        await closeClient(st)
    except CatchableError:
      discard

  proc redialKeepsRetrying(
      reply: seq[byte],
      onReListen = false,
      refusingStandby = false,
      provider: CredentialsProvider = nil,
  ) {.async.} =
    ## The first redial gets `reply` to its startup (or, `onReListen`, to its
    ## re-LISTEN) and is closed; the next one succeeds. `refusingStandby`: a
    ## host listed ahead of it refuses every startup. `provider`: the config's
    ## `credentialsProvider`.
    let ms = startMockServer()
    let pumpStarted = newFuture[void]("pumpStarted")
    var sc3: MockClient

    proc serverHandler() {.async.} =
      await dropAfterListen(ms, pumpStarted)
      var sc2: MockClient
      if onReListen:
        sc2 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc2)
      else:
        sc2 = await ms.accept()
        await drainStartupMessage(sc2)
      await sendBytes(sc2, reply)
      await closeClient(sc2)
      sc3 = await acceptAndReady(ms)
      discard await drainFrontendMessage(sc3)
      await sendBytes(sc3, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))

    let serverFut = serverHandler()
    var cfg = mockConfig(ms.port)
    cfg.credentialsProvider = provider
    var standby: MockServer
    if refusingStandby:
      standby = startMockServer()
      discard refuseEvery(standby)
      cfg.hosts = @[
        HostEntry(host: "127.0.0.1", port: standby.port),
        HostEntry(host: "127.0.0.1", port: ms.port),
      ]
    let conn = await connect(cfg)
    conn.listenReconnectMaxAttempts = 3
    conn.listenReconnectMaxBackoff = 1
    var reconnected = false
    var cbErr: ref PgListenError
    conn.onReconnect(
      proc() {.gcsafe, raises: [].} =
        reconnected = true
    )
    conn.onListenError(
      proc(err: ref PgListenError) {.gcsafe, raises: [].} =
        cbErr = err
    )
    await conn.listen("x")
    pumpStarted.complete()

    var spins = 0
    while not reconnected and cbErr == nil and spins < 3000:
      inc spins
      await sleepAsync(milliseconds(2))

    doAssert cbErr == nil, "pump gave up: " & cbErr.msg
    doAssert reconnected
    doAssert conn.state == csListening

    try:
      await serverFut.wait(seconds(5))
    except CatchableError:
      discard
    try:
      await conn.close()
    except CatchableError:
      discard
    if not sc3.isNil:
      try:
        await closeClient(sc3)
      except CatchableError:
        discard
    await closeServer(ms)
    if refusingStandby:
      await closeServer(standby)

  test "a redial that meets a protocol violation keeps retrying":
    # 08P01 is a startup packet the server could not parse, not a refusal.
    waitFor redialKeepsRetrying(
      buildErrorResponse("08P01", "invalid startup packet layout", "FATAL")
    )

  test "a redial answered with an unlisted SQLSTATE keeps retrying":
    # A proxy's answer while the server wakes up, not the config's fault.
    waitFor redialKeepsRetrying(
      buildErrorResponse("XX000", "Couldn't connect to compute node", "FATAL")
    )

  test "a redial one host refuses while another restarts keeps retrying":
    # A refusal speaks for its own server: a standby that turns this password
    # away does not stop the pump while the primary restarts.
    waitFor redialKeepsRetrying(@[], refusingStandby = true)

  test "a redial an LDAP outage answers keeps retrying":
    # The server answers 28000 whether its LDAP server is down or the
    # credentials are wrong.
    waitFor redialKeepsRetrying(
      buildErrorResponse("28000", "LDAP authentication failed for user", "FATAL")
    )

  test "a redial whose provided token meets a 28P01 keeps retrying, asking again":
    # An expired token: the provider's next call may return a valid one.
    let calls = new int
    waitFor redialKeepsRetrying(
      buildErrorResponse("28P01", "password authentication failed", "FATAL"),
      provider = countingProvider(calls),
    )
    # The connect, the refused redial and the one that succeeded. A password
    # kept in the connection's config would fail the redials as a config fault.
    check calls[] == 3

  test "a FATAL ending the redial's re-LISTEN is not a refusal":
    # A listed SQLSTATE counts only as the startup's answer.
    waitFor redialKeepsRetrying(
      buildErrorResponse("42501", "terminating connection", "FATAL"), onReListen = true
    )

  test "a redial that reaches a server in recovery keeps retrying":
    var passed = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      let pumpStarted = newFuture[void]("pumpStarted")
      var sc3: MockClient

      proc serverHandler() {.async.} =
        await dropAfterListen(ms, pumpStarted)
        # A standby mid-failover takes the login but refuses the re-LISTEN.
        let sc2 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc2)
        await sendBytes(
          sc2,
          buildErrorResponse("25006", "cannot execute LISTEN during recovery") &
            buildReadyForQuery('I'),
        )
        # The promoted server takes both.
        sc3 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc3)
        await sendBytes(sc3, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        try:
          await closeClient(sc2)
        except CatchableError:
          discard

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.listenReconnectMaxAttempts = 3
      conn.listenReconnectMaxBackoff = 1
      var reconnected = false
      var cbErr: ref PgListenError
      conn.onReconnect(
        proc() {.gcsafe, raises: [].} =
          reconnected = true
      )
      conn.onListenError(
        proc(err: ref PgListenError) {.gcsafe, raises: [].} =
          cbErr = err
      )
      await conn.listen("x")
      pumpStarted.complete()

      var spins = 0
      while not reconnected and cbErr == nil and spins < 3000:
        inc spins
        await sleepAsync(milliseconds(2))

      doAssert cbErr == nil, "pump gave up: " & cbErr.msg
      doAssert reconnected
      doAssert conn.state == csListening

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc3.isNil:
        try:
          await closeClient(sc3)
        except CatchableError:
          discard
      await closeServer(ms)
      passed = true

    waitFor testBody()
    check passed

## Regression: with the listen pump parked inside a blocking `connect()`,
## asyncdispatch `close()` must return bounded instead of hanging on `await
## pump`, and `reconnectInPlace` must discard the freshly built transport rather
## than grafting it onto an already-closed `conn`.

suite "close during reconnect":
  test "close returns bounded and reconnectInPlace discards newConn on stop":
    var closeReturned = false
    var closedInBounded = false
    var stateAfterClose: PgConnState
    var taskNilAfterClose = false
    var pumpFinishedEventually = false
    var stateAfterSettle: PgConnState

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")
      let sc2Accepted = newFuture[void]("sc2Accepted")
      let closeCompleted = newFuture[void]("closeCompleted")

      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1) # LISTEN "x"
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        await pumpStarted
        await closeClient(sc1)
        # Accept the reconnect dial (TCP-level) but withhold the startup response
        # so the pump is parked inside connect().
        sc2 = await ms.accept()
        sc2Accepted.complete()
        # Release the handshake only after close() has finished, so the pump's
        # connect() returns into reconnectInPlace's post-connect stop-check.
        await closeCompleted
        try:
          await drainStartupMessage(sc2)
          await sendFullHandshake(sc2)
          # Answer the re-LISTEN too: if newConn were grafted, the pump reaches
          # csListening instead of hanging, so the assertion below fails loudly.
          discard await drainFrontendMessage(sc2) # re-LISTEN "x"
          await sendBytes(sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        except CatchableError:
          discard

      let saved = listenReconnectStopWaitMs
      listenReconnectStopWaitMs = 300
      defer:
        listenReconnectStopWaitMs = saved

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.listenReconnectMaxAttempts = 0
      conn.listenReconnectMaxBackoff = 1
      await conn.listen("x")
      pumpStarted.complete()

      await sc2Accepted.wait(seconds(10))

      # Capture the pump future before close() nils listenTask; its `finished`
      # is the direct signal of pump exit after the handshake is released.
      let pumpFut = conn.listenTask

      let t0 = getMonoTime()
      let closeFut = conn.close()
      try:
        await closeFut.wait(seconds(5))
        closeReturned = true
      except CatchableError:
        discard
      let elapsedNs = getMonoTime().ticks - t0.ticks
      closedInBounded = elapsedNs < 2_000_000_000
      stateAfterClose = conn.state
      taskNilAfterClose = conn.listenTask.isNil
      closeCompleted.complete()

      # Let the mock finish the handshake, then poll pumpFut.finished directly.
      var spins = 0
      while not pumpFut.finished and spins < 5000:
        inc spins
        await sleepAsync(milliseconds(2))
      pumpFinishedEventually = pumpFut.finished

      # Re-sample after settle: grafting newConn would move csClosed → csReady →
      # csListening; the post-connect stop-check must leave it csClosed.
      stateAfterSettle = conn.state

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await closeClient(sc2)
      except CatchableError:
        discard
      await closeServer(ms)

    waitFor testBody()
    check closeReturned
    check closedInBounded
    check stateAfterClose == csClosed
    check taskNilAfterClose
    check pumpFinishedEventually
    # Core assertion: newConn was discarded, not grafted (else csListening).
    check stateAfterSettle == csClosed

  # Only asyncdispatch bounds the stop and orphans the pump; on chronos the
  # caller cancels the stop instead ("listen cancelled while the pump is
  # reconnecting").
  when hasAsyncDispatch:
    test "stopListening timeout raises PgTimeoutError, marks csClosed, preserves flag":
      # Same mock shape as the close test above, but stopping via stopListening():
      # the bounded wait must raise PgTimeoutError, mark csClosed, nil listenTask
      # (so a follow-up close() does not re-wait the orphan), and keep
      # listenStopRequested set so the orphan's post-connect check stays armed.
      var raisedPgTimeout = false
      var msgHasStopListening = false
      var flagPreserved = false
      var taskNilAfterRaise = false
      var stateAfterRaise: PgConnState

      proc testBody() {.async.} =
        var stopMsg = ""
        let ms = startMockServer()
        var sc1, sc2: MockClient
        let pumpStarted = newFuture[void]("pumpStarted")
        let sc2Accepted = newFuture[void]("sc2Accepted")
        let stopReturned = newFuture[void]("stopReturned")

        proc serverHandler() {.async.} =
          sc1 = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc1)
          await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          await pumpStarted
          await closeClient(sc1)
          sc2 = await ms.accept()
          sc2Accepted.complete()
          # Release the handshake only after stopListening returned, so the pump's
          # connect() unwinds into the stop-check with the orphan already detached.
          await stopReturned
          try:
            await drainStartupMessage(sc2)
            await sendFullHandshake(sc2)
            discard await drainFrontendMessage(sc2)
            await sendBytes(
              sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I')
            )
          except CatchableError:
            discard

        let saved = listenReconnectStopWaitMs
        listenReconnectStopWaitMs = 300
        defer:
          listenReconnectStopWaitMs = saved

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        conn.listenReconnectMaxAttempts = 0
        conn.listenReconnectMaxBackoff = 1
        await conn.listen("x")
        pumpStarted.complete()

        await sc2Accepted.wait(seconds(10))

        let pumpFut = conn.listenTask
        try:
          await conn.stopListening().wait(seconds(5))
        except PgTimeoutError as e:
          raisedPgTimeout = true
          stopMsg = e.msg
        except CatchableError:
          discard
        flagPreserved = conn.listenStopRequested
        taskNilAfterRaise = conn.listenTask.isNil
        stateAfterRaise = conn.state
        msgHasStopListening = "stopListening" in stopMsg
        stopReturned.complete()

        # Drain the orphan so tear-down doesn't leave a live future dangling.
        var spins = 0
        while not pumpFut.finished and spins < 5000:
          inc spins
          await sleepAsync(milliseconds(2))

        try:
          await serverFut.wait(seconds(5))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard
        try:
          await closeClient(sc2)
        except CatchableError:
          discard
        await closeServer(ms)

      waitFor testBody()
      check raisedPgTimeout # PgTimeoutError is a PgConnectionError subtype
      check msgHasStopListening
      check flagPreserved
      check taskNilAfterRaise
      check stateAfterRaise == csClosed

    test "stopListening orphan-raise releases pending waitNotification and refuses new ones":
      # The orphan pump dispatches no notifications, so an in-flight waiter must be
      # failed rather than left to deadlock, and a new one refused via csClosed.
      var waiterFailed = false
      var newWaiterRejected = false

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc1, sc2: MockClient
        let pumpStarted = newFuture[void]("pumpStarted")
        let sc2Accepted = newFuture[void]("sc2Accepted")
        let stopDone = newFuture[void]("stopDone")

        proc serverHandler() {.async.} =
          sc1 = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc1)
          await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          await pumpStarted
          await closeClient(sc1)
          sc2 = await ms.accept()
          sc2Accepted.complete()
          await stopDone
          try:
            await drainStartupMessage(sc2)
            await sendFullHandshake(sc2)
            discard await drainFrontendMessage(sc2)
            await sendBytes(
              sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I')
            )
          except CatchableError:
            discard

        let saved = listenReconnectStopWaitMs
        listenReconnectStopWaitMs = 200
        defer:
          listenReconnectStopWaitMs = saved

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        conn.listenReconnectMaxAttempts = 0
        conn.listenReconnectMaxBackoff = 1
        await conn.listen("x")
        pumpStarted.complete()
        await sc2Accepted.wait(seconds(10))

        # The waiter parks before stopListening and must be failed the instant
        # orphan-raise fires. The transport is gone, so it must report
        # PgConnectionError — the same type the fresh call below gets.
        let waitFut = conn.waitNotification()

        try:
          await conn.stopListening().wait(seconds(5))
        except CatchableError:
          discard

        try:
          discard await waitFut.wait(seconds(2))
        except PgConnectionError:
          waiterFailed = true
        except CatchableError:
          discard

        # A new waitNotification must be refused immediately (state=csClosed).
        try:
          discard await conn.waitNotification().wait(seconds(1))
        except PgConnectionError:
          newWaiterRejected = true
        except CatchableError:
          discard

        stopDone.complete()
        try:
          await serverFut.wait(seconds(5))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard
        try:
          await closeClient(sc2)
        except CatchableError:
          discard
        await closeServer(ms)

      waitFor testBody()
      check waiterFailed
      check newWaiterRejected

  test "stopListening after close() orphan does not clear the flag or resurrect":
    # After close() orphans the pump, stopListening() takes the early-return path
    # (listenTask already nil'd). Clearing listenStopRequested there would rearm
    # the orphan's post-connect graft and resurrect the closed connection.
    var stateAfterStopListening: PgConnState
    var flagAfterStopListening = false
    var stateAfterSettle: PgConnState

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")
      let sc2Accepted = newFuture[void]("sc2Accepted")
      let handshakeReleased = newFuture[void]("handshakeReleased")

      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1)
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        await pumpStarted
        await closeClient(sc1)
        sc2 = await ms.accept()
        sc2Accepted.complete()
        await handshakeReleased
        try:
          await drainStartupMessage(sc2)
          await sendFullHandshake(sc2)
          discard await drainFrontendMessage(sc2)
          await sendBytes(sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        except CatchableError:
          discard

      let saved = listenReconnectStopWaitMs
      listenReconnectStopWaitMs = 200
      defer:
        listenReconnectStopWaitMs = saved

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.listenReconnectMaxAttempts = 0
      conn.listenReconnectMaxBackoff = 1
      await conn.listen("x")
      pumpStarted.complete()
      await sc2Accepted.wait(seconds(10))

      let pumpFut = conn.listenTask
      # close() orphans the pump (asyncdispatch) — flag stays set, listenTask nil'd.
      try:
        await conn.close().wait(seconds(5))
      except CatchableError:
        discard

      # stopListening on the closed connection: the early return must leave the
      # flag alone, or the unwinding connect() grafts and resurrects conn.
      try:
        await conn.stopListening().wait(seconds(5))
      except CatchableError:
        discard
      stateAfterStopListening = conn.state
      flagAfterStopListening = conn.listenStopRequested

      handshakeReleased.complete()
      var spins = 0
      while not pumpFut.finished and spins < 5000:
        inc spins
        await sleepAsync(milliseconds(2))
      stateAfterSettle = conn.state

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await closeClient(sc2)
      except CatchableError:
        discard
      await closeServer(ms)

    waitFor testBody()
    when hasAsyncDispatch:
      check stateAfterStopListening == csClosed
      # Core assertion: the flag survives while an orphan pump is still live.
      check flagAfterStopListening
      check stateAfterSettle == csClosed

  test "stopListening racing a reconnect discards newConn on both backends":
    # Backend-independent guard for reconnectInPlace's post-connect stop-check.
    # The close()-based test above only reaches it on asyncdispatch — chronos
    # cancels the pump inside connect() instead. Here connect() completes
    # *normally* with the stop flag already set, so the check must discard
    # newConn; without it the graft would leave the connection csReady.
    var stateAfterStop: PgConnState

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")
      let sc2Accepted = newFuture[void]("sc2Accepted")
      let releaseHandshake = newFuture[void]("releaseHandshake")

      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1) # LISTEN "x"
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        await pumpStarted
        await closeClient(sc1)
        # Accept the reconnect dial (TCP-level) but withhold the startup response
        # so the pump parks inside connect() until releaseHandshake fires.
        sc2 = await ms.accept()
        sc2Accepted.complete()
        await releaseHandshake
        try:
          await drainStartupMessage(sc2)
          await sendFullHandshake(sc2)
          # Answer a re-LISTEN too: if newConn were grafted the pump progresses
          # and the assertion below fails loudly. With the stop-check intact
          # newConn is already closed, so this read falls into the except.
          discard await drainFrontendMessage(sc2) # re-LISTEN "x"
          await sendBytes(sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        except CatchableError:
          discard

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.listenReconnectMaxAttempts = 0
      conn.listenReconnectMaxBackoff = 1
      await conn.listen("x")
      pumpStarted.complete()

      # Pump is now parked inside connect() (TCP accepted, handshake withheld),
      # listenReconnecting = true.
      await sc2Accepted.wait(seconds(10))

      # stopListening() sets the flag synchronously before its first suspension,
      # so by the time this future is returned the flag is guaranteed set — the
      # handshake release below cannot beat it.
      let stopFut = conn.stopListening()
      releaseHandshake.complete()
      try:
        await stopFut.wait(seconds(5))
      except CatchableError:
        discard
      stateAfterStop = conn.state

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await closeClient(sc2)
      except CatchableError:
        discard
      await closeServer(ms)

    waitFor testBody()
    # Unguarded on purpose: both backends end csClosed with the stop-check, and
    # csReady without it — chronos included, unlike the close()-based test.
    check stateAfterStop == csClosed

suite "listen/unlisten restart and the parked waiter":
  ## Regression: these restart the pump, and failing the parked
  ## `waitNotification` across that window reported a routine subscription
  ## change as `PgStateError` on a healthy connection.
  ##
  ## Test-scope results stay non-GC'd (chronos rejects an async proc that
  ## assigns a GC'd value to a module-level var); strings are checked in place.

  test "adding a channel keeps the waiter, which then gets the notification":
    var waiterGotNotification = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN a
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # stopListening's empty query
        await sendBytes(sc, buildEmptyQueryResponse() & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # LISTEN b
        await sendBytes(
          sc,
          buildCommandComplete("LISTEN") & buildReadyForQuery('I') &
            buildNotificationResponse(42'i32, "b", "hello"),
        )

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("a")
      let waitFut = conn.waitNotification()
      await conn.listen("b")
      try:
        let notif = await waitFut.wait(seconds(5))
        waiterGotNotification = notif.channel == "b" and notif.payload == "hello"
      except CatchableError as e:
        echo "waiter did not survive the restart: ", e.name, ": ", e.msg
      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check waiterGotNotification

  test "the last unlisten releases the waiter":
    # Nothing restarts the pump once the last channel is gone, so a kept waiter
    # would hang.
    var releasedAsStateError = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN a
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # stopListening's empty query
        await sendBytes(sc, buildEmptyQueryResponse() & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # UNLISTEN a
        await sendBytes(sc, buildCommandComplete("UNLISTEN") & buildReadyForQuery('I'))

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("a")
      let waitFut = conn.waitNotification()
      await conn.unlisten("a")
      try:
        discard await waitFut.wait(seconds(5))
      except PgStateError as e:
        releasedAsStateError = "Listener stopped" in e.msg
        if not releasedAsStateError:
          echo "unexpected PgStateError message: ", e.msg
      except CatchableError as e:
        echo "unexpected error: ", e.name, ": ", e.msg
      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check releasedAsStateError

when hasAsyncDispatch:
  import std/asyncnet

  suite "stopListening send failure":
    ## Regression: `stopListening` whose stop-signal query fails must not leave the
    ## pump running behind a nil'd `listenTask`.
    ##
    ## On asyncdispatch `abortListenTask`'s `cancelAndWait` is a no-op, and the
    ## failed `sendMsg` only marks csClosed — the socket stays open, so the pump sits
    ## in a recv nothing will break. `stopListening` then returned csClosed with
    ## `listenTask = nil` and `listenStopRequested` cleared, leaving an untrackable
    ## pump that reconnects the moment its recv finally fails and resurrects the
    ## "closed" connection into csListening.
    ##
    ## The fix mirrors close(): close the transport to break the parked recv, wait
    ## bounded, and keep the stop flag set if the pump did not stop.
    test "failed stop query does not leave a resurrecting pump":
      var stateAfterStop: PgConnState
      var taskNilAfterStop = false
      var pumpStoppedAfterStop = false
      var flagAfterStop = false
      var stateAfterSettle: PgConnState
      var pumpFinishedAfterSettle = false
      var secondDialSeen = false

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc1, sc2: MockClient
        let stopReturned = newFuture[void]("stopReturned")

        proc serverHandler() {.async.} =
          sc1 = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc1) # LISTEN "x"
          await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          # Stay silent so the pump parks in a healthy recv.
          await stopReturned
          await closeClient(sc1)
          # A dial here means the pump outlived stopListening. Answer it fully so
          # a surviving pump reaches csListening and the assertions fail loudly.
          try:
            sc2 = await ms.accept()
            secondDialSeen = true
            await drainStartupMessage(sc2)
            await sendFullHandshake(sc2)
            discard await drainFrontendMessage(sc2) # re-LISTEN "x"
            await sendBytes(
              sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I')
            )
          except CatchableError:
            discard

        let saved = listenReconnectStopWaitMs
        listenReconnectStopWaitMs = 300
        defer:
          listenReconnectStopWaitMs = saved

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        conn.listenReconnectMaxAttempts = 0
        conn.listenReconnectMaxBackoff = 1
        await conn.listen("x")
        let pumpFut = conn.listenTask
        let realSock = conn.socket

        # Fail only the stop-signal query: a closed AsyncSocket rejects the write
        # while the pump stays parked in its live recv on the real socket. That
        # is the abort path — a send failure that does not stop the pump.
        let deadSock = newAsyncSocket(buffered = false)
        deadSock.close()
        conn.socket = deadSock

        try:
          await conn.stopListening().wait(seconds(5))
        except CatchableError:
          discard
        stateAfterStop = conn.state
        taskNilAfterStop = conn.listenTask.isNil
        pumpStoppedAfterStop = pumpFut.finished
        flagAfterStop = conn.listenStopRequested
        conn.socket = realSock
        stopReturned.complete()

        # Long enough for a surviving pump to fail its recv, serve one backoff
        # step and dial again.
        await sleepAsync(milliseconds(10 * listenBackoffUnitMs))
        stateAfterSettle = conn.state
        pumpFinishedAfterSettle = pumpFut.finished

        # Ends the handler's wait for a dial that should never come.
        await closeServer(ms)
        try:
          await serverFut.wait(seconds(2))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard
        try:
          await closeClient(sc1)
        except CatchableError:
          discard
        try:
          if sc2 != nil:
            await closeClient(sc2)
        except CatchableError:
          discard

      waitFor testBody()
      check stateAfterStop == csClosed
      check taskNilAfterStop
      # Either the pump stopped, or the flag stays armed to disarm the orphan.
      check (pumpStoppedAfterStop or flagAfterStop)
      # Core assertions: no reconnect dial, no resurrection.
      check not secondDialSeen
      check stateAfterSettle == csClosed
      check pumpFinishedAfterSettle

when hasChronos:
  suite "listen cancelled across the pump restart":
    ## `listen` on a csListening connection stops the pump with
    ## `keepWaiter = true`, so a cancellation must not leave that waiter parked
    ## with no pump to complete it. Here the cancellation propagates into the
    ## pump and its own teardown releases the waiter as csClosed; `listen`'s
    ## compensating `failNotifyWaiter` covers the paths where the pump survives
    ## the stop, which is why the stop call sits inside its `try`.
    test "cancelling listen does not strand the waiter kept across the stop":
      var waiterReleased = false

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc: MockClient
        let stopQuerySeen = newFuture[void]("stopQuerySeen")
        let releaseServer = newFuture[void]("releaseServer")

        proc serverHandler() {.async.} =
          sc = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc) # LISTEN a
          await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          discard await drainFrontendMessage(sc) # stopListening's empty query
          # Withhold the reply so the stop stays suspended: that is the window
          # the cancellation has to land in.
          stopQuerySeen.complete()
          await releaseServer

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        await conn.listen("a")
        let waitFut = conn.waitNotification()
        let listenFut = conn.listen("b")
        try:
          await stopQuerySeen.wait(seconds(10))
          await cancelAndWait(listenFut)
          try:
            discard await waitFut.wait(seconds(5))
            echo "waiter completed instead of failing"
          except PgError:
            waiterReleased = true
          except CatchableError as e:
            # Includes the `wait` timing out, i.e. the waiter was stranded.
            echo "waiter not released: ", e.name, ": ", e.msg
        finally:
          if not releaseServer.finished:
            releaseServer.complete()
          try:
            await serverFut.wait(seconds(5))
          except CatchableError:
            discard
          try:
            await conn.close()
          except CatchableError:
            discard
          if not sc.isNil:
            try:
              await closeClient(sc)
            except CatchableError:
              discard
          await closeServer(ms)

      waitFor testBody()
      check waiterReleased

    test "cancelling the stop joins the pump instead of orphaning it":
      ## Regression: cancelling `stopListening` while its unblocking query was
      ## still in flight nil'd `listenTask` with the pump still parked in
      ## `recvMessage`. That disarmed `close()`'s own pump teardown, so `close()`
      ## returned with an untracked task still holding the transport.
      ##
      ## The window needs a `sendMsg` that actually suspends, so the server
      ## stops reading and a large filler write saturates the socket first; the
      ## stop query then queues behind it on the writer.
      var pumpFinishedAfterCancel = false
      var taskNilAfterCancel = false
      var stopSuspended = false

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc: MockClient
        let releaseServer = newFuture[void]("releaseServer")

        proc serverHandler() {.async.} =
          sc = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc) # LISTEN a
          await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          # Stop reading: everything the client writes from here piles up in the
          # socket buffers, which is what makes the stop query suspend.
          await releaseServer

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        await conn.listen("a")
        let pump = conn.listenTask
        let filler = conn.sendMsg(newSeq[byte](32 * 1024 * 1024))
        await sleepAsync(milliseconds(100))
        let stopFut = conn.stopListening()
        await sleepAsync(milliseconds(100))
        try:
          stopSuspended = not stopFut.finished
          await cancelAndWait(stopFut)
          pumpFinishedAfterCancel = pump != nil and pump.finished
          taskNilAfterCancel = conn.listenTask == nil
        finally:
          await cancelAndWait(filler)
          if not releaseServer.finished:
            releaseServer.complete()
          try:
            await serverFut.wait(seconds(5))
          except CatchableError:
            discard
          try:
            await conn.close()
          except CatchableError:
            discard
          if not sc.isNil:
            try:
              await closeClient(sc)
            except CatchableError:
              discard
          await closeServer(ms)

      waitFor testBody()
      check stopSuspended # otherwise the cancellation missed the window
      # Dropping the reference is what disarms close(), so the pump has to be
      # already down by the time the reference goes.
      check taskNilAfterCancel
      check pumpFinishedAfterCancel

proc rejectedUpFront(fut: Future[void]): bool =
  ## Already failed with `ValueError`: raised before the call's first await.
  fut.failed and fut.error of ValueError

suite "listen/unlisten reject a bad channel up front":
  ## Regression: the NUL check ran after the pump was stopped, and an empty name
  ## reached the server, so a bad name cost the running pump a restart (and the
  ## parked waiter, if that failed), and a closed connection reported its state
  ## instead of the bad name.

  test "a bad channel leaves the running pump and its waiter alone":
    var listenRejected = 0
    var unlistenRejected = 0
    var samePump = false
    var stillListening = false
    var waiterGotNotification = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient
      let badCallsDone = newFuture[void]("badCallsDone")

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN a
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        # A pump stop would send an empty query here; nothing answers it.
        await badCallsDone
        await sendBytes(sc, buildNotificationResponse(42'i32, "a", "hello"))

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("a")
      let pump = conn.listenTask
      let waitFut = conn.waitNotification()
      for name in ["a\0b", ""]:
        # Not awaited: a regressed call suspends on the unanswered pump stop.
        if not conn.listen(name).rejectedUpFront:
          break
        inc listenRejected
        if not conn.unlisten(name).rejectedUpFront:
          break
        inc unlistenRejected
      samePump = conn.listenTask == pump and not pump.finished
      stillListening = conn.state == csListening
      badCallsDone.complete()
      try:
        let notif = await waitFut.wait(seconds(5))
        waiterGotNotification = notif.channel == "a" and notif.payload == "hello"
      except CatchableError as e:
        echo "waiter did not get the notification: ", e.name, ": ", e.msg
      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check listenRejected == 2
    check unlistenRejected == 2
    check samePump
    check stillListening
    check waiterGotNotification

  test "a bad channel on a closed connection raises ValueError":
    var listenRejected = 0
    var unlistenRejected = 0

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await serverFut.wait(seconds(5))
      await conn.close()
      for name in ["a\0b", ""]:
        if conn.listen(name).rejectedUpFront:
          inc listenRejected
        if conn.unlisten(name).rejectedUpFront:
          inc unlistenRejected
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check listenRejected == 2
    check unlistenRejected == 2

suite "listen round trip failure keeps the surviving channels pumped":
  ## Regression: `listen`/`unlisten` stop the pump before their own round trip,
  ## and a round trip rejected by a *live* server re-raised without restarting
  ## it. The connection was left csReady with the earlier channels still
  ## subscribed and nothing reading the socket, so their notifications were lost
  ## silently — the caller saw only the error for the channel it was adding, and
  ## `onListenError` never fired for the ones that went deaf.

  test "a rejected LISTEN restarts the pump and the kept waiter still fires":
    var listenRejected = false
    var waiterGotNotification = false
    var stateAfter: PgConnState

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN a
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # stopListening's empty query
        await sendBytes(sc, buildEmptyQueryResponse() & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # LISTEN b, rejected
        # The notification rides along in the same write and stays buffered behind
        # ReadyForQuery, so only a restarted listen pump can ever read it.
        await sendBytes(
          sc,
          buildErrorResponse("42501", "permission denied for channel b") &
            buildReadyForQuery('I') &
            buildNotificationResponse(42'i32, "a", "still delivered"),
        )

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("a")
      let waitFut = conn.waitNotification()
      try:
        await conn.listen("b")
        doAssert false, "the rejected LISTEN should have raised"
      except PgQueryError:
        listenRejected = true
      except CatchableError as e:
        echo "unexpected error from listen: ", e.name, ": ", e.msg
      stateAfter = conn.state
      try:
        let notif = await waitFut.wait(seconds(5))
        waiterGotNotification =
          notif.channel == "a" and notif.payload == "still delivered"
      except CatchableError as e:
        # Includes the `wait` timing out, i.e. channel "a" went deaf.
        echo "channel a stopped delivering: ", e.name, ": ", e.msg
      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check listenRejected
    check stateAfter == csListening
    check waiterGotNotification

  test "a LISTEN that loses the connection reports pump death to both APIs":
    # The other half of the same recovery: with the connection gone the channels
    # can never be pumped again, so an `onNotify`-only subscriber goes deaf.
    var cbErrored = false
    # 0 = returned, 1 = PgListenError (both APIs told), 2 = some other error.
    var waiterOutcome = -1

    proc testBody() {.async.} =
      var cbFired = false
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN a
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # stopListening's empty query
        await sendBytes(sc, buildEmptyQueryResponse() & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc) # LISTEN b — answered by a close
        await closeClient(sc)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.onListenError(
        proc(err: ref PgListenError) {.gcsafe, raises: [].} =
          cbFired = true
      )
      await conn.listen("a")
      let waitFut = conn.waitNotification()
      try:
        await conn.listen("b")
        doAssert false, "the LISTEN should have failed with the connection"
      except CatchableError:
        discard
      try:
        discard await waitFut.wait(seconds(5))
        waiterOutcome = 0
      except PgListenError:
        waiterOutcome = 1
      except CatchableError:
        waiterOutcome = 2
      cbErrored = cbFired

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeServer(ms)

    waitFor testBody()
    check cbErrored
    check waiterOutcome == 1

suite "close() after the listen pump died":
  ## Regression: `checkListenAlive` tested `listenError` before `closedByUser`,
  ## and `close()` does not clear `listenError`. A deliberate close after a
  ## permanent pump death still raised `PgListenError` — a `PgConnectionError`
  ## subtype — so a reconnect-on-failure loop kept resurrecting a connection the
  ## application had shut down, instead of seeing the `PgStateError` that says
  ## reconnecting is not the recovery here.

  test "waitNotification reports the deliberate close, not the dead pump":
    # 0 = returned, 1 = PgStateError (fixed), 2 = PgListenError (regression),
    # 3 = some other error.
    var outcome = -1
    var pumpDied = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN x
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        await pumpStarted
        # No listener for the redial: refused, not stalled in the handshake.
        await closeServer(ms)
        await closeClient(sc)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # One refused reconnect attempt: the pump dies permanently and records
      # `listenError`, which is the state `close()` has to outrank.
      conn.listenReconnectMaxAttempts = 1
      conn.listenReconnectMaxBackoff = 1
      await conn.listen("x")
      pumpStarted.complete()

      await serverFut.wait(seconds(10))
      var spins = 0
      while conn.listenError == nil and spins < 5000:
        inc spins
        await sleepAsync(milliseconds(2))
      pumpDied = conn.listenError != nil
      doAssert pumpDied, "listen pump never recorded a permanent death"

      try:
        await conn.close()
      except CatchableError:
        discard
      try:
        discard await conn.waitNotification()
        outcome = 0
      except PgStateError:
        outcome = 1
      except PgListenError:
        outcome = 2
      except CatchableError:
        outcome = 3

      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard

    waitFor testBody()
    check pumpDied
    check outcome == 1

suite "listen during the pump's reconnect":
  ## Regression: `reconnectInPlace` holds `csReady` while it re-issues its own
  ## LISTENs, and `listen` decided "is a pump running?" from state alone. A call
  ## landing in that window passed `checkReady`, put a second query on the wire
  ## alongside the pump's, and then orphaned the live pump by overwriting
  ## `listenTask`. The reconnecting pump has to be stopped first, exactly like a
  ## `csListening` one.

  test "listen stops the reconnecting pump instead of racing it":
    var listenReturned = false
    var oldPumpFinished = false
    var pumpReplaced = false
    var finalState: PgConnState
    var finalChannels = -1

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc1, sc2: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")
      let reListenSeen = newFuture[void]("reListenSeen")
      let listenIssued = newFuture[void]("listenIssued")

      proc serverHandler() {.async.} =
        sc1 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc1) # LISTEN x
        await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        # Kill the transport so the pump enters its auto-reconnect loop.
        await pumpStarted
        await closeClient(sc1)
        sc2 = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc2) # re-LISTEN x
        # The pump is now suspended inside reconnectInPlace: csReady, but with
        # a round trip of its own outstanding.
        reListenSeen.complete()
        await listenIssued
        await sendBytes(sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        discard await drainFrontendMessage(sc2) # LISTEN y, only after the stop
        await sendBytes(sc2, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.listenReconnectMaxBackoff = 1
      await conn.listen("x")
      pumpStarted.complete()

      try:
        await reListenSeen.wait(seconds(10))
        let reconnectingPump = conn.listenTask
        let listenFut = conn.listen("y")
        listenIssued.complete()
        await listenFut.wait(seconds(10))
        listenReturned = true
        # The pump that was mid-reconnect must have exited, and the connection
        # must be driven by the single fresh pump `listen` started.
        oldPumpFinished = reconnectingPump.finished
        pumpReplaced = not conn.listenTask.isNil and conn.listenTask != reconnectingPump
        finalState = conn.state
        finalChannels = conn.listenChannels.len
      finally:
        if not listenIssued.finished:
          listenIssued.complete()
        try:
          await serverFut.wait(seconds(10))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard
        if not sc2.isNil:
          try:
            await closeClient(sc2)
          except CatchableError:
            discard
        await closeServer(ms)

    waitFor testBody()
    check listenReturned
    check oldPumpFinished
    check pumpReplaced
    check finalState == csListening
    check finalChannels == 2

when hasChronos:
  suite "a cancelled waitNotification stops reserving the queue head":
    ## Regression: the queue-head reservation tested only `failed`, and chronos
    ## gives cancellation a state of its own. Between `wait()` cancelling the
    ## waiter and its coroutine resuming to clear the registration, the head
    ## stayed reserved for a waiter that would never pop it, so the next caller
    ## was refused with "Another waitNotification is already active" and the
    ## notification was stuck behind it. asyncdispatch never cancels a future,
    ## so only chronos can reach this state.

    test "a notification queued behind a cancelled waiter is served to the next caller":
      var served = false
      var payloadMatched = false

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc: MockClient
        let listenDone = newFuture[void]("listenDone")

        proc serverHandler() {.async.} =
          sc = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc) # LISTEN a
          await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          await listenDone
          await sendBytes(sc, buildNotificationResponse(42'i32, "a", "queued"))

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        await conn.listen("a")
        # Install `wait()`'s mid-cancellation state — waiter cancelled, registration
        # not yet cleared — directly, so the window is not a timing race.
        let stale = newFuture[void]("stale waiter")
        conn.notifyWaiter = stale
        await cancelAndWait(stale)
        doAssert conn.notifyWaiter.cancelled()

        listenDone.complete()
        var spins = 0
        while conn.notifyQueue.len == 0 and spins < 5000:
          inc spins
          await sleepAsync(milliseconds(2))
        doAssert conn.notifyQueue.len == 1, "pump never queued the notification"

        try:
          let notif = await conn.waitNotification().wait(seconds(5))
          served = true
          payloadMatched = notif.channel == "a" and notif.payload == "queued"
        except CatchableError as e:
          echo "next caller refused: ", e.name, ": ", e.msg

        try:
          await serverFut.wait(seconds(5))
        except CatchableError:
          discard
        try:
          await conn.close()
        except CatchableError:
          discard
        if not sc.isNil:
          try:
            await closeClient(sc)
          except CatchableError:
            discard
        await closeServer(ms)

      waitFor testBody()
      check served
      check payloadMatched

when hasChronos:
  suite "listen cancelled with channels still subscribed":
    ## Regression: the `CancelledError` arm released only the waiter it kept
    ## across the stop. Cancelling the call does not unsubscribe the channels
    ## the stopped pump was carrying, so they stayed subscribed with nothing
    ## reading them — `listenError` nil, `checkListenAlive` still reporting the
    ## connection healthy and an `onNotify`-only subscriber silently deaf. The
    ## recovery a failed round trip gets has to run here too.

    test "cancelling listen reports the pump loss to both APIs":
      var cbErrored = false
      # 0 = returned, 1 = PgListenError (both APIs told), 2 = some other error.
      var waiterOutcome = -1

      proc testBody() {.async.} =
        var cbFired = false
        let ms = startMockServer()
        var sc: MockClient
        let listenBSeen = newFuture[void]("listenBSeen")
        let releaseServer = newFuture[void]("releaseServer")

        proc serverHandler() {.async.} =
          sc = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc) # LISTEN a
          await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          discard await drainFrontendMessage(sc) # stopListening's empty query
          await sendBytes(sc, buildEmptyQueryResponse() & buildReadyForQuery('I'))
          discard await drainFrontendMessage(sc) # LISTEN b
          # Withhold the reply: the cancellation has to land with the stop
          # already done and channel "a" still subscribed.
          listenBSeen.complete()
          await releaseServer

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        conn.onListenError(
          proc(err: ref PgListenError) {.gcsafe, raises: [].} =
            cbFired = true
        )
        await conn.listen("a")
        let waitFut = conn.waitNotification()
        let listenFut = conn.listen("b")
        try:
          await listenBSeen.wait(seconds(10))
          await cancelAndWait(listenFut)
          cbErrored = cbFired
          try:
            discard await waitFut.wait(seconds(5))
            waiterOutcome = 0
          except PgListenError:
            waiterOutcome = 1
          except CatchableError:
            waiterOutcome = 2
        finally:
          if not releaseServer.finished:
            releaseServer.complete()
          try:
            await serverFut.wait(seconds(5))
          except CatchableError:
            discard
          try:
            await conn.close()
          except CatchableError:
            discard
          if not sc.isNil:
            try:
              await closeClient(sc)
            except CatchableError:
              discard
          await closeServer(ms)

      waitFor testBody()
      check cbErrored
      check waiterOutcome == 1

when hasChronos:
  suite "listen cancelled while the pump is reconnecting":
    ## The reconnecting branch of `stopListening` must tear the pump down on
    ## cancellation exactly like the normal path does: leaving it running while
    ## the `finally` clears `listenStopRequested` would let the restart in
    ## `listen` put a second reader on the same socket. Today the cancellation
    ## also reaches the pump through the awaited future, so this pins the
    ## outcome rather than the branch.

    test "the reconnecting pump is torn down instead of left beside a new one":
      var oldPumpFinished = false
      var taskCleared = false
      var finalState: PgConnState

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc1, sc2: MockClient
        let pumpStarted = newFuture[void]("pumpStarted")
        let reListenSeen = newFuture[void]("reListenSeen")
        let releaseServer = newFuture[void]("releaseServer")

        proc serverHandler() {.async.} =
          sc1 = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc1) # LISTEN x
          await sendBytes(sc1, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
          await pumpStarted
          await closeClient(sc1) # push the pump into its reconnect loop
          sc2 = await acceptAndReady(ms)
          discard await drainFrontendMessage(sc2) # re-LISTEN x
          # Withhold the reply: the cancellation must land with the pump
          # suspended inside reconnectInPlace.
          reListenSeen.complete()
          await releaseServer

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        conn.listenReconnectMaxBackoff = 1
        await conn.listen("x")
        pumpStarted.complete()

        try:
          await reListenSeen.wait(seconds(10))
          let reconnectingPump = conn.listenTask
          let listenFut = conn.listen("y")
          await sleepAsync(milliseconds(50)) # let it park on the pump
          await cancelAndWait(listenFut)
          oldPumpFinished = reconnectingPump.finished
          taskCleared = conn.listenTask.isNil
          finalState = conn.state
        finally:
          if not releaseServer.finished:
            releaseServer.complete()
          try:
            await serverFut.wait(seconds(5))
          except CatchableError:
            discard
          try:
            await conn.close()
          except CatchableError:
            discard
          if not sc2.isNil:
            try:
              await closeClient(sc2)
            except CatchableError:
              discard
          await closeServer(ms)

      waitFor testBody()
      check oldPumpFinished
      check taskCleared
      check finalState == csClosed

suite "LISTEN/UNLISTEN recovery on a connection that is alive but busy":
  ## `stopListening`'s reconnecting branch returns without forcing `csReady`, so
  ## a concurrent caller can leave the connection `csBusy` before `listen`
  ## resumes and `checkReady` raises. The channels stay subscribed with no pump,
  ## so both APIs must hear the pump death — but the state is left alone, since
  ## forcing `csClosed` would kill the other caller's in-flight work.
  test "a busy live connection keeps its state but reports the pump death":
    var cbFired = false
    var stateAfter: PgConnState
    var errLatched = false
    var latchedTransportAlive = false
    # 0 = returned, 1 = PgListenStoppedError (fixed), 2 = PgConnectionError
    # (regression: a reconnect loop would re-dial), 3 = some other error.
    var waiterOutcome = -1

    proc testBody() {.async.} =
      let conn = PgConnection(
        state: csBusy, # a concurrent caller owns the round trip
        notifyQueue: initDeque[Notification](),
        listenTask: newFuture[void]("listenTask"),
        config: ConnConfig(),
      )
      conn.listenChannels.incl("a")
      conn.onListenError(
        proc(err: ref PgListenError) {.gcsafe, raises: [].} =
          cbFired = true
      )
      let waitFut = newFuture[void]("waitNotification")
      conn.notifyWaiter = waitFut

      conn.restartPumpOrFailWaiter(restarted = true)

      stateAfter = conn.state
      errLatched = conn.listenError != nil
      if errLatched:
        latchedTransportAlive = conn.listenError.transportAlive
      try:
        await waitFut
        waiterOutcome = 0
      except PgListenStoppedError:
        waiterOutcome = 1
      except PgConnectionError:
        waiterOutcome = 2
      except CatchableError:
        waiterOutcome = 3

    waitFor testBody()
    check stateAfter == csBusy
    check errLatched
    check cbFired
    # The transport is fine and the recovery is another `listen()`, so a
    # `PgConnectionError` here would re-dial a live connection for nothing.
    check waiterOutcome == 1
    # The push API still gets the structured error, flag included.
    check latchedTransportAlive

  test "a cancelled LISTEN round trip is reported as a connection failure":
    ## A cancel inside our own `simpleQuery` leaves `csBusy` with the reply
    ## undrained, which no later `listen()` can recover. Calling that
    ## transport-alive stranded the caller: a `PgStateError` fires no reconnect.
    var stateAfter: PgConnState
    var latchedTransportAlive = true
    # 0 = returned, 1 = PgListenStoppedError (regression), 2 = PgConnectionError
    # (fixed), 3 = some other error.
    var waiterOutcome = -1

    proc testBody() {.async.} =
      let conn = PgConnection(
        state: csClosed, # `invalidateOnCancel` left it here
        notifyQueue: initDeque[Notification](),
        listenTask: newFuture[void]("listenTask"),
        config: ConnConfig(),
      )
      conn.listenChannels.incl("a")
      let waitFut = newFuture[void]("waitNotification")
      conn.notifyWaiter = waitFut

      conn.restartPumpOrFailWaiter(restarted = true)

      stateAfter = conn.state
      if conn.listenError != nil:
        latchedTransportAlive = conn.listenError.transportAlive
      try:
        await waitFut
        waiterOutcome = 0
      except PgListenStoppedError:
        waiterOutcome = 1
      except PgConnectionError:
        waiterOutcome = 2
      except CatchableError:
        waiterOutcome = 3

    waitFor testBody()
    check stateAfter == csClosed
    check not latchedTransportAlive
    check waiterOutcome == 2

  test "a cancelled round trip marks the connection closed at the source":
    ## The state a cancellation leaves belongs to the frame that was driving the
    ## wire, not to whoever notices later: `csBusy` with an undrained reply made
    ## every later call fail `checkReady` with a `PgStateError` no reconnect
    ## loop acts on.
    let conn = PgConnection(
      state: csBusy,
      pendingSyncs: 1,
      notifyQueue: initDeque[Notification](),
      config: ConnConfig(),
    )
    conn.invalidateOnCancel()
    check conn.state == csClosed
    expect PgConnectionError:
      conn.checkNotClosed()

  test "a cancelled round trip that never reached the wire keeps the connection":
    ## The mirror of the case above, and the reason the two are told apart by
    ## `pendingSyncs` rather than by `csBusy`: the backend owes nothing, so
    ## there is no undrained reply and nothing for a later call to trip over.
    ## Retiring here would discard a healthy connection every time a `race` or a
    ## service shutdown cancels an operation before its first write.
    let conn = PgConnection(
      state: csBusy, notifyQueue: initDeque[Notification](), config: ConnConfig()
    )
    conn.invalidateOnCancel()
    check conn.state == csReady
    conn.checkReady()

  test "a cancelled round trip releases the transport, not just the state":
    ## The caller is told the connection is dead, and nothing else necessarily
    ## closes it.
    var connectedAfter = true

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      doAssert conn.isConnected(), "precondition: the transport must be live"
      # As a cancel inside `simpleQuery` leaves it: taken busy, request sent,
      # reply never drained.
      conn.state = csBusy
      conn.pendingSyncs = 1
      conn.invalidateOnCancel()
      # The close is fire-and-forget, but `closeTransport` is re-entrant by
      # *awaiting* the in-flight teardown, so this is a join, not a poll.
      await conn.closeTransport()
      connectedAfter = conn.isConnected()

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check not connectedAfter

  when hasChronos:
    test "the base writer is closed even without a base reader beside it":
      ## The two stream handles are independently nullable, and the teardown
      ## closes each on its own: nesting the writer's close under the reader's
      ## would leak the writer's fd and skip its `tcsBaseWriter` report.
      var writerClosed = false

      proc testBody() {.async.} =
        let ms = startMockServer()
        var sc: MockClient

        proc serverHandler() {.async.} =
          sc = await acceptAndReady(ms)

        let serverFut = serverHandler()
        let conn = await connect(mockConfig(ms.port))
        let writer = conn.baseWriter
        doAssert writer != nil and not writer.closed()
        # A connection holding a writer with no reader beside it.
        conn.baseReader = nil
        conn.reader = nil
        await conn.closeTransport()
        writerClosed = writer.closed()

        try:
          await serverFut.wait(seconds(5))
        except CatchableError:
          discard
        if not sc.isNil:
          try:
            await closeClient(sc)
          except CatchableError:
            discard
        await closeServer(ms)

      waitFor testBody()
      check writerClosed

  test "only a sync point of its own settles a Flush-terminated batch":
    ## A cursor writes its Execute batch terminated by Flush, so no
    ## ReadyForQuery is coming for it. A reply owed for an *earlier* sync point
    ## must not be mistaken for one: it was sent for what came before the
    ## batch, and clearing the wire on it hands the next borrower a connection
    ## with the cursor's rows still in the stream. The Sync the cursor sends
    ## when it is exhausted or closed is the one that does settle it.
    var afterFlush = true
    var afterEarlierReply = true
    var afterOwnSync = false

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.state = csBusy
      # An op whose reply is still owed, then the cursor's Flush batch behind it.
      await conn.sendMsg(encodeSync())
      var batch: seq[byte]
      batch.addExecute("_cursor_1", 5)
      batch.addFlush()
      await conn.sendMsg(batch)
      afterFlush = conn.wireSettled

      await sendBytes(sc, buildReadyForQuery('I'))
      discard await conn.recvMessage()
      afterEarlierReply = conn.wireSettled

      await conn.sendMsg(encodeSync())
      await sendBytes(sc, buildReadyForQuery('I'))
      discard await conn.recvMessage()
      afterOwnSync = conn.wireSettled

      try:
        await closeClient(sc)
      except CatchableError:
        discard
      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      await closeServer(ms)
      await conn.closeTransport()

    waitFor testBody()
    check not afterFlush
    check not afterEarlierReply
    check afterOwnSync

  test "a connection that dies after the busy death reports it as a failure":
    # `transportAlive` is latched at pump death; once the transport is lost later,
    # reconnecting is the recovery again and PgConnectionError must come back.
    # 0 = PgConnectionError (fixed), 1 = PgStateError (stale flag), 2 = other.
    var outcome = -1

    proc testBody() {.async.} =
      let conn = PgConnection(
        state: csBusy,
        notifyQueue: initDeque[Notification](),
        listenTask: newFuture[void]("listenTask"),
        config: ConnConfig(),
      )
      conn.listenChannels.incl("a")
      conn.restartPumpOrFailWaiter(restarted = true) # latches transportAlive = true
      conn.state = csClosed # the transport is lost afterwards
      try:
        discard await conn.waitNotification(milliseconds(10))
        outcome = 2
      except PgConnectionError:
        outcome = 0
      except PgStateError:
        outcome = 1
      except CatchableError:
        outcome = 2

    waitFor testBody()
    check outcome == 0

  test "a lost connection reports the same death without transportAlive":
    var latchedTransportAlive = true
    var waiterTransportAlive = true
    # 0 = returned, 1 = PgListenError, 2 = some other error.
    var waiterOutcome = -1

    proc testBody() {.async.} =
      let conn = PgConnection(
        state: csClosed, # the transport really is gone
        notifyQueue: initDeque[Notification](),
        listenTask: newFuture[void]("listenTask"),
        config: ConnConfig(),
      )
      conn.listenChannels.incl("a")
      let waitFut = newFuture[void]("waitNotification")
      conn.notifyWaiter = waitFut

      conn.restartPumpOrFailWaiter(restarted = true)

      if conn.listenError != nil:
        latchedTransportAlive = conn.listenError.transportAlive
      try:
        await waitFut
        waiterOutcome = 0
      except PgListenError as e:
        waiterOutcome = 1
        waiterTransportAlive = e.transportAlive
      except CatchableError:
        waiterOutcome = 2

    waitFor testBody()
    check waiterOutcome == 1
    check not latchedTransportAlive
    check not waiterTransportAlive

suite "A restarted listen pump clears the recorded death":
  ## Regression: `listenError` was latched forever. A `retire = false`
  ## death leaves the transport alive, so a later `listen()` legitimately
  ## restarts the pump — but `checkListenAlive` kept re-raising the stale error,
  ## killing `waitNotification` for the rest of a connection whose push API was
  ## delivering normally.
  test "waitNotification works again after a successful re-listen":
    var errCleared = false
    # 0 = returned, 1 = PgTimeoutError (fixed), 2 = PgListenError (regression),
    # 3 = some other error.
    var outcome = -1

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN x
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      # A pump death on a connection that never lost its transport — exactly
      # what `restartPumpOrFailWaiter` records for a busy live connection.
      conn.notifyListenDeath(
        "stale pump death", reconnectionAttempted = false, retire = false
      )
      doAssert conn.listenError != nil, "precondition: a death must be recorded"

      await conn.listen("x")
      errCleared = conn.listenError == nil
      try:
        discard await conn.waitNotification(milliseconds(200))
        outcome = 0
      except PgTimeoutError:
        outcome = 1
      except PgListenError:
        outcome = 2
      except CatchableError:
        outcome = 3

      try:
        await serverFut.wait(seconds(5))
      except CatchableError:
        discard
      try:
        await conn.close()
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check errCleared
    check outcome == 1

suite "close() during a LISTEN round trip":
  ## Regression: `restartPumpOrFailWaiter` lumped a deliberate `close()` in with
  ## a lost connection and reported the stopped pump to the push API as a
  ## `PgListenError` — a `PgConnectionError` subtype — so an `onListenError`
  ## handler that reconnects would re-dial the connection the application had
  ## just shut down. The pull API already gave `closedByUser` precedence.

  test "a close racing listen() stays off the push API":
    var pushErrors = 0
    var listenFailed = false
    # 1 = PgStateError (fixed), 2 = PgListenError (regression), 3 = other.
    var outcome = -1

    proc testBody() {.async.} =
      let ms = startMockServer()
      var sc: MockClient
      let pumpStarted = newFuture[void]("pumpStarted")
      let listenIssued = newFuture[void]("listenIssued")

      proc serverHandler() {.async.} =
        sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN "x"
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        await pumpStarted
        discard await drainFrontendMessage(sc) # stopListening's empty query
        await sendBytes(sc, buildEmptyQueryResponse() & buildReadyForQuery('I'))
        # The second LISTEN goes unanswered: the round trip is still in flight
        # when close() takes the connection down.
        discard await drainFrontendMessage(sc) # LISTEN "b"
        listenIssued.complete()

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      conn.onListenError(
        proc(err: ref PgListenError) {.gcsafe, raises: [].} =
          pushErrors.inc
      )
      await conn.listen("x")
      pumpStarted.complete()

      let listenFut = conn.listen("b")
      await listenIssued.wait(seconds(10))
      await conn.close()
      try:
        await listenFut.wait(seconds(10))
      except CatchableError:
        listenFailed = true

      try:
        discard await conn.waitNotification()
        outcome = 0
      except PgStateError:
        outcome = 1
      except PgListenError:
        outcome = 2
      except CatchableError:
        outcome = 3

      try:
        await serverFut.wait(seconds(10))
      except CatchableError:
        discard
      if not sc.isNil:
        try:
          await closeClient(sc)
        except CatchableError:
          discard
      await closeServer(ms)

    waitFor testBody()
    check listenFailed
    check pushErrors == 0
    check outcome == 1

suite "waitNotification timeout":
  test "one just short of InfiniteDuration reads as none":
    # chronos' `wait` overflowed adding it to the clock.
    proc testBody(): Future[string] {.async.} =
      let ms = startMockServer()
      let waiting = newFuture[void]("waiting")

      proc serverHandler(): Future[MockClient] {.async.} =
        let sc = await acceptAndReady(ms)
        discard await drainFrontendMessage(sc) # LISTEN "x"
        await sendBytes(sc, buildCommandComplete("LISTEN") & buildReadyForQuery('I'))
        # Only once the waiter is parked: a queued one returns without a wait.
        await waiting
        await sendBytes(sc, buildNotificationResponse(42'i32, "x", "hello"))
        return sc

      let serverFut = serverHandler()
      let conn = await connect(mockConfig(ms.port))
      await conn.listen("x")
      let notifFut = conn.waitNotification(nanoseconds(int64.high - 1))
      waiting.complete()
      result = (await notifFut.wait(seconds(10))).payload
      let sc = await serverFut
      try:
        await conn.close()
      except CatchableError:
        discard
      await closeClient(sc)
      await closeServer(ms)

    check waitFor(testBody()) == "hello"

listenBackoffUnitMs = savedBackoffUnitMs
