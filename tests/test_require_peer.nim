import std/unittest

when defined(posix):
  import std/[importutils, os, strutils, tempfiles]
  from std/posix import Uid, geteuid, RLimit, RLIMIT_NOFILE, getrlimit, setrlimit

  import ../async_postgres/[async_backend, pg_connection, pg_errors]
  from ../async_postgres/pg_connection/buffer_io import
    checkPeer, dialTargets, resolveTargets
  from ../async_postgres/pg_connection/conf_files import osUserInfo
  import mock_pg_server
  when hasAsyncDispatch:
    from std/asyncnet import close

  privateAccess(PgConnection)

  const OtherUser = "no-such-user"

  proc peerConfig(host: string, port: int, peer: string): ConnConfig =
    initConnConfig(
      host = host,
      port = port,
      user = "test",
      database = "test",
      sslMode = sslDisable,
      connectTimeout = seconds(5),
      requirePeer = peer,
    )

  proc countBytes(ms: MockServer): Future[int] {.async.} =
    ## What one client sends before it hangs up.
    let client = await ms.accept()
    try:
      while true:
        discard await client.readN(1)
        inc result
    except CatchableError:
      discard
    await client.closeClient()

  template withSocketDir(body: untyped) =
    let dir {.inject.} = createTempDir("async_pg_peer_", "")
    try:
      body
    finally:
      removeDir(dir)

  suite "requirePeer":
    # Empty for a uid with no passwd entry, as in `docker run -u`.
    let me = osUserInfo().name

    test "a server run by the named user is accepted":
      proc run(dir, me: string): Future[PgConnState] {.async.} =
        let ms = startMockServerUnix(dir / ".s.PGSQL.5432")
        let serverFut = ms.acceptAndReady()
        let conn = await connect(peerConfig(dir, 5432, me))
        result = conn.state
        await conn.close()
        let client = await serverFut
        await client.closeClient()
        await ms.closeServer()

      if me.len == 0:
        skip()
      else:
        withSocketDir:
          check waitFor(run(dir, me)) == csReady

    test "another user's is refused before anything is sent":
      proc run(dir: string): Future[(ref CatchableError, int)] {.async.} =
        let ms = startMockServerUnix(dir / ".s.PGSQL.5432")
        let received = ms.countBytes()
        var err: ref CatchableError
        try:
          let conn = await connectToHost(
            peerConfig(dir, 5432, OtherUser), HostEntry(host: dir, port: 5432)
          )
          await conn.close()
        except CatchableError as e:
          err = e
        let n = await received.wait(seconds(5))
        await ms.closeServer()
        return (err, n)

      if me.len == 0:
        skip()
      else:
        withSocketDir:
          let (err, received) = waitFor run(dir)
          require err != nil
          check err of PgSecurityError
          check "requirepeer specifies \"" & OtherUser & "\", but the server runs as \"" &
            me & "\"" in err.msg
          check received == 0

    test "a TCP host is not checked":
      proc run(): Future[PgConnState] {.async.} =
        let ms = startMockServer()
        let serverFut = ms.acceptAndReady()
        let conn = await connect(peerConfig("127.0.0.1", ms.port, OtherUser))
        result = conn.state
        await conn.close()
        let client = await serverFut
        await client.closeClient()
        await ms.closeServer()

      check waitFor(run()) == csReady

    test "cancel refuses it too, sending no key":
      proc run(dir, me: string): Future[(ref CatchableError, int)] {.async.} =
        let ms = startMockServerUnix(dir / ".s.PGSQL.5432")
        let serverFut = ms.acceptAndReady()
        let conn = await connect(peerConfig(dir, 5432, me))
        let client = await serverFut
        # Stands in for the socket changing hands after the connect.
        conn.config.requirePeer = OtherUser
        let received = ms.countBytes()
        var err: ref CatchableError
        try:
          await conn.cancel()
        except CatchableError as e:
          err = e
        let n = await received.wait(seconds(5))
        await conn.close()
        await client.closeClient()
        await ms.closeServer()
        return (err, n)

      if me.len == 0:
        skip()
      else:
        withSocketDir:
          let (err, received) = waitFor run(dir, me)
          require err != nil
          check err of PgSecurityError
          check received == 0

    test "a failed lookup refuses the server but is transient":
      proc run(dir, me: string): Future[(cint, ref CatchableError)] {.async.} =
        let ms = startMockServerUnix(dir / ".s.PGSQL.5432")
        let received = ms.countBytes()
        let targets = await resolveTargets(dir, 5432)
        let dialed = await dialTargets(targets)
        # With no descriptor left, the user database cannot be opened.
        var saved: RLimit
        doAssert getrlimit(RLIMIT_NOFILE, saved) == 0
        var none = RLimit(rlim_cur: 0, rlim_max: saved.rlim_max)
        doAssert setrlimit(RLIMIT_NOFILE, none) == 0
        let lookupErr = osUserInfo(geteuid()).err
        var err: ref CatchableError
        try:
          checkPeer(dialed, peerConfig(dir, 5432, me))
        except CatchableError as e:
          err = e
        doAssert setrlimit(RLIMIT_NOFILE, saved) == 0
        when hasChronos:
          await dialed.stream.closeWait()
        else:
          dialed.stream.close()
        discard await received.wait(seconds(5))
        await ms.closeServer()
        return (lookupErr, err)

      if me.len == 0:
        skip()
      else:
        withSocketDir:
          let (lookupErr, err) = waitFor run(dir, me)
          if lookupErr == 0:
            # A user database that needs no descriptor, as on macOS.
            skip()
          else:
            require err != nil
            check err of PgUnavailableError
            check isTransientError(err)

    test "an unknown user ID is not a failed lookup":
      let info = osUserInfo(Uid(1_999_999_999))
      check info.name == ""
      check info.err == 0
