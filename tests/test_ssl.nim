import std/[unittest, strutils, os, base64, options]

import cert_fixtures
import mock_pg_server
import ../async_postgres/[async_backend, pg_bytes, pg_protocol]
from ../async_postgres/pg_auth import computeTlsServerEndpoint
from ../async_postgres/pg_pkcs8 import EncryptedKeyMsg, WrongPassphraseMsg

import ../async_postgres/pg_connection/types
import ../async_postgres/pg_connection {.all.}
import ../async_postgres/pg_connection/ssl {.all.}
import ../async_postgres/pg_connection/lifecycle {.all.}
from ../async_postgres/pg_connection/buffer_io import oneLine
import ../async_postgres/pg_connection/simple_query {.all.}
import ./clear_pg_env

import std/importutils
privateAccess(PgConnection)
clearPgEnv()

when hasAsyncDispatch and not defined(ssl):
  # `tests/config.nims` defines `ssl` for the asyncdispatch backend. Without it
  # the OpenSSL implementation is not compiled and this file's OpenSSL suites
  # vanish from the run silently, leaving a green build over untested code.
  {.
    error:
      "the asyncdispatch test build must define `ssl` (see tests/config.nims); without it the OpenSSL path is never compiled"
  .}

import std/tempfiles
when defined(posix):
  from std/posix import mkfifo, dup, dup2, close

when hasChronos:
  import ../async_postgres/pg_bearssl {.all.}
  import chronos/streams/tlsstream
  import bearssl/abi/bearssl_ssl as bssl
  import bearssl/[ec, x509]
  from bearssl/brssl import x509NoanchorInit

when hasAsyncDispatch:
  import std/asyncnet
  when defined(ssl):
    import std/[dynlib, net, openssl]

proc sendAuthOkAndReady(client: MockClient): Future[void] {.async.} =
  await sendBytes(client, buildAuthOk() & buildReadyForQuery('I'))

proc drainUntilClose(client: MockClient): Future[void] {.async.} =
  ## Drain the Terminate message sent by the client on close.
  try:
    discard await drainFrontendMessage(client)
  except CatchableError:
    discard

when defined(posix):
  template capturedStderr(body: untyped): string =
    ## What ``body`` writes to stderr.
    let path = genTempPath("pg_stderr_", ".txt")
    let f = open(path, fmWrite)
    let saved = dup(2)
    doAssert saved >= 0
    var text = ""
    try:
      doAssert dup2(f.getFileHandle, 2) >= 0
      body
    finally:
      stderr.flushFile()
      discard dup2(saved, 2)
      discard close(saved)
      f.close()
      text = readFile(path)
      removeFile(path)
    text

proc canSeeCertRequest(): bool =
  ## Without the symbol (Apple's system libssl) sslcertmode=require is refused.
  when hasChronos:
    true
  else:
    sslSetCertCb != nil

suite "SslMode and ConnConfig defaults":
  test "ConnConfig zero init":
    let config = ConnConfig()
    check config.sslMode == sslDisable
    check config.sslRootCert == ""
    check config.sslCert == ""
    check config.sslKey == ""
    check config.channelBinding == cbPrefer
    check config.sslNegotiation == sslnPostgres
    check config.requireAuth == {}
    check not config.keepAlive

suite "sniName":
  test "returns host for DNS name when sslSni is true":
    check sniName("db.example.com", true) == "db.example.com"

  test "empty when sslSni is false":
    check sniName("db.example.com", false) == ""

  test "empty for empty host (hostaddr-only)":
    check sniName("", true) == ""

  test "empty for IPv4 literal (RFC 6066)":
    check sniName("127.0.0.1", true) == ""
    check sniName("10.0.0.1", true) == ""

  test "empty for IPv6 literal (RFC 6066)":
    check sniName("::1", true) == ""
    check sniName("2001:db8::1", true) == ""

  test "empty for bracketed IPv6 and zone-scoped literals":
    check sniName("[::1]", true) == ""
    check sniName("[2001:db8::1]", true) == ""
    check sniName("fe80::1%eth0", true) == ""

  test "empty for an empty-zone literal":
    # Undialable, but still an IP literal, never a name.
    check sniName("fe80::1%", true) == ""
    check sniName("[fe80::1%]", true) == ""

  test "returns hostname that only looks numeric":
    check sniName("db1.example.com", true) == "db1.example.com"

suite "SSL negotiation - server rejects SSL":
  test "an 'N' reply is refused in every sslmode that requires TLS":
    var sslReqLength, sslReqMagic: int32

    proc testBody(mode: SslMode): Future[ref PgError] {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          let sslReq = await readN(st, 8)
          sslReqLength = decodeInt32(sslReq, 0)
          sslReqMagic = decodeInt32(sslReq, 4)
          await sendBytes(st, @[byte('N')])
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: mode,
        sslRootCert:
          if mode == sslRequire:
            ""
          else:
            readCert("ca.crt"),
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        result = e

      await serverFut
      await closeServer(ms)

    for mode in [sslRequire, sslVerifyCa, sslVerifyFull]:
      checkpoint $mode
      sslReqLength = 0
      sslReqMagic = 0
      let err = waitFor testBody(mode)
      require err != nil
      check err of PgSecurityError
      check "Server does not support SSL" in err.msg
      check sslReqLength == 8'i32
      check sslReqMagic == 80877103'i32

  when hasChronos:
    test "sslVerifyFull with an IP-literal host is rejected up front (BearSSL)":
      # Regression: BearSSL matches only dNSName SANs, so verify-full with an
      # IP-literal host must fail fast with a clear PgConnectionError instead of
      # attempting a handshake that could never verify the peer identity.
      var raised = false

      proc testBody() {.async.} =
        let ms = startMockServer()

        proc serverHandler() {.async.} =
          let st = await ms.accept()
          try:
            discard await readN(st, 8)
            await sendBytes(st, @[byte('S')])
          except CatchableError:
            discard
          await closeClient(st)

        let serverFut = serverHandler()

        let config = ConnConfig(
          host: "127.0.0.1",
          port: ms.port,
          user: "test",
          database: "test",
          sslMode: sslVerifyFull,
          sslRootCert: readCert("ca.crt"),
        )

        try:
          let conn = await connect(config)
          await conn.close()
        except PgConnectionError as e:
          raised = true
          doAssert "not supported on the chronos/BearSSL backend" in e.msg,
            "expected the up-front BearSSL rejection, got: " & e.msg

        await serverFut
        await closeServer(ms)

      waitFor testBody()
      check raised

  test "sslPrefer falls through to plain text when server responds N":
    var connState: PgConnState
    var connSslEnabled: bool

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8)
          await sendBytes(st, @[byte('N')])
          await drainStartupMessage(st)
          await sendAuthOkAndReady(st)
          await drainUntilClose(st)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslPrefer,
      )

      let conn = await connect(config)
      connState = conn.state
      connSslEnabled = conn.sslEnabled
      await conn.close()

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check connState == csReady
    check connSslEnabled == false

suite "SSL negotiation - error handling":
  test "connection closed during SSL negotiation raises PgError":
    var raised = false
    var transient = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslPrefer,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        transient = isTransientError(e)

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check raised
    # Also how a proxy with nothing behind it yet answers.
    check transient

  test "an unexpected SSL response byte is a protocol violation":
    var raised = false
    var msgHasUnexpected = false
    var msgHasRawByte = false
    var protocolViolation = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8)
          await sendBytes(st, @[0x1B'u8]) # ESC: must not reach the message raw
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        msgHasUnexpected = "Unexpected" in e.msg and "\\x1B" in e.msg
        msgHasRawByte = '\x1B' in e.msg
        protocolViolation = e.parent of PgProtocolError

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check raised
    check msgHasUnexpected
    check not msgHasRawByte
    check protocolViolation

  proc sslRequestErrorReply(text: string): Future[ref PgConnectionError] {.async.} =
    ## The error `connect` raises when the server answers the SSLRequest with
    ## a pre-3.0 error carrying `text`.
    let ms = startMockServer()

    proc serverHandler() {.async.} =
      let st = await ms.accept()
      try:
        discard await readN(st, 8)
        await sendBytes(st, buildPreV3Error(text))
      except CatchableError:
        discard
      await closeClient(st)

    let serverFut = serverHandler()

    let config = ConnConfig(
      host: "127.0.0.1",
      port: ms.port,
      user: "test",
      database: "test",
      sslMode: sslPrefer,
    )

    try:
      let conn = await connect(config)
      await conn.close()
    except PgConnectionError as e:
      result = e

    await serverFut
    await closeServer(ms)

  test "a fork failure in reply to the SSLRequest is reported without its text":
    let err = waitFor sslRequestErrorReply(
      "could not fork new process for connection: out of memory\n"
    )
    require err != nil
    check "error response during SSL exchange" in err.msg
    check "could not fork" notin err.msg
    # Not a protocol violation: the server just could not serve the request.
    check err.parent != nil
    check not (err.parent of PgProtocolError)
    check isTransientError(err)

  test "an error reply to the SSLRequest other than a failed fork is not transient":
    # A server that predates SSL support, or not PostgreSQL.
    let err = waitFor sslRequestErrorReply("unsupported frontend protocol\n")
    require err != nil
    check "error response during SSL exchange" in err.msg
    check "unsupported" notin err.msg
    check not isTransientError(err)

  proc handshakeError(ending: seq[byte]): Future[ref PgConnectionError] {.async.} =
    ## The error `connect` raises when the server accepts the SSLRequest, reads
    ## the ClientHello, then sends `ending` and closes.
    let ms = startMockServer()

    proc serverHandler() {.async.} =
      let st = await ms.accept()
      try:
        discard await readN(st, 8)
        await sendBytes(st, @[byte('S')])
        let header = await readN(st, 5)
        discard await readN(st, (int(header[3]) shl 8) or int(header[4]))
        if ending.len > 0:
          await sendBytes(st, ending)
          # Close only once the client has read it: an early close could reset it.
          discard await readN(st, 1)
      except CatchableError:
        discard
      await closeClient(st)

    let serverFut = serverHandler()
    let config = ConnConfig(
      host: "127.0.0.1",
      port: ms.port,
      user: "test",
      database: "test",
      sslMode: sslRequire,
    )
    try:
      let conn = await connect(config)
      await conn.close()
    except PgConnectionError as e:
      result = e
    await serverFut
    await closeServer(ms)

  test "a TLS handshake the server cuts short is transient":
    # A server going down mid-handshake: a bare close, or a close_notify alert.
    for ending in [newSeq[byte](), @[0x15'u8, 0x03, 0x03, 0x00, 0x02, 0x01, 0x00]]:
      let err = waitFor handshakeError(ending)
      require err != nil
      check err.attempts[0] of PgUnavailableError
      check isTransientError(err)

  test "a TLS handshake the server ends with a fatal alert is not transient":
    let handshakeFailure = @[0x15'u8, 0x03, 0x03, 0x00, 0x02, 0x02, 0x28]
    let err = waitFor handshakeError(handshakeFailure)
    require err != nil
    check not (err.attempts[0] of PgUnavailableError)
    check not isTransientError(err)

  test "a direct TLS handshake the server breaks off is not transient":
    # How a server before PostgreSQL 17 answers the ClientHello: it reads it as
    # a startup packet of a bad length and closes.
    proc testBody(): Future[ref PgConnectionError] {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          let header = await readN(st, 5)
          discard await readN(st, (int(header[3]) shl 8) or int(header[4]))
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()
      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslNegotiation: sslnDirect,
      )
      try:
        let conn = await connect(config)
        await conn.close()
      except PgConnectionError as e:
        result = e
      await serverFut
      await closeServer(ms)

    let err = waitFor testBody()
    require err != nil
    check not (err.attempts[0] of PgUnavailableError)
    check "PostgreSQL 17" in err.attempts[0].msg
    check not isTransientError(err)

suite "SSL negotiation - pre-TLS byte injection":
  test "residual bytes after 'S' response are rejected (CVE-2021-23214 family)":
    # A MITM appends plaintext to 'S' to smuggle it ahead of the encrypted
    # stream; it must be refused before the TLS handshake.
    var raised = false
    var msgMatches = false
    var securityRefusal = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8) # SSLRequest
          # 'S' plus injected plaintext, sent as a single segment.
          await sendBytes(st, @[byte('S'), byte('X'), byte('Y'), byte('Z')])
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        msgMatches = "unencrypted data" in e.msg
        securityRefusal = e.parent of PgSecurityError

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check raised
    check msgMatches
    check securityRefusal

  test "split-write injection after 'S' response is rejected (CVE-2021-23214 family)":
    # Two segments: caught by `socketHasPendingData` or, if they coalesce into
    # chronos's read, by the `n > 1` path. Both must be sent before the client
    # reads 'S': an injection arriving after the check is left to fail the TLS
    # handshake instead (libpq checks the same way).
    var raised = false
    var msgMatches = false
    var securityRefusal = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8) # SSLRequest
          sendSegmentsNow(st, [@[byte('S')], @[byte('X'), byte('Y'), byte('Z')]])
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        msgMatches = "unencrypted data" in e.msg
        securityRefusal = e.parent of PgSecurityError

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check raised
    # chronos on Windows reads the second segment off the socket before the
    # probe, so unless the segments coalesce they fail the handshake instead.
    when not (hasChronos and defined(windows)):
      check msgMatches
      check securityRefusal

  test "data trailing an 'N' reply is rejected in every sslmode":
    # One segment so chronos's `readOnce` pulls the extra bytes in.
    proc testBody(mode: SslMode, certRequired = false): Future[ref PgError] {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8) # SSLRequest
          await sendBytes(st, @[byte('N'), byte('X'), byte('Y'), byte('Z')])
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: mode,
        sslRootCert:
          if mode in {sslVerifyCa, sslVerifyFull}:
            readCert("ca.crt")
          else:
            "",
        sslCert:
          if certRequired:
            readCert("server.crt")
          else:
            "",
        sslKey:
          if certRequired:
            readCert("server.key")
          else:
            "",
        sslCertRequired: certRequired,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        result = e

      await serverFut
      await closeServer(ms)

    for mode in [sslPrefer, sslRequire, sslVerifyCa, sslVerifyFull]:
      checkpoint $mode
      let err = waitFor testBody(mode)
      require err != nil
      check "after SSL refusal" in err.msg
      if mode == sslPrefer:
        check err.parent of PgProtocolError
        check not (err of PgSecurityError)
      else:
        check err.parent of PgSecurityError
        check err of PgSecurityError

    # sslcertmode=require makes TLS mandatory under prefer too.
    if canSeeCertRequest():
      let err = waitFor testBody(sslPrefer, certRequired = true)
      require err != nil
      check "after SSL refusal" in err.msg
      check err of PgSecurityError

proc connectBeforeSsl(
    config: ConnConfig, direct = false
): tuple[err: ref CatchableError, sslRequestSeen, dialed: bool] =
  ## Connect `config` to a mock server, which replaces its ports, for configs
  ## expected to fail before any TLS I/O. `direct` dials via `connectToHost`
  ## with an entry taken from the scalars as is, bypassing `getHosts`.
  var err: ref CatchableError
  var sslRequestSeen = false
  var dialed = false

  proc testBody() {.async.} =
    let ms = startMockServer()

    proc serverHandler() {.async.} =
      try:
        let st = await ms.accept()
        dialed = true
        try:
          discard await readN(st, 8)
          sslRequestSeen = true
        except CatchableError:
          discard
        await closeClient(st)
      except CatchableError:
        discard

    let serverFut = serverHandler()

    var cfg = config
    cfg.port = ms.port
    for entry in cfg.hosts.mitems:
      entry.port = ms.port
    try:
      let fut =
        if direct:
          connectToHost(
            cfg, HostEntry(host: cfg.host, hostaddr: cfg.hostaddr, port: cfg.port)
          )
        else:
          connect(cfg)
      let conn = await fut
      await conn.close()
    except CatchableError as e:
      err = e

    await closeServer(ms)
    try:
      await serverFut
    except CatchableError:
      discard

  waitFor testBody()
  (err, sslRequestSeen, dialed)

suite "SSL negotiation - verified sslmodes fail before I/O":
  test "a verified sslmode without sslRootCert fails closed":
    # Web PKI fallback would let any publicly-issued cert MITM (no hostname
    # check under verify-ca).
    for mode in [sslVerifyCa, sslVerifyFull]:
      checkpoint $mode
      let (err, sslRequestSeen, _) = connectBeforeSsl(
        ConnConfig(host: "127.0.0.1", user: "test", database: "test", sslMode: mode)
      )
      require err != nil
      check err of PgConfigError
      check "sslrootcert" in err.msg
      check not sslRequestSeen

  test "sslVerifyFull with a hostaddr has no name to verify":
    # The certificate must not be checked against the 127.0.0.1 default while
    # another address is dialed. An explicit 127.0.0.1 looks the same, so it
    # is not verified either (stricter than libpq).
    var assigned = initConnConfig(
      user = "test",
      database = "test",
      sslMode = sslVerifyFull,
      sslRootCert = readCert("ca.crt"),
    )
    assigned.hostaddr = "127.0.0.1"
    var dsnAssigned = parseDsn("user=test dbname=test", environment = false)
    dsnAssigned.sslMode = sslVerifyFull
    dsnAssigned.sslRootCert = readCert("ca.crt")
    dsnAssigned.hosts[0].hostaddr = "127.0.0.1"
    let cases = [
      (
        "only a hostaddr from initConnConfig",
        initConnConfig(
          hostaddr = "127.0.0.1",
          user = "test",
          database = "test",
          sslMode = sslVerifyFull,
          sslRootCert = readCert("ca.crt"),
        ),
        false,
      ),
      ("a hostaddr assigned to a defaulted config", assigned, false),
      ("a hostaddr assigned to a defaulted DSN host", dsnAssigned, false),
      (
        "an explicit 127.0.0.1 with a hostaddr via connectToHost",
        ConnConfig(
          host: "127.0.0.1",
          hostaddr: "127.0.0.1",
          user: "test",
          database: "test",
          sslMode: sslVerifyFull,
          sslRootCert: readCert("ca.crt"),
        ),
        true,
      ),
    ]
    for (label, cfg, direct) in cases:
      checkpoint label
      let (err, _, dialed) = connectBeforeSsl(cfg, direct)
      require err != nil
      check err of PgSecurityError
      check "host name must be specified" in err.msg
      check not dialed

  test "sslVerifyFull refuses a host name starting with '.' before dialing":
    # OpenSSL and BearSSL would both let `*.full.example` match `.full.example`.
    for direct in [false, true]:
      checkpoint "direct: " & $direct
      let (err, _, dialed) = connectBeforeSsl(
        ConnConfig(
          host: ".full.example",
          hostaddr: "127.0.0.1",
          user: "test",
          database: "test",
          sslMode: sslVerifyFull,
          sslRootCert: readCert("ca.crt"),
        ),
        direct,
      )
      require err != nil
      check err of PgSecurityError
      check "must not start with '.'" in err.msg
      check not dialed

  test "negotiateSSL refuses a verify-full host name starting with '.'":
    # Direct callers bypass `connect`'s pre-dial check.
    var refused = false

    proc t() {.async.} =
      var conn = PgConnection()
      conn.state = csReady
      let config = ConnConfig(
        host: "127.0.0.1",
        port: 1,
        user: "test",
        database: "test",
        sslMode: sslVerifyFull,
        sslRootCert: readCert("ca.crt"),
      )
      try:
        await negotiateSSL(conn, config, ".full.example")
      except PgSecurityError as e:
        refused = "must not start with '.'" in e.msg

    waitFor t()
    check refused

suite "initConnConfig client certificate validation":
  test "sslCert without sslKey is rejected":
    expect PgError:
      discard initConnConfig(sslMode = sslRequire, sslCert = "dummy")

  test "sslKey without sslCert is rejected":
    expect PgError:
      discard initConnConfig(sslMode = sslRequire, sslKey = "dummy")

  test "sslCert/sslKey with sslDisable is rejected":
    expect PgError:
      discard initConnConfig(sslMode = sslDisable, sslCert = "cert", sslKey = "key")

  test "sslCert/sslKey with sslAllow is rejected":
    expect PgError:
      discard initConnConfig(sslMode = sslAllow, sslCert = "cert", sslKey = "key")

  test "sslCert/sslKey with sslPrefer is accepted":
    let cfg = initConnConfig(sslMode = sslPrefer, sslCert = "cert", sslKey = "key")
    check cfg.sslCert == "cert"
    check cfg.sslKey == "key"

  test "sslCert/sslKey with sslRequire is accepted":
    let cfg = initConnConfig(sslMode = sslRequire, sslCert = "cert", sslKey = "key")
    check cfg.sslCert == "cert"
    check cfg.sslKey == "key"

suite "Client certificate config validation":
  # `connect()` now validates cert/key pairing before dialing, so these tests
  # no longer need a mock server — the failure fires client-side.
  test "providing only sslCert is a config fault, not a connection failure":
    var raised = false
    var msgMatches = false
    var configFault = false

    proc testBody() {.async.} =
      let config = ConnConfig(
        host: "127.0.0.1",
        port: 1,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslCert: "dummy",
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        msgMatches = "sslcert and sslkey must be provided together" in e.msg
        # A pairing mistake no reconnect can fix must stay out of the
        # `PgConnectionError` family a retry loop watches.
        configFault = e of PgConfigError

    waitFor testBody()
    check raised
    check msgMatches
    check configFault

  test "providing only sslKey is a config fault, not a connection failure":
    var raised = false
    var configFault = false

    proc testBody() {.async.} =
      let config = ConnConfig(
        host: "127.0.0.1",
        port: 1,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslKey: "dummy",
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        configFault = e of PgConfigError

    waitFor testBody()
    check raised
    check configFault

suite "connect hand-built ConnConfig numeric validation":
  # #631 gap: `validateConnConfig` used to run only in `initConnConfig`.
  # Hand-built `ConnConfig` must hit the same guards at the `connect` chokepoint
  # (no mock server — failure is client-side before dial). Each guard is
  # covered through `initConnConfig` above; the refused port makes a missed
  # check surface as a connect error.
  test "a rejected value is a config fault, not a connection failure":
    proc connectFailure(config: ConnConfig): Future[ref PgError] {.async.} =
      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        result = e

    let base = ConnConfig(
      host: "127.0.0.1", port: 1, user: "test", database: "test", sslMode: sslDisable
    )
    var zeroPort = base
    zeroPort.port = 0
    var outOfRangePort = base
    outOfRangePort.port = 99999
    var slashHostaddr = base
    slashHostaddr.hostaddr = "/tmp"
    var negativeIdle = base
    negativeIdle.keepAliveIdle = -1
    for (label, config) in [
      ("port 0", zeroPort),
      ("out-of-range port", outOfRangePort),
      ("slash hostaddr", slashHostaddr),
      ("negative keepAliveIdle", negativeIdle),
    ]:
      checkpoint label
      let err = waitFor connectFailure(config)
      require err != nil
      check err of PgConfigError

  test "negative connectTimeout normalizes and does not raise PgConfigError":
    # Normalization must happen before dial; use an immediately-refused port so
    # the attempt finishes without hanging (ZeroDuration = no timeout).
    var configFault = false
    var connected = false

    proc testBody() {.async.} =
      let config = ConnConfig(
        host: "127.0.0.1",
        port: 1,
        user: "test",
        database: "test",
        sslMode: sslDisable,
        connectTimeout: seconds(-5),
      )
      try:
        let conn = await connect(config)
        connected = true
        await conn.close()
      except PgConfigError:
        configFault = true
      except PgError:
        discard

    waitFor testBody()
    check not configFault
    check not connected

suite "connect error aggregation":
  # `oneLine` decides what survives into the combined sslAllow error. It has to
  # flatten each failure onto one line — the next async traceback injection
  # truncates the combined message at the first embedded one — but without
  # throwing away the DETAIL/HINT lines `formatError` appends to every
  # server-sourced error.

  test "oneLine keeps DETAIL and HINT":
    let msg =
      "FATAL: password authentication failed for user \"x\" (SQLSTATE 28P01)\n" &
      "DETAIL: Connection matched pg_hba.conf line 100\nHINT: check sslcert"
    check oneLine(msg) ==
      "FATAL: password authentication failed for user \"x\" (SQLSTATE 28P01) | " &
      "DETAIL: Connection matched pg_hba.conf line 100 | HINT: check sslcert"

  test "oneLine drops the async traceback asyncdispatch injects":
    # Shape of `asyncfutures.injectStacktrace`: the original message, the
    # header, the frame list, then an "Exception message:" echo of the same
    # text. Everything from the header on has to go — including that echo,
    # which would otherwise duplicate the message into the summary.
    let original = "boom\nDETAIL: why"
    let injected =
      original & "\nAsync traceback:\n  lifecycle.nim(1) connect\n" &
      "Exception message: " & original & "\nException type:"
    check oneLine(injected) == "boom | DETAIL: why"

  test "oneLine collapses blank lines and trailing whitespace":
    check oneLine("a\n\n  b  \n") == "a | b"

  test "oneLine leaves a single-line message alone":
    check oneLine("connection refused") == "connection refused"

suite "SSL negotiation - sslAllow":
  test "sslAllow connects without SSL when server accepts plaintext":
    var connState: PgConnState
    var connSslEnabled: bool
    var connConfiguredSslMode: SslMode

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          await drainStartupMessage(st)
          await sendAuthOkAndReady(st)
          await drainUntilClose(st)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslAllow,
      )

      let conn = await connect(config)
      connState = conn.state
      connSslEnabled = conn.sslEnabled
      connConfiguredSslMode = conn.config.sslMode
      await conn.close()

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check connState == csReady
    check connSslEnabled == false
    # A LISTEN reconnect dials `conn.config`: keep sslmode=allow so it still
    # tries TLS (libpq `PQreset` parity).
    check connConfiguredSslMode == sslAllow

  test "sslAllow attempts SSL after plaintext failure and reports both errors":
    var attemptCount: int = 0
    var raised = false
    var msgHasSslMode = false
    var msgHasPlaintext = false
    var msgHasPgHba = false
    var msgHasDetail = false
    var msgHasSslFallback = false
    var msgHasNoSslSupport = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        # First connection: reject plaintext with a FATAL error
        block:
          let st = await ms.accept()
          attemptCount.inc
          try:
            discard await readN(st, 8) # read StartupMessage header
            var body: seq[byte] = @[]
            body.add(byte('S'))
            for c in "FATAL":
              body.add(byte(c))
            body.add(0)
            body.add(byte('M'))
            for c in "no pg_hba.conf entry":
              body.add(byte(c))
            body.add(0)
            # DETAIL lands on its own line in `formatError`; the summary below
            # must not truncate the failure at the first newline.
            body.add(byte('D'))
            for c in "Connection matched pg_hba.conf line 100":
              body.add(byte(c))
            body.add(0)
            body.add(0) # terminator
            var msg: seq[byte] = @[byte('E')]
            msg.addInt32(int32(4 + body.len))
            msg.add(body)
            await sendBytes(st, msg)
          except CatchableError:
            discard
          await closeClient(st)

        # Second connection: SSL fallback. Refuse SSL so sslRequire fails —
        # this verifies libpq-compatible semantics (no further plaintext retry).
        block:
          let st = await ms.accept()
          attemptCount.inc
          try:
            discard await readN(st, 8) # read SSLRequest
            await sendBytes(st, @[byte('N')]) # refuse SSL
          except CatchableError:
            discard
          await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslAllow,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgConnectionError as e:
        raised = true
        msgHasSslMode = "sslmode=allow" in e.msg
        msgHasPlaintext = "plaintext attempt failed" in e.msg
        msgHasPgHba = "no pg_hba.conf entry" in e.msg
        msgHasDetail = "Connection matched pg_hba.conf line 100" in e.msg
        msgHasSslFallback = "SSL fallback failed" in e.msg
        msgHasNoSslSupport = "Server does not support SSL" in e.msg

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check attemptCount == 2
    check raised
    # Both failure reasons must be preserved in the final error message.
    check msgHasSslMode
    check msgHasPlaintext
    check msgHasPgHba
    check msgHasDetail
    check msgHasSslFallback
    check msgHasNoSslSupport

  test "sslAllow connects via SSL fallback when SSL handshake refused fails cleanly":
    # Verifies that sslAllow does NOT fall back to plaintext a second time
    # if the server refuses SSL — i.e. its TLS attempt fails on 'N' instead of
    # falling back like sslPrefer.
    var attemptCount: int = 0
    var raised = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        # First connection: close immediately to fail plaintext startup.
        block:
          let st = await ms.accept()
          attemptCount.inc
          await closeClient(st)

        # Second connection: refuse SSL. Must NOT result in plaintext retry.
        block:
          let st = await ms.accept()
          attemptCount.inc
          try:
            discard await readN(st, 8)
            await sendBytes(st, @[byte('N')])
          except CatchableError:
            discard
          await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslAllow,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgConnectionError:
        raised = true

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    # Exactly two attempts: one plaintext, one SSL — no third plaintext retry.
    check attemptCount == 2
    check raised

  test "sslAllow's plaintext attempt ignores the TLS version bounds":
    # chronos cannot reach TLS 1.3, but the plaintext attempt never needs it.
    var sslEnabled = true

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          await drainStartupMessage(st)
          await sendAuthOkAndReady(st)
          await drainUntilClose(st)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()
      let conn = await connect(
        ConnConfig(
          host: "127.0.0.1",
          port: ms.port,
          user: "test",
          database: "test",
          sslMode: sslAllow,
          sslMinProtocolVersion: some(sslTls13),
          # A fallback dial would find nobody accepting.
          connectTimeout: seconds(5),
        )
      )
      sslEnabled = conn.sslEnabled
      await conn.close()
      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check not sslEnabled

  when hasChronos:
    test "sslAllow reports the plaintext failure when TLS cannot be tried":
      proc attempt(sqlState: string): ref CatchableError =
        proc testBody(): Future[ref CatchableError] {.async.} =
          let ms = startMockServer()

          proc serverHandler() {.async.} =
            let st = await ms.accept()
            try:
              await drainStartupMessage(st)
              await sendBytes(
                st,
                buildErrorResponse(
                  sqlState = sqlState, message = "refused", severity = "FATAL"
                ),
              )
            except CatchableError:
              discard
            await closeClient(st)

          let serverFut = serverHandler()
          var err: ref CatchableError
          try:
            let conn = await connect(
              ConnConfig(
                host: "127.0.0.1",
                port: ms.port,
                user: "test",
                database: "test",
                sslMode: sslAllow,
                sslMinProtocolVersion: some(sslTls13),
                # A TLS dial would have no one to answer it.
                connectTimeout: seconds(5),
              )
            )
            await conn.close()
          except CatchableError as e:
            err = e
          await serverFut
          await closeServer(ms)
          err

        waitFor testBody()

      # The server's answer decides, not the TLS range.
      for (sqlState, advice) in [("57P03", raRetry), ("28P01", raStop)]:
        checkpoint sqlState
        let err = attempt(sqlState)
        require err != nil
        check err of PgConnectionError
        check not (err of PgConfigError)
        check "refused" in err.msg
        check "SSL was not tried" in err.msg
        check "not supported by the chronos backend" in err.msg
        check retryAdvice(err) == advice

    test "sslAllow rejects a TLS 1.3 minimum before the dial when auth needs TLS":
      for (channelBinding, requireAuth) in [
        (cbRequire, set[AuthMethod]({})), (cbPrefer, {amScramSha256Plus})
      ]:
        checkpoint $channelBinding & " " & $requireAuth
        var cfg = ConnConfig(
          host: "127.0.0.1",
          port: 1,
          sslMode: sslAllow,
          sslMinProtocolVersion: some(sslTls13),
          channelBinding: channelBinding,
          requireAuth: requireAuth,
        )
        expect PgConfigError:
          validateConnConfig(cfg)

    test "connectToHost exempts a Unix socket from the TLS 1.3 minimum check":
      # `hosts` lists a TCP host, but the socket dialed never negotiates TLS.
      let config = ConnConfig(
        hosts: @[HostEntry(host: "127.0.0.1", port: 1)],
        user: "test",
        database: "test",
        sslMode: sslPrefer,
        sslMinProtocolVersion: some(sslTls13),
      )

      proc t(config: ConnConfig): Future[ref CatchableError] {.async.} =
        try:
          let conn =
            await connectToHost(config, HostEntry(host: "/nonexistent", port: 5432))
          await conn.close()
        except CatchableError as e:
          return e

      let err = waitFor t(config)
      require err != nil
      check not (err of PgConfigError)

  proc allowNeedingTls(
      channelBinding: ChannelBindingMode, requireAuth: set[AuthMethod]
  ): tuple[firstIsSslRequest: bool, err: ref PgConnectionError] =
    ## `connect` under sslmode=allow against a server that answers 'N'.
    var firstIsSslRequest = false

    proc testBody(): Future[ref PgConnectionError] {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          let req = await readN(st, 8)
          firstIsSslRequest = decodeInt32(req, 4) == 80877103'i32
          await sendBytes(st, @[byte('N')])
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        password: "test",
        database: "test",
        sslMode: sslAllow,
        channelBinding: channelBinding,
        requireAuth: requireAuth,
        # A plaintext leg would leave a second dial with no one to answer it.
        connectTimeout: milliseconds(5000),
      )

      var err: ref PgConnectionError
      try:
        let conn = await connect(config)
        await conn.close()
      except PgConnectionError as e:
        err = e

      await serverFut
      await closeServer(ms)
      err

    let err = waitFor testBody()
    (firstIsSslRequest, err)

  test "sslAllow skips the plaintext leg when authentication needs TLS":
    # The one attempt opens with SSLRequest; its 'N' is a security refusal.
    let cases = [
      (cbRequire, set[AuthMethod]({}), "channel binding is required"),
      (cbPrefer, {amScramSha256Plus}, "require_auth allows only SCRAM-SHA-256-PLUS"),
    ]
    for (channelBinding, requireAuth, needle) in cases:
      checkpoint $channelBinding & " " & $requireAuth
      let r = allowNeedingTls(channelBinding, requireAuth)
      check r.firstIsSslRequest
      require r.err != nil
      check r.err of PgSecurityError
      check needle in r.err.msg
      check "plaintext attempt" notin r.err.msg

suite "SSL negotiation - sslDisable":
  test "negotiateSSL with sslDisable raises PgConfigError":
    var raised = false

    proc t() {.async.} =
      var conn = PgConnection()
      conn.state = csReady
      let config = ConnConfig(
        host: "127.0.0.1", port: 1, user: "test", database: "test", sslMode: sslDisable
      )
      try:
        await negotiateSSL(conn, config, "localhost")
      except PgConfigError:
        raised = true

    waitFor t()
    check raised

  test "negotiateSSL rejects an inverted TLS version range":
    proc t(): Future[string] {.async.} =
      var conn = PgConnection()
      conn.state = csReady
      let config = ConnConfig(
        host: "127.0.0.1",
        port: 1,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslMinProtocolVersion: some(sslTls13),
        sslMaxProtocolVersion: some(sslTls12),
      )
      try:
        await negotiateSSL(conn, config, "localhost")
      except PgConfigError as e:
        return e.msg

    # Before the chronos TLS 1.3 check, as `parseDsn` orders them.
    check "is greater than ssl_max_protocol_version" in waitFor t()

  when hasChronos:
    test "a TLS 1.3 minimum is checked against the TCP host dialed":
      # A Unix-socket `hosts` list exempts nothing once TLS is negotiated.
      let config = ConnConfig(
        hosts: @[HostEntry(host: "/run/postgresql", port: 5432)],
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslMinProtocolVersion: some(sslTls13),
      )

      proc viaConnectToHost(config: ConnConfig): Future[ref PgError] {.async.} =
        try:
          let conn = await connectToHost(config, HostEntry(host: "127.0.0.1", port: 1))
          await conn.close()
        except PgError as e:
          return e

      proc viaNegotiateSsl(config: ConnConfig): Future[ref PgError] {.async.} =
        var conn = PgConnection()
        conn.state = csReady
        try:
          await negotiateSSL(conn, config, "localhost")
        except PgError as e:
          return e

      for (label, err) in [
        ("connectToHost", waitFor viaConnectToHost(config)),
        ("negotiateSSL", waitFor viaNegotiateSsl(config)),
      ]:
        checkpoint label
        require err != nil
        check err of PgConfigError
        check "not supported by the chronos backend" in err.msg

  test "sslDisable sends StartupMessage directly without SSLRequest":
    var firstMsgVersion: int32 = 0
    var connState: PgConnState
    var connSslEnabled: bool

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          let header = await readN(st, 8)
          firstMsgVersion = decodeInt32(header, 4)

          let msgLen = decodeInt32(header, 0)
          if msgLen > 8:
            discard await readN(st, msgLen - 8)

          await sendAuthOkAndReady(st)
          await drainUntilClose(st)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslDisable,
      )

      let conn = await connect(config)
      connState = conn.state
      connSslEnabled = conn.sslEnabled
      await conn.close()

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check firstMsgVersion == 196608'i32
    check connState == csReady
    check connSslEnabled == false

proc bytesUntilClose(client: MockClient): Future[int] {.async.} =
  ## How many bytes the client sends before hanging up.
  try:
    while true:
      discard await readN(client, 1)
      inc result
  except CatchableError:
    discard

proc sessionAt(port: int, mode: SslMode, overTls: bool): PgConnection =
  ## A session under ``mode``, on TLS if ``overTls``, for ``cancel`` to act on.
  PgConnection(
    host: "127.0.0.1",
    port: port,
    config: ConnConfig(host: "127.0.0.1", port: port, sslMode: mode),
    sslEnabled: overTls,
    sslHost: "127.0.0.1",
    pid: 1234,
    cancelKey: @(encodeInt32(5678)),
  )

suite "Cancel over TLS":
  test "a TLS session's cancel does not fall back to plaintext":
    # prefer and allow fall back for a session, but this one got TLS from the
    # server, so an 'N' is no reason to send the key in the clear.
    proc attempt(mode: SslMode): Future[(int32, int, ref CatchableError)] {.async.} =
      let ms = startMockServer()

      proc serverSide(): Future[(int32, int)] {.async.} =
        let st = await ms.accept()
        try:
          let code = decodeInt32(await readN(st, 8), 4)
          await sendBytes(st, @[byte('N')])
          return (code, await bytesUntilClose(st))
        finally:
          await closeClient(st)

      let server = serverSide()
      var err: ref CatchableError
      try:
        await sessionAt(ms.port, mode, overTls = true).cancel()
      except CatchableError as e:
        err = e
      let (code, after) = await server
      await closeServer(ms)
      return (code, after, err)

    for mode in [sslPrefer, sslAllow]:
      checkpoint "sslmode=" & $mode
      let (code, after, err) = waitFor attempt(mode)
      check code == 80877103'i32 # SSLRequest
      check after == 0 # no CancelRequest followed the refusal
      check err of PgSecurityError

  when defined(posix):
    test "a TLS session's cancel does not repeat the unused CRL notice":
      proc attempt(mode: SslMode) {.async.} =
        let ms = startMockServer()

        proc serverSide() {.async.} =
          let st = await ms.accept()
          discard await readN(st, 8)
          # The notice is due once TLS is accepted; the handshake then fails.
          await sendBytes(st, @[byte('S')])
          await closeClient(st)

        let server = serverSide()
        let session = sessionAt(ms.port, mode, overTls = true)
        session.config.sslCrlFile = "/nonexistent.crl"
        session.config.sslCrlDir = "/nonexistent"
        try:
          await session.cancel()
        except PgConnectionError:
          discard
        await server
        await closeServer(ms)

      for mode in [sslPrefer, sslAllow, sslRequire]:
        checkpoint "sslmode=" & $mode
        let written = capturedStderr:
          waitFor attempt(mode)
        check "sslcrl" notin written

  test "a plaintext session's cancel sends no SSLRequest":
    # Its key already crossed the wire in the clear, as did the session.
    proc attempt(): Future[seq[byte]] {.async.} =
      let ms = startMockServer()
      let accepted = ms.accept()
      let cancelling = sessionAt(ms.port, sslPrefer, overTls = false).cancel()
      let st = await accepted
      result = await readN(st, 16)
      await closeClient(st)
      await cancelling
      await closeServer(ms)

    let request = waitFor attempt()
    check decodeInt32(request, 4) == 80877102'i32 # CancelRequest
    check decodeInt32(request, 8) == 1234'i32
    check decodeInt32(request, 12) == 5678'i32

suite "Direct SSL negotiation":
  test "sslnegotiation=direct rejects weak sslmode before any bytes are sent":
    var raised = false
    var errMentionsDirect = false
    var bytesFromClient = 0

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        var st: MockClient
        try:
          st = await ms.accept()
        except CatchableError:
          return
        try:
          let data = await readN(st, 1)
          bytesFromClient = data.len
        except CatchableError:
          discard
        try:
          await closeClient(st)
        except CatchableError:
          discard

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslPrefer,
        sslNegotiation: sslnDirect,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        errMentionsDirect = "sslnegotiation=direct" in e.msg

      await closeServer(ms)
      await serverFut

    waitFor testBody()
    check raised
    check errMentionsDirect
    check bytesFromClient == 0

  test "sslnegotiation=direct starts TLS immediately without an SSLRequest":
    var raised = false
    var firstByte: int = -1
    var alpnAdvertised = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        # 5-byte TLS record header: type(1) + version(2) + length(2). Reading
        # the full record avoids racing packet boundaries under load/MTU splits.
        try:
          let header = await readN(st, 5)
          firstByte = int(header[0])
          let recordLen = int(fromBE16(header, 3))
          if recordLen > 0:
            let body = await readN(st, recordLen)
            # "postgresql" cannot straddle into the fixed 5-byte record header,
            # so searching the body alone is equivalent to searching the whole
            # record (the ALPN extension always lives inside the ClientHello).
            alpnAdvertised = "postgresql" in readString(body, 0, body.len)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslNegotiation: sslnDirect,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError:
        # The dumb mock cannot complete the TLS handshake, so connect fails after
        # the ClientHello is observed — exactly what this test inspects.
        raised = true

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check firstByte == 0x16
    check alpnAdvertised
    check raised

  test "sslnegotiation=postgres advertises 'postgresql' ALPN in ClientHello (libpq 17 parity)":
    var raised = false
    var alpnAdvertised = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8) # SSLRequest
          await sendBytes(st, @[byte('S')])
          # TLS record: type(1) + version(2) + length(2)
          let header = await readN(st, 5)
          let recordLen = int(fromBE16(header, 3))
          if recordLen > 0:
            let body = await readN(st, recordLen)
            alpnAdvertised = "postgresql" in readString(body, 0, body.len)
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslNegotiation: sslnPostgres,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError:
        # Mock cannot complete TLS handshake; connect fails after ClientHello.
        raised = true

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check alpnAdvertised
    check raised

  test "sslnegotiation=direct with weak sslmode fails once across a multi-host list":
    var raised = false
    var errMentionsDirect = false
    var noAggregateMsg = false

    proc testBody() {.async.} =
      # Port 1: every dial is refused, so only the pre-loop validate can
      # produce the error.
      let config = ConnConfig(
        host: "127.0.0.1,127.0.0.1,127.0.0.1",
        port: 1,
        user: "test",
        database: "test",
        sslMode: sslPrefer,
        sslNegotiation: sslnDirect,
      )
      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        raised = true
        errMentionsDirect = "sslnegotiation=direct requires" in e.msg
        noAggregateMsg = "Could not connect to any host" notin e.msg

    waitFor testBody()
    check raised
    check errMentionsDirect
    check noAggregateMsg

proc sendAuthSasl(client: MockClient, mechanisms: seq[string]): Future[void] {.async.} =
  var body: seq[byte] = @[]
  body.addInt32(10) # AuthenticationSASL
  for m in mechanisms:
    body.addCString(m)
  body.add(0'u8) # terminator
  await sendBytes(client, buildBackendMsg('R', body))

proc readSaslInitialResponseMechanism(client: MockClient): Future[string] {.async.} =
  ## Read a frontend 'p' message (SASLInitialResponse) and return the mechanism name.
  discard await readN(client, 1) # 'p' message type
  let lenBuf = await readN(client, 4)
  let msgLen = decodeInt32(lenBuf, 0)
  let body = await readN(client, msgLen - 4)
  result = ""
  var i = 0
  while i < body.len and body[i] != 0:
    result.add(char(body[i]))
    inc i

suite "SCRAM channel binding enforcement":
  proc connectPort1(
      sslMode: SslMode,
      channelBinding: ChannelBindingMode,
      requireAuth: set[AuthMethod],
      direct: bool,
  ): ref PgError =
    ## The error `connect` (or `connectToHost` when `direct`) raises for a host
    ## that refuses every connection: only a pre-dial check yields a
    ## `PgConfigError`.
    var err: ref PgError
    proc testBody() {.async.} =
      let config = ConnConfig(
        host: "127.0.0.1",
        port: 1,
        user: "test",
        password: "test",
        database: "test",
        sslMode: sslMode,
        channelBinding: channelBinding,
        requireAuth: requireAuth,
      )
      try:
        let conn =
          if direct:
            await connectToHost(config, HostEntry(host: "127.0.0.1", port: 1))
          else:
            await connect(config)
        await conn.close()
      except PgError as e:
        err = e

    waitFor testBody()
    err

  test "security settings contradicting each other are rejected before any dial":
    let cases = [
      (sslDisable, cbRequire, set[AuthMethod]({}), "sslmode=disable"),
      (sslPrefer, cbRequire, {amMd5}, "require_auth"),
      (sslPrefer, cbDisable, {amScramSha256Plus}, "channel_binding=disable"),
      (sslDisable, cbPrefer, {amScramSha256Plus}, "sslmode=disable"),
    ]
    for (sslMode, channelBinding, requireAuth, needle) in cases:
      for direct in [false, true]:
        checkpoint $sslMode & " " & $channelBinding & " " & $requireAuth & " direct=" &
          $direct
        let err = connectPort1(sslMode, channelBinding, requireAuth, direct)
        require err != nil
        check err of PgConfigError
        check needle in err.msg

  test "channel_binding=require with SCRAM-SHA-256-PLUS allowed reaches the dial":
    # scram-sha-256 covers -PLUS, as in libpq.
    for requireAuth in [{amScramSha256Plus}, {amScramSha256}]:
      checkpoint $requireAuth
      let err = connectPort1(sslPrefer, cbRequire, requireAuth, false)
      require err != nil
      check err of PgConnectionError

  proc saslRefusal(
      mode: ChannelBindingMode, offer: seq[string]
  ): tuple[err: ref PgError, clientReplied: bool] =
    ## `connect` without TLS against a server offering `offer`.
    var r: tuple[err: ref PgError, clientReplied: bool]

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          await drainStartupMessage(st)
          await sendAuthSasl(st, offer)
          discard await readN(st, 1)
          r.clientReplied = true
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()
      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        password: "test",
        database: "test",
        sslMode: sslDisable,
        channelBinding: mode,
      )
      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        r.err = e
      await serverFut
      await closeServer(ms)

    waitFor testBody()
    r

  test "SCRAM-SHA-256-PLUS offered without TLS is refused before answering":
    # A server offers -PLUS only over TLS, so TLS was stripped on the way.
    for mode in [cbPrefer, cbDisable]:
      for offer in [@["SCRAM-SHA-256", "SCRAM-SHA-256-PLUS"], @["SCRAM-SHA-256-PLUS"]]:
        checkpoint $mode & " " & $offer
        let r = saslRefusal(mode, offer)
        require r.err != nil
        check r.err of PgSecurityError
        check "over a non-SSL connection" in r.err.msg
        check not r.clientReplied

  proc cbRequireRefusal(
      authReq: seq[byte]
  ): tuple[err: ref PgError, clientReplied: bool] =
    ## `connect` under channel_binding=require against a server that declines
    ## TLS, then answers the startup with `authReq`.
    var r: tuple[err: ref PgError, clientReplied: bool]

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          await drainStartupMessage(st) # SSLRequest
          await sendBytes(st, @[byte('N')])
          await drainStartupMessage(st)
          await sendBytes(st, authReq)
          discard await readN(st, 1)
          r.clientReplied = true
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()
      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        password: "test",
        database: "test",
        sslMode: sslPrefer,
        channelBinding: cbRequire,
      )
      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        r.err = e
      await serverFut
      await closeServer(ms)

    waitFor testBody()
    r

  test "cbRequire refuses a password request before sending the password":
    let requests =
      [("cleartext", buildAuthCleartextPassword()), ("md5", buildAuthMD5Password())]
    for (name, req) in requests:
      checkpoint name
      let r = cbRequireRefusal(req)
      require r.err != nil
      check r.err of PgSecurityError
      check "channel binding is required, but server requested" in r.err.msg
      check not r.clientReplied

  test "cbRequire refuses AuthenticationOk without channel binding":
    # ReadyForQuery follows so a missing check connects instead of hanging.
    let r = cbRequireRefusal(
      buildBackendMsg('R', @[byte 0, 0, 0, 0]) & buildBackendMsg('Z', @[byte('I')])
    )
    require r.err != nil
    check r.err of PgSecurityError
    check "without channel binding" in r.err.msg

  test "cbPrefer without SSL accepts SCRAM-SHA-256":
    var pickedScram = false

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          await drainStartupMessage(st)
          await sendAuthSasl(st, @["SCRAM-SHA-256"])
          let mech = await readSaslInitialResponseMechanism(st)
          pickedScram = mech == "SCRAM-SHA-256"
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()

      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        password: "test",
        database: "test",
        sslMode: sslDisable,
        channelBinding: cbPrefer,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError:
        discard

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    check pickedScram

suite "selectScramMechanism":
  const fakeCert = @[byte 0x30, 0x82, 0x01, 0x22] # dummy DER prefix
  const bothMechs = @["SCRAM-SHA-256", "SCRAM-SHA-256-PLUS"]

  test "cbDisable rejects PLUS when SSL is available":
    let choice = selectScramMechanism(
      sslEnabled = true,
      serverCertDer = fakeCert,
      saslMechanisms = bothMechs,
      mode = cbDisable,
    )
    check choice.mechanism == "SCRAM-SHA-256"
    check choice.cbType == ""
    check choice.cbData.len == 0
    # cbDisable always sends "n,,", never the downgrade-detection "y,,".
    check choice.cbSupportedButUnused == false
    # Declined by config, not lost.
    check choice.cbLost == false

  test "cbPrefer signals y,, over SSL when server omits PLUS (downgrade detect)":
    let choice = selectScramMechanism(
      sslEnabled = true,
      serverCertDer = fakeCert,
      saslMechanisms = @["SCRAM-SHA-256"],
      mode = cbPrefer,
    )
    check choice.mechanism == "SCRAM-SHA-256"
    check choice.cbType == ""
    check choice.cbSupportedButUnused == true
    # No -PLUS offered, so nothing was given up.
    check choice.cbLost == false

  test "cbPrefer sends n,, without SSL even when CB unavailable":
    let choice = selectScramMechanism(
      sslEnabled = false,
      serverCertDer = @[],
      saslMechanisms = @["SCRAM-SHA-256"],
      mode = cbPrefer,
    )
    check choice.mechanism == "SCRAM-SHA-256"
    check choice.cbSupportedButUnused == false

  test "cbPrefer picks PLUS when SSL + cert + server support all present":
    let choice = selectScramMechanism(
      sslEnabled = true,
      serverCertDer = fakeCert,
      saslMechanisms = bothMechs,
      mode = cbPrefer,
    )
    check choice.mechanism == "SCRAM-SHA-256-PLUS"
    check choice.cbType == "tls-server-end-point"
    check choice.cbData.len > 0
    # Channel binding is in use ("p=,,"), so no downgrade signal needed.
    check choice.cbSupportedButUnused == false
    check choice.cbLost == false

  test "cbPrefer falls back to SCRAM-SHA-256 when cert is missing":
    let choice = selectScramMechanism(
      sslEnabled = true,
      serverCertDer = @[],
      saslMechanisms = bothMechs,
      mode = cbPrefer,
    )
    check choice.mechanism == "SCRAM-SHA-256"
    # The server *did* offer SCRAM-SHA-256-PLUS, so this is not a downgrade — the
    # cert is simply unavailable. Sending "y,," here would make the server abort
    # with a channel binding negotiation error, so send "n,," instead.
    check choice.cbSupportedButUnused == false
    check choice.cbLost == true

  test "cbRequire succeeds when SSL + cert + PLUS all available":
    let choice = selectScramMechanism(
      sslEnabled = true,
      serverCertDer = fakeCert,
      saslMechanisms = bothMechs,
      mode = cbRequire,
    )
    check choice.mechanism == "SCRAM-SHA-256-PLUS"
    check choice.cbType == "tls-server-end-point"
    check choice.cbData.len > 0

  test "cbRequire raises when cert is missing even with SSL":
    var msg = ""
    try:
      discard selectScramMechanism(
        sslEnabled = true,
        serverCertDer = @[],
        saslMechanisms = bothMechs,
        mode = cbRequire,
        certMissing = "libcrypto does not export X509_free",
      )
    except PgSecurityError as e:
      msg = e.msg
    check msg == "channel binding is required, but libcrypto does not export X509_free"

  test "cbRequire raises when the server offers only SCRAM-SHA-256":
    # The mock server cannot speak TLS, so the offered-mechanism check is only
    # reachable here as a unit test.
    var msg = ""
    try:
      discard selectScramMechanism(
        sslEnabled = true,
        serverCertDer = fakeCert,
        saslMechanisms = @["SCRAM-SHA-256"],
        mode = cbRequire,
      )
    except PgConnectionError as e:
      msg = e.msg
    check "did not offer SCRAM-SHA-256-PLUS" in msg

  test "cbRequire raises when the server declined TLS":
    # Reached under sslmode=prefer once the server answers 'N': a per-host
    # outcome, so it stays a `PgConnectionError` the failover loop folds.
    var msg = ""
    try:
      discard selectScramMechanism(
        sslEnabled = false,
        serverCertDer = @[],
        saslMechanisms = bothMechs,
        mode = cbRequire,
      )
    except PgConnectionError as e:
      msg = e.msg
    check "SSL is not in use" in msg

  test "no SCRAM mechanism offered is no PgSecurityError":
    # An unsupported mechanism, not a refusal of anything the config requires.
    for mode in [cbPrefer, cbDisable]:
      checkpoint $mode
      var err: ref PgConnectionError
      try:
        discard selectScramMechanism(
          sslEnabled = false,
          serverCertDer = @[],
          saslMechanisms = @["OAUTHBEARER"],
          mode = mode,
        )
      except PgConnectionError as e:
        err = e
      require err != nil
      check not (err of PgSecurityError)
      check "(offered: @[\"OAUTHBEARER\"])" in err.msg

  test "require_auth refuses an unsupported mechanism only when it rules out SCRAM":
    const anyAuth = {low(AuthMethod) .. high(AuthMethod)}
    for (allowed, offered, refused) in [
      (anyAuth - {amPassword}, "OAUTHBEARER", false),
      ({amScramSha256}, "OAUTHBEARER", false),
      ({amScramSha256Plus}, "OAUTHBEARER", false),
      ({amMd5}, "OAUTHBEARER", true),
      ({amMd5}, "SCRAM-SHA-256", true),
      ({amScramSha256Plus}, "SCRAM-SHA-256", true),
    ]:
      checkpoint $allowed & " " & offered
      var err: ref PgConnectionError
      try:
        discard selectScramMechanism(
          sslEnabled = false,
          serverCertDer = @[],
          saslMechanisms = @[offered],
          mode = cbPrefer,
          allowed = allowed,
        )
      except PgConnectionError as e:
        err = e
      require err != nil
      check (err of PgSecurityError) == refused
      check ("refused by require_auth (allowed: " in err.msg) == refused
      check offered in err.msg

  test "a lone SCRAM-SHA-256-PLUS the server offered is no PgSecurityError":
    # Unusable (binding off, or no certificate), but nothing refused.
    for (mode, cert) in [(cbDisable, fakeCert), (cbPrefer, newSeq[byte]())]:
      checkpoint $mode
      var err: ref PgConnectionError
      try:
        discard selectScramMechanism(
          sslEnabled = true,
          serverCertDer = cert,
          saslMechanisms = @["SCRAM-SHA-256-PLUS"],
          mode = mode,
          certMissing = "OpenSSL returned no server certificate",
        )
      except PgConnectionError as e:
        err = e
      require err != nil
      check not (err of PgSecurityError)
      check err.msg ==
        "server only offered SCRAM-SHA-256-PLUS, but " & (
          if mode == cbPrefer: "OpenSSL returned no server certificate"
          else: "channel binding is disabled"
        )

  test "require_auth leaving only SCRAM-SHA-256-PLUS it cannot bind is refused":
    for (mode, cert) in [(cbDisable, fakeCert), (cbPrefer, newSeq[byte]())]:
      checkpoint $mode
      var err: ref PgConnectionError
      try:
        discard selectScramMechanism(
          sslEnabled = true,
          serverCertDer = cert,
          saslMechanisms = bothMechs,
          mode = mode,
          allowed = {amScramSha256Plus},
        )
      except PgConnectionError as e:
        err = e
      require err != nil
      check err of PgSecurityError
      check err.msg ==
        "require_auth allows only SCRAM-SHA-256-PLUS, but " &
        (if mode == cbPrefer: ServerCertUnavailable else: "channel binding is disabled")

  test "require_auth=scram-sha-256 admits SCRAM-SHA-256-PLUS":
    for mode in [cbPrefer, cbRequire]:
      checkpoint $mode
      let choice = selectScramMechanism(
        sslEnabled = true,
        serverCertDer = fakeCert,
        saslMechanisms = bothMechs,
        mode = mode,
        allowed = {amScramSha256},
      )
      check choice.mechanism == "SCRAM-SHA-256-PLUS"
      check choice.cbType == "tls-server-end-point"
      check choice.cbData == computeTlsServerEndpoint(fakeCert)
      check choice.cbSupportedButUnused == false

  test "require_auth=scram-sha-256 still takes SCRAM-SHA-256 with n,,":
    # Binding disabled, or no certificate to bind to: the server offered -PLUS,
    # so "y,," would make it abort.
    for (mode, cert) in [(cbDisable, fakeCert), (cbPrefer, newSeq[byte]())]:
      checkpoint $mode
      let choice = selectScramMechanism(
        sslEnabled = true,
        serverCertDer = cert,
        saslMechanisms = bothMechs,
        mode = mode,
        allowed = {amScramSha256},
      )
      check choice.mechanism == "SCRAM-SHA-256"
      check choice.cbType == ""
      check choice.cbData.len == 0
      check choice.cbSupportedButUnused == false
      check choice.cbLost == (mode == cbPrefer)

when hasAsyncDispatch and defined(ssl):
  # Self-signed test certificates (DER, base64). Regenerate with:
  #   openssl req -x509 -newkey rsa:2048 -nodes -keyout k.pem -out c.pem \
  #     -days 3650 -subj "/CN=pgtest" -addext "subjectAltName=IP:127.0.0.1"
  #   openssl x509 -in c.pem -outform DER | base64 -w0
  const ipSanCertDerB64 =
    "MIIDFDCCAfygAwIBAgIUBC/ksOrlAHotFl9NjclhJw3G2O4wDQYJKoZIhvcNAQELBQAwETEPMA0G" &
    "A1UEAwwGcGd0ZXN0MB4XDTI2MDYwNDEwMDkxOVoXDTM2MDYwMTEwMDkxOVowETEPMA0GA1UEAwwG" &
    "cGd0ZXN0MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAp2J791gza2g6udeU/GqjOPo3" &
    "R3+qQjmnMMoseROShwYvy3jx3104MQjET3+CKSq+WE5s7/klCdth8OSXIx5v8pYXYWpv0pttoLY9u" &
    "EELVuDtakKDn6/JUGnqSLICaXROgwt+BFRvcowZDnQAN2NK2JLyjdniUb9/v2rJBei7dduPeXXGYX" &
    "TxFiD3CZARH3v0vHX7q8BLJcvvQyF7e4OjciPn6TElWwCQ8dhl+EbhZToqiB/Y2e/bFRc4akxVCsF" &
    "QkzPoL8ZjjtRZ+TdI2yA309ijQZjtl5NEyvZrepRDwcdi9YJ0jNrSwVvCc/kvwbIFX+ZPoaqjmWQ" &
    "MBl6eUJRy5QIDAQABo2QwYjAdBgNVHQ4EFgQUbk2YkIqLrUFiGt60lUd18n3TFU8wHwYDVR0jBBgw" &
    "FoAUbk2YkIqLrUFiGt60lUd18n3TFU8wDwYDVR0TAQH/BAUwAwEB/zAPBgNVHREECDAGhwR/AAABM" &
    "A0GCSqGSIb3DQEBCwUAA4IBAQCKxKeRBH89U/v3F/CCtc7yETsZTycPitHT+hhEZ27Q5lLsk6Ij6U" &
    "KXWpe9Jeols9IpchYGN6pa2BAj299504dLaEYe49qelytB9nS1PqZ5zPbulOu21cxLnlf2ZJWyn3N" &
    "WmcTyxI5RyG7I0jC1eXzlDOHgu9v9ZR2hlAzeXn01L73uU41AqJHO8lFOWdwfBxpCmWwznDjjHDUk" &
    "jFbr+SOpxKSCqQx7lDF+9Cvov2S4+h4X2VJIVPHunhafu50/8DSSzofhe4koJVi9SzY79P8ftBq+K" &
    "wgmje3FeNkhuoU5UNfDpUjxYvCj6qf5czhNYFUuj7MuHomym/pfH0vARKEA"

  # Same identity but SAN is DNS:example.com — no iPAddress entry at all.
  const dnsOnlyCertDerB64 =
    "MIIDGzCCAgOgAwIBAgIUTdXfQzY0TPGM5QtLNrtMKFZhSiwwDQYJKoZIhvcNAQELBQAwETEPMA0G" &
    "A1UEAwwGcGd0ZXN0MB4XDTI2MDYwNDEwMDkxOVoXDTM2MDYwMTEwMDkxOVowETEPMA0GA1UEAwwG" &
    "cGd0ZXN0MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAvpF69ndENQ0GoYmc1W66TykY3" &
    "GXR5xjj9WYRu2CQoSbpsEkjUy1aLeVd21FCP0EnHeld19ubu13R4G79uxm/WHWDVWb6vkUT7SjG0t" &
    "tulwwo3HB1BEhBam6gM26O5XeTMc/QYfUC/qvCkgYr4rNk8PMscygOlKrMTGef7wxp/Xq3r1x/K+S" &
    "4j3mhSiXJLz9bs3akYMnUuXrHhLwpLMGEu3iLwyByU69jqafm7mtsL0dzUVT/tfUPYAK/XB04wZlm" &
    "Lj1ELStyE/YE3Xz4hDp+w6HLo1o8LJS/uSqVKV2ewkvV3VlGhsJ8w7lXqaFX3E8HccLUlq227h6p7" &
    "Yt5oqd8YQIDAQABo2swaTAdBgNVHQ4EFgQUGczIcS+cbD+81sWdz9RUezuv/owwHwYDVR0jBBgwFo" &
    "AUGczIcS+cbD+81sWdz9RUezuv/owwDwYDVR0TAQH/BAUwAwEB/zAWBgNVHREEDzANggtleGFtcGxl" &
    "LmNvbTANBgkqhkiG9w0BAQsFAAOCAQEAPkrlJ66nQyFo70GOZ86HnKP2QXZnX1jV3JAUsIwyuP7Dx" &
    "IIohD05OO9aYg83H82ws407S+irdMiVoQ2Gfc1pPynZs05UZ8z1BTyhQxy0yANkBSz5+tKch3XbOR" &
    "rnQ7nuOgtIoWzaBYYoURN6q7kSk0nazgmBjHGfiE2SdP54PbUGFMENmySVSINJHvARYb3wC4w6E0o" &
    "LJlsnOUOJCVD64UVolb7UB2Ar/oLf5eqkNFjxBIgDu+Hh6drh58gzhFYE7EiA6LDLorjJssa9Vo+d" &
    "Fq+ENKzk1ucMPe+uxWNR+L3idun/UEXb7cyUDisqv9xsZH0m/c/vi1q2ZPTnYsto0A=="

  template withCert(b64: string, certVar, body: untyped) =
    let der = base64.decode(b64)
    let certVar {.inject.} = d2i_X509(der)
    try:
      body
    finally:
      x509Free(certVar)

  # Lazy-load these too: Apple's system libcrypto omits some LibreSSL exports
  # and an eager `{.dynlib.}` binding would abort the test binary at startup.
  type
    X509CheckIpAscFn = proc(cert: PX509, ipasc: cstring, flags: cuint): cint {.
      cdecl, gcsafe, raises: []
    .}
    X509CheckHostFn = proc(
      cert: PX509, name: cstring, nameLen: cint, flags: cuint, peerName: ptr cstring
    ): cint {.cdecl, gcsafe, raises: [].}
    X509GetHostFn =
      proc(param: pointer, idx: cint): cstring {.cdecl, gcsafe, raises: [].}
    X509GetHostflagsFn = proc(param: pointer): cuint {.cdecl, gcsafe, raises: [].}

  var
    x509CheckIpAscFn: X509CheckIpAscFn
    x509CheckHostFn: X509CheckHostFn
    x509GetHostFn: X509GetHostFn
    x509GetHostflagsFn: X509GetHostflagsFn
    x509TestSymsResolved: bool

  proc resolveX509TestSyms() =
    if x509TestSymsResolved:
      return
    let lib = loadLibPattern(DLLUtilName)
    if lib != nil:
      x509CheckIpAscFn = cast[X509CheckIpAscFn](symAddr(lib, "X509_check_ip_asc"))
      x509CheckHostFn = cast[X509CheckHostFn](symAddr(lib, "X509_check_host"))
      x509GetHostFn = cast[X509GetHostFn](symAddr(lib, "X509_VERIFY_PARAM_get0_host"))
      x509GetHostflagsFn =
        cast[X509GetHostflagsFn](symAddr(lib, "X509_VERIFY_PARAM_get_hostflags"))
    x509TestSymsResolved = true

  proc dnsMatches(cert: PX509, name: string): bool =
    doAssert x509CheckHostFn != nil, "X509_check_host unavailable"
    x509CheckHostFn(cert, name.cstring, name.len.cint, 0.cuint, nil) == 1

  proc ipMatches(cert: PX509, ip: string): bool =
    resolveX509TestSyms()
    doAssert x509CheckIpAscFn != nil, "X509_check_ip_asc unavailable"
    x509CheckIpAscFn(cert, ip.cstring, 0.cuint) == 1

  suite "SSL verify-full - certificate identity contract (OpenSSL backend)":
    test "IP-SAN cert matches its IP and rejects others":
      resolveX509TestSyms()
      if x509CheckIpAscFn == nil or x509CheckHostFn == nil or x509Free == nil:
        skip()
      else:
        withCert(ipSanCertDerB64, cert):
          check ipMatches(cert, "127.0.0.1")
          check not ipMatches(cert, "10.0.0.1")
          check not dnsMatches(cert, "example.com")

    test "DNS-SAN cert matches its hostname and rejects others":
      resolveX509TestSyms()
      if x509CheckIpAscFn == nil or x509CheckHostFn == nil or x509Free == nil:
        skip()
      else:
        withCert(dnsOnlyCertDerB64, cert):
          check dnsMatches(cert, "example.com")
          check not dnsMatches(cert, "evil.example.com")
          check not dnsMatches(cert, "pgtest")
          check not ipMatches(cert, "127.0.0.1")

  suite "SSL verify-full - enforceVerifyFullIdentity (OpenSSL backend)":
    test "installs the DNS host on the SSL handle":
      resolveX509TestSyms()
      if x509GetHostFn == nil or x509GetHostflagsFn == nil or sslGet0Param == nil or
          sslSet1Host == nil or x509VerifyParamSetHostflags == nil:
        skip()
      else:
        let ctx = newContext(verifyMode = CVerifyNone)
        let ssl = SSL_new(ctx.context)
        doAssert ssl != nil
        try:
          enforceVerifyFullIdentity(ssl, "db.example.com")
          check $x509GetHostFn(sslGet0Param(ssl), 0.cint) == "db.example.com"
          const noPartialWildcards = 0x4'u32 # X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS
          check (x509GetHostflagsFn(sslGet0Param(ssl)) and noPartialWildcards) != 0
        finally:
          SSL_free(ssl)

    test "accepts IP literals without error":
      if x509VerifyParamSet1IpAsc == nil:
        skip()
      else:
        let ctx = newContext(verifyMode = CVerifyNone)
        let ssl = SSL_new(ctx.context)
        doAssert ssl != nil
        try:
          enforceVerifyFullIdentity(ssl, "127.0.0.1")
          enforceVerifyFullIdentity(ssl, "::1")
          # Normalized literals: brackets and zone suffixes are stripped before
          # set1_ip_asc, which accepts only bare IPs.
          enforceVerifyFullIdentity(ssl, "[::1]")
          enforceVerifyFullIdentity(ssl, "fe80::1%eth0")
        finally:
          SSL_free(ssl)

  suite "SSL TLS version bounds (OpenSSL backend)":
    test "constant values match OpenSSL semantics":
      # std/openssl misdefines SSL_OP_NO_TLSv1_1 as bit 27 (TLSv1_2); the
      # local constant must be bit 28. SSL_OP_NO_SSLv2 is bit 24 on 1.0.x,
      # the only version where the fallback mask can still run.
      check sslOpNoSslv2 == 0x01000000'i64
      check sslOpNoTlsv11 == 0x10000000'i64
      check sslTls12Version == 0x0303
      check sslTls13Version == 0x0304

    test "the bounds are acknowledged and read back":
      # Exercises `applyTlsVersionBounds` (the helper `establishTls` calls) on
      # the installed libssl.
      for (min, max, wantMin, wantMax) in [
        (some(sslTls12), none(SslProtocolVersion), sslTls12Version, -1),
        (some(sslTls12), some(sslTls12), sslTls12Version, sslTls12Version),
        (some(sslTls13), some(sslTls13), sslTls13Version, sslTls13Version),
      ]:
        checkpoint $min & " " & $max
        let ctx = newContext(verifyMode = CVerifyNone)
        defer:
          destroyContext(ctx)
        # The system openssl.cnf may preset a maximum; no cap leaves it alone.
        let presetMax = SSL_CTX_ctrl(ctx.context, sslCtrlGetMaxProtoVersion, 0, nil)
        var controlled: bool
        try:
          controlled = applyTlsVersionBounds(ctx.context, min, max)
        except PgConfigError:
          # Only a libssl without TLS 1.3 (or its min-version control) may
          # refuse a TLS 1.3 minimum.
          check min == some(sslTls13)
          check SSL_CTX_ctrl(
            ctx.context, sslCtrlSetMinProtoVersion, sslTls13Version, nil
          ) == 0
          continue
        if controlled:
          # OpenSSL 1.1.0+; a wanted maximum of -1 means unchanged.
          check SSL_CTX_ctrl(ctx.context, sslCtrlGetMinProtoVersion, 0, nil) == wantMin
          check SSL_CTX_ctrl(ctx.context, sslCtrlGetMaxProtoVersion, 0, nil) ==
            (if wantMax == -1: presetMax.int else: wantMax)
        else:
          # OpenSSL < 1.1.0 / old LibreSSL: the NO_* fallback mask must land in
          # the context options, including the corrected NO_TLSv1_1 and NO_SSLv2
          # bits.
          let opts = SSL_CTX_ctrl(ctx.context, SSL_CTRL_OPTIONS, 0, nil)
          check (opts and sslOpNoTlsv11) != 0
          check (opts and sslOpNoSslv2) != 0

    test "a range preset by openssl.cnf is replaced or rejected, never emptied":
      const unset = none(SslProtocolVersion)

      proc apply(
          presetMin, presetMax: int,
          min, max: Option[SslProtocolVersion],
          keepsLibSslMin = false,
      ): tuple[min, max: int, err: string] =
        let ctx = newContext(verifyMode = CVerifyNone)
        defer:
          destroyContext(ctx)
        # What openssl.cnf's MinProtocol / MaxProtocol do to a new context.
        discard
          SSL_CTX_ctrl(ctx.context, sslCtrlSetMinProtoVersion, presetMin.clong, nil)
        discard
          SSL_CTX_ctrl(ctx.context, sslCtrlSetMaxProtoVersion, presetMax.clong, nil)
        try:
          discard applyTlsVersionBounds(ctx.context, min, max, keepsLibSslMin)
        except PgConfigError as e:
          result.err = e.msg
        result.min = SSL_CTX_ctrl(ctx.context, sslCtrlGetMinProtoVersion, 0, nil).int
        result.max = SSL_CTX_ctrl(ctx.context, sslCtrlGetMaxProtoVersion, 0, nil).int

      let probe = newContext(verifyMode = CVerifyNone)
      defer:
        destroyContext(probe)
      # Needs a libssl with TLS 1.3 and the controls that read the range back,
      # and one that accepts an empty range (LibreSSL refuses the second bound).
      if SSL_CTX_ctrl(probe.context, sslCtrlSetMinProtoVersion, sslTls13Version, nil) ==
          0 or
          SSL_CTX_ctrl(probe.context, sslCtrlGetMinProtoVersion, 0, nil) !=
          sslTls13Version or
          SSL_CTX_ctrl(probe.context, sslCtrlSetMaxProtoVersion, sslTls12Version, nil) ==
          0:
        skip()
      else:
        const (v12, v13) = (sslTls12Version, sslTls13Version)
        # The minimum replaces the preset one, also without an explicit one.
        check apply(v13, 0, unset, unset) == (v12, 0, "")
        check apply(v13, 0, some(sslTls12), unset) == (v12, 0, "")
        check apply(0, 0, unset, unset) == (v12, 0, "")
        check apply(0x0301, 0, unset, unset) == (v12, 0, "")
        # An explicit maximum lifts the preset one; an empty range is an error.
        check apply(0, v12, some(sslTls13), some(sslTls13)) == (v13, v13, "")
        check apply(0, v12, some(sslTls13), unset).err ==
          "ssl_min_protocol_version TLSv1.3 is above the MaxProtocol set in openssl.cnf"
        check apply(0, 0x0302, unset, unset).err ==
          "the MaxProtocol set in openssl.cnf is below TLSv1.2, " &
          "the lowest version this client accepts"
        check apply(v13, 0, unset, some(sslTls12)) == (v12, v12, "")
        # An empty ssl_min_protocol_version keeps a preset one above TLS 1.2.
        check apply(v13, 0, unset, unset, true) == (v13, 0, "")
        check apply(0, 0, unset, unset, true) == (v12, 0, "")
        check apply(0x0301, 0, unset, unset, true) == (v12, 0, "")
        check apply(v13, 0, some(sslTls12), unset, true) == (v12, 0, "")
        check apply(v13, 0, unset, some(sslTls12), true).err ==
          "ssl_max_protocol_version TLSv1.2 is below the MinProtocol set in openssl.cnf"
        check apply(v13, v12, unset, unset, true).err ==
          "the MaxProtocol set in openssl.cnf is below its MinProtocol"

    test "the pre-dial check agrees with the handshake's":
      for (min, max) in [
        (some(sslTls12), some(sslTls12)),
        (some(sslTls13), none(SslProtocolVersion)),
        (some(sslTls13), some(sslTls13)),
      ]:
        checkpoint $min & " " & $max
        let ctx = newContext(verifyMode = CVerifyNone)
        defer:
          destroyContext(ctx)
        var applied = true
        try:
          discard applyTlsVersionBounds(ctx.context, min, max)
        except PgConfigError:
          applied = false
        var passed = true
        try:
          checkTlsVersionBoundsSupported(
            ConnConfig(
              host: "h",
              sslMode: sslRequire,
              sslMinProtocolVersion: min,
              sslMaxProtocolVersion: max,
            )
          )
        except PgConfigError:
          passed = false
        check applied == passed

    test "the pre-dial check skips prefer only while plaintext is allowed":
      # An empty range, which `connect` itself would refuse earlier.
      var config = ConnConfig(
        host: "h",
        sslMode: sslPrefer,
        sslMinProtocolVersion: some(sslTls13),
        sslMaxProtocolVersion: some(sslTls12),
      )
      checkTlsVersionBoundsSupported(config)
      config.sslCertRequired = true
      expect PgConfigError:
        checkTlsVersionBoundsSupported(config)

  suite "SSL driveTlsHandshake (OpenSSL backend)":
    # `wrapConnectedSocket` defers the TLS handshake until the first
    # send/recv on the AsyncSocket. `driveTlsHandshake` completes it up
    # front so `SSL_get_peer_certificate` returns the leaf cert for SCRAM
    # channel binding — without it, cbRequire always fails on asyncdispatch.

    test "sslGetRbio / sslGetWbio resolve on this OpenSSL":
      # Universally exported on OpenSSL and BoringSSL; a nil resolver would
      # break the memory-BIO shuttle the handshake driver relies on.
      check sslGetRbio != nil
      check sslGetWbio != nil

    test "wrapConnectedSocket installs both memory BIOs on the SSL handle":
      if sslGetRbio == nil or sslGetWbio == nil:
        skip()
      else:
        let sock = newAsyncSocket(buffered = false)
        let ctx = newContext(verifyMode = CVerifyNone)
        try:
          wrapConnectedSocket(ctx, sock, handshakeAsClient)
          check sock.sslHandle != nil
          check sslGetRbio(sock.sslHandle) != nil
          check sslGetWbio(sock.sslHandle) != nil
        finally:
          sock.close()

    test "peer certificate is available on client after handshake":
      if not ensureTestCerts() or sslGetPeerCertificate == nil or x509Free == nil:
        skip()
      else:
        var peerCertOk = false
        var serverGotAppByte = false

        proc testBody() {.async.} =
          let listener = newAsyncSocket(buffered = false)
          listener.setSockOpt(OptReuseAddr, true)
          listener.bindAddr(Port(0))
          let port = listener.getLocalAddr()[1]
          listener.listen()

          proc serverSide() {.async.} =
            let s = await listener.accept()
            try:
              let serverCtx = newContext(
                verifyMode = CVerifyNone,
                certFile = CertDir / "server.crt",
                keyFile = CertDir / "server.key",
              )
              wrapConnectedSocket(serverCtx, s, handshakeAsServer)
              # asyncnet's sslLoop drives the server-side handshake inside recv,
              # then delivers the one application byte the client sends below.
              let data = await s.recv(1)
              serverGotAppByte = data.len == 1
            finally:
              s.close()

          let serverFut = serverSide()

          let c = newAsyncSocket(buffered = false)
          await c.connect("127.0.0.1", port)
          try:
            let clientCtx = newContext(verifyMode = CVerifyNone)
            wrapConnectedSocket(clientCtx, c, handshakeAsClient)
            await driveTlsHandshake(c, verifyingPeer = false, direct = false)
            let peer = sslGetPeerCertificate(c.sslHandle)
            peerCertOk = peer != nil
            if peer != nil:
              x509Free(peer)
            # Unblock the server's `recv(1)` so its future completes.
            await c.send(" ")
            # Closing with the server's session tickets unread sends an RST,
            # and Windows then drops the byte before the server reads it.
            # Bounded, so a byte that never arrives fails the check below.
            discard await serverFut.withTimeout(5000)
          finally:
            c.close()

          await serverFut
          listener.close()

        waitFor testBody()
        check peerCertOk
        check serverGotAppByte

    type TestServer = enum
      tsTls ## completes the handshake
      tsTls12NeedsClientCert ## fails it with an alert: we send no certificate
      tsGarbage ## answers the ClientHello with no TLS at all

    proc handshakeError(
        caFile: string, server: TestServer
    ): Future[ref CatchableError] {.async.} =
      ## What `driveTlsHandshake` raises, verifying the server against `caFile`.
      const
        SslVerifyFailIfNoPeerCert = 0x02
        SslCtrlSetMaxProtoVersion = 124
        Tls12Version = 0x0303
      let listener = newAsyncSocket(buffered = false)
      listener.setSockOpt(OptReuseAddr, true)
      listener.bindAddr(Port(0))
      let port = listener.getLocalAddr()[1]
      listener.listen()

      proc serverSide() {.async.} =
        let s = await listener.accept()
        try:
          if server == tsGarbage:
            discard await s.recv(1)
            await s.send("not a TLS record")
          else:
            let serverCtx = newContext(
              verifyMode = CVerifyNone,
              certFile = CertDir / "server.crt",
              keyFile = CertDir / "server.key",
            )
            if server == tsTls12NeedsClientCert:
              SSL_CTX_set_verify(
                serverCtx.context, SSL_VERIFY_PEER or SslVerifyFailIfNoPeerCert, nil
              )
              discard SSL_CTX_ctrl(
                serverCtx.context, SslCtrlSetMaxProtoVersion, Tls12Version, nil
              )
            wrapConnectedSocket(serverCtx, s, handshakeAsServer)
            discard await s.recv(1)
        except CatchableError:
          discard
        finally:
          s.close()

      let serverFut = serverSide()
      let clientCtx = newContext(verifyMode = CVerifyNone)
      SSL_CTX_set_verify(clientCtx.context, SSL_VERIFY_PEER, nil)
      doAssert SSL_CTX_load_verify_locations(
        clientCtx.context, cstring(CertDir / caFile), nil
      ) == 1
      let c = newAsyncSocket(buffered = false)
      await c.connect("127.0.0.1", port)
      try:
        wrapConnectedSocket(clientCtx, c, handshakeAsClient)
        await driveTlsHandshake(c, verifyingPeer = true, direct = false)
      except CatchableError as e:
        result = e
      finally:
        c.close()
      await serverFut
      listener.close()

    test "a server certificate our check rejects is a PgSecurityError":
      if not ensureTestCerts():
        skip()
      else:
        let err = waitFor handshakeError("wrong_ca.crt", tsTls)
        check err of PgSecurityError

    test "the server's alert stays a plain PgConnectionError":
      # Our check passed; the server then refuses us for lacking a certificate.
      if not ensureTestCerts():
        skip()
      else:
        let err = waitFor handshakeError("ca.crt", tsTls12NeedsClientCert)
        check err of PgConnectionError
        check not (err of PgSecurityError)

    test "a handshake failing before the certificate is no PgSecurityError":
      if not ensureTestCerts():
        skip()
      else:
        let err = waitFor handshakeError("ca.crt", tsGarbage)
        check err of PgConnectionError
        check not (err of PgSecurityError)

when hasChronos:
  suite "reconnectInPlace X509 capture rebind":
    test "field-copy alone leaves x509Capture pointers targeting newConn":
      # X509CertCaptureContext holds raw pointers into the connection that
      # installed it. reconnectInPlace value-copies the struct from a transient
      # newConn to conn: pre-fix, both certDer and the engine's x509 slot still
      # reference newConn's memory. Once newConn is GC'd the next TLS I/O
      # follows dangling pointers.
      var conn = PgConnection(serverCertDer: newSeq[byte](0))
      var newConn = PgConnection(serverCertDer: @[byte 0xAA, 0xBB])
      var eng: bssl.SslEngineContext

      installX509Capture(newConn.x509Capture, eng, addr newConn.serverCertDer)
      let newVtableAddr = cast[uint](addr newConn.x509Capture.vtable)

      conn.x509Capture = newConn.x509Capture
      conn.serverCertDer = newConn.serverCertDer

      check conn.x509Capture.certDer == addr newConn.serverCertDer
      check conn.x509Capture.certDer != addr conn.serverCertDer
      check cast[uint](eng.x509ctx) == newVtableAddr
      check cast[uint](eng.x509ctx) != cast[uint](addr conn.x509Capture.vtable)

    test "rebindX509Capture repoints certDer and engine slot at conn":
      var conn = PgConnection(serverCertDer: newSeq[byte](0))
      var newConn = PgConnection(serverCertDer: @[byte 0xAA, 0xBB])
      var eng: bssl.SslEngineContext

      installX509Capture(newConn.x509Capture, eng, addr newConn.serverCertDer)
      conn.x509Capture = newConn.x509Capture
      conn.serverCertDer = newConn.serverCertDer

      rebindX509Capture(conn.x509Capture, eng, addr conn.serverCertDer)

      check conn.x509Capture.certDer == addr conn.serverCertDer
      check cast[uint](eng.x509ctx) == cast[uint](addr conn.x509Capture.vtable)
      # `inner` still routes into the shared default validator (untouched by
      # rebind), so cert-chain delegation keeps working.
      check conn.x509Capture.inner == newConn.x509Capture.inner

when hasChronos:
  proc legacyX509Cert(pem = readCert("ca.crt")): string =
    ## `pem` under OpenSSL's legacy "X509 CERTIFICATE" banner.
    pem.replace("BEGIN CERTIFICATE", "BEGIN X509 CERTIFICATE").replace(
      "END CERTIFICATE", "END X509 CERTIFICATE"
    )

  proc connectWithIdentity(cert, key: string): tuple[raised, configFault: bool] =
    ## A load failure is PgConfigError; a loaded identity instead fails as a
    ## connection error when the mock server hangs up.
    var r: tuple[raised, configFault: bool]

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8)
          await sendBytes(st, @[byte('S')])
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()
      let config = ConnConfig(
        host: "127.0.0.1",
        port: ms.port,
        user: "test",
        database: "test",
        sslMode: sslRequire,
        sslCert: cert,
        sslKey: key,
      )

      try:
        let conn = await connect(config)
        await conn.close()
      except PgError as e:
        r.raised = true
        r.configFault = e of PgConfigError

      await serverFut
      await closeServer(ms)

    waitFor testBody()
    r

  suite "parseTrustAnchors - malformed PEM input":
    test "empty CERTIFICATE block alone raises PgError, not IndexDefect":
      const pem = "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n"
      expect PgError:
        discard parseTrustAnchors(pem)

    test "empty CERTIFICATE block mixed with a valid CA yields the valid anchor":
      const emptyBlock = "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n"
      let mixed = emptyBlock & readCert("ca.crt")
      let parsed = parseTrustAnchors(mixed)
      check parsed.backing.len > 0

    test "valid CA followed by empty CERTIFICATE block yields the valid anchor":
      const emptyBlock = "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n"
      let mixed = readCert("ca.crt") & emptyBlock
      let parsed = parseTrustAnchors(mixed)
      check parsed.backing.len > 0

    test "legacy X509 CERTIFICATE label is parsed as an anchor":
      let legacy = legacyX509Cert()
      let parsed = parseTrustAnchors(legacy)
      check parsed.backing.len > 0

    test "loadCertificate accepts the legacy X509 CERTIFICATE label":
      let legacy = legacyX509Cert()
      check loadCertificate(legacy) != nil
      check loadCertificate(readCert("ca.crt")) != nil

    test "loadCertificate rejects a PEM with no certificate block":
      expect TLSStreamProtocolError:
        discard loadCertificate(readCert("wrong_ca.key"))

    test "legacy-labelled sslcert passes client identity loading in connect":
      let legacy = legacyX509Cert(readCert("wrong_ca.crt"))
      let r = connectWithIdentity(legacy, readCert("wrong_ca.key"))
      check r.raised
      check not r.configFault

    test "PKCS#1 sslkey passes client identity loading in connect":
      let r =
        connectWithIdentity(readCert("wrong_ca.crt"), readCert("wrong_ca.rsa.key"))
      check r.raised
      check not r.configFault

    test "TRUSTED CERTIFICATE is skipped as an anchor, not trusted without its settings":
      let trusted = readCert("ca.trusted.crt")
      var msg = ""
      try:
        discard parseTrustAnchors(trusted)
      except PgConfigError as e:
        msg = e.msg
      check "TRUSTED CERTIFICATE" in msg
      # Plain anchors next to it still load.
      privateAccess(TrustAnchorStore)
      let mixed = parseTrustAnchors(readCert("ca.crt") & trusted)
      check mixed.store.anchors.len == 1

    test "TRUSTED CERTIFICATE sslcert is loaded without its trust settings":
      let trusted = readCert("ca.trusted.crt")
      privateAccess(TLSCertificate)
      let cert = loadCertificate(trusted)
      let plain = loadCertificate(readCert("ca.crt"))
      check cert.certs.len == 1
      check cert.certs[0].dataLen == plain.certs[0].dataLen

    test "TRUSTED CERTIFICATE sslcert with a truncated DER body is rejected":
      const pem =
        "-----BEGIN TRUSTED CERTIFICATE-----\n" & "MIIE\n" &
        "-----END TRUSTED CERTIFICATE-----\n"
      expect TLSStreamProtocolError:
        discard loadCertificate(pem)

    test "loadPrivateKey accepts PKCS#8, PKCS#1 and SEC1 banners":
      check loadPrivateKey(readCert("wrong_ca.key")) != nil
      check loadPrivateKey(readCert("wrong_ca.rsa.key")) != nil
      check loadPrivateKey(readCert("ec.key")) != nil

    test "loadPrivateKey skips a leading EC PARAMETERS block":
      const params =
        "-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----\n"
      check loadPrivateKey(params & readCert("ec.key")) != nil

    test "loadCertificate re-encodes legacy blocks mixed with canonical ones":
      privateAccess(TLSCertificate)
      let ca = loadCertificate(readCert("ca.crt"))
      let wrongCa = loadCertificate(readCert("wrong_ca.crt"))
      let mixed =
        loadCertificate(readCert("ca.crt") & legacyX509Cert(readCert("wrong_ca.crt")))
      check mixed.certs.len == 2
      check mixed.certs[0].dataLen == ca.certs[0].dataLen
      check mixed.certs[1].dataLen == wrongCa.certs[0].dataLen

    test "loadPrivateKey skips an empty key block":
      const empty = "-----BEGIN PRIVATE KEY-----\n-----END PRIVATE KEY-----\n"
      check loadPrivateKey(empty & readCert("wrong_ca.rsa.key")) != nil

    const legacyEncryptedKey =
      "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\n" &
      "DEK-Info: AES-256-CBC,00\n\nAAAA\n-----END RSA PRIVATE KEY-----\n"
    const pkcs8EncryptedKey =
      "-----BEGIN ENCRYPTED PRIVATE KEY-----\nAAAA\n-----END ENCRYPTED PRIVATE KEY-----\n"

    proc loadKeyError(pem: string, passphrase = ""): string =
      try:
        discard loadPrivateKey(pem, passphrase)
      except TLSStreamProtocolError as e:
        return e.msg

    proc derPem(label: string, der: seq[byte]): string =
      "-----BEGIN " & label & "-----\n" & base64.encode(der) & "\n-----END " & label &
        "-----\n"

    proc derTlv(tag: byte, body: seq[byte]): seq[byte] =
      doAssert body.len < 0x80, "short-form length only"
      @[tag, byte(body.len)] & body

    const
      rsaOid = @[0x2A'u8, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x01]
      rsaPssOid = @[0x2A'u8, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x0A]
      ecOid = @[0x2A'u8, 0x86, 0x48, 0xCE, 0x3D, 0x02, 0x01]
      secp256k1 = @[0x2B'u8, 0x81, 0x04, 0x00, 0x0A]
      p256 = @[0x2A'u8, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07]
      # 1.2.3.200: a multi-byte arc
      unnamedOid = @[0x2A'u8, 0x03, 0x81, 0x48]
      # Stand-in for an inline ECParameters { version 1, ... }.
      explicitCurve = @[0x30'u8, 0x03, 0x02, 0x01, 0x01]
      # `openssl genpkey -algorithm ed25519`
      ed25519 =
        "-----BEGIN PRIVATE KEY-----\n" &
        "MC4CAQAwBQYDK2VwBCIEIKEeYP8vhwsQh0N/pkq39bFy882Xzyr/1Ye04qr+wTnQ\n" &
        "-----END PRIVATE KEY-----\n"
      dsa = "-----BEGIN DSA PRIVATE KEY-----\nAAAA\n-----END DSA PRIVATE KEY-----\n"
      openssh =
        "-----BEGIN OPENSSH PRIVATE KEY-----\nAAAA\n-----END OPENSSH PRIVATE KEY-----\n"

    proc pkcs8Pem(alg: seq[byte]): string =
      ## PrivateKeyInfo { 0, `alg`, OCTET STRING {} }: no key BearSSL can read.
      derPem(
        "PRIVATE KEY",
        derTlv(0x30, @[0x02'u8, 0x01, 0x00] & derTlv(0x30, alg) & @[0x04'u8, 0x00]),
      )

    proc sec1Pem(params: seq[byte]): string =
      ## SEC1 ECPrivateKey { 1, OCTET STRING, [0] `params` }
      derPem(
        "EC PRIVATE KEY",
        derTlv(0x30, @[0x02'u8, 0x01, 0x01, 0x04, 0x01, 0x01] & derTlv(0xA0, params)),
      )

    test "loadPrivateKey reports passphrase-protected keys":
      let plain = readCert("wrong_ca.rsa.key")
      check EncryptedKeyMsg == loadKeyError(readCert("server.enc.key"))
      check EncryptedKeyMsg == loadKeyError(pkcs8EncryptedKey)
      # Asking for a passphrase would not help with the legacy encryption.
      check LegacyEncryptedKeyMsg == loadKeyError(legacyEncryptedKey)
      # An encrypted block before any usable key aborts the load.
      check LegacyEncryptedKeyMsg == loadKeyError(legacyEncryptedKey & plain)
      check EncryptedKeyMsg == loadKeyError(pkcs8EncryptedKey & plain)
      # Blank lines around the RFC 1421 headers are not body text.
      check LegacyEncryptedKeyMsg ==
        loadKeyError(
          legacyEncryptedKey.replace("-----\nProc-Type", "-----\n\nProc-Type")
        )

    test "loadPrivateKey decrypts PKCS#8 keys with a passphrase":
      let encrypted = readCert("server.enc.key")
      check loadPrivateKey(encrypted, "test") != nil
      check loadPrivateKey(ed25519 & encrypted, "test") != nil
      check WrongPassphraseMsg == loadKeyError(encrypted, "wrong")
      check LegacyEncryptedKeyMsg == loadKeyError(legacyEncryptedKey, "test")

    test "loadPrivateKey loads a plain key before encrypted blocks":
      let plain = readCert("wrong_ca.rsa.key")
      check loadPrivateKey(plain & legacyEncryptedKey) != nil
      check loadPrivateKey(plain & pkcs8EncryptedKey) != nil

    test "key blocks BearSSL cannot read are skipped, encrypted or not":
      let plain = readCert("wrong_ca.rsa.key")
      const brokenDsa = "-----BEGIN DSA PRIVATE KEY-----\nAAAA\n"
      check loadPrivateKey(dsa & plain) != nil
      check loadPrivateKey(openssh & plain) != nil
      check loadPrivateKey(brokenDsa & plain) != nil
      # Removing the passphrase would not make a DSA key loadable.
      let encryptedDsa = legacyEncryptedKey.replace("RSA PRIVATE", "DSA PRIVATE")
      check loadPrivateKey(encryptedDsa & plain) != nil
      check "Unsupported private key type DSA PRIVATE KEY; only RSA and EC keys are supported" ==
        loadKeyError(encryptedDsa)

    test "unsupported key types are named, not reported as missing":
      const unsupportedDsa =
        "Unsupported private key type DSA PRIVATE KEY; only RSA and EC keys are supported"
      check unsupportedDsa == loadKeyError(dsa)
      check "Unsupported private key type OPENSSH PRIVATE KEY; only RSA and EC keys are supported" ==
        loadKeyError(openssh)
      # The first unsupported banner is named.
      check unsupportedDsa == loadKeyError(dsa & openssh)
      # A readable key still wins.
      check loadPrivateKey(dsa & readCert("wrong_ca.rsa.key")) != nil
      # Certificates and empty supported blocks keep the plain miss.
      check "Could not find private key" == loadKeyError(readCert("ca.crt"))
      check "Could not find private key" ==
        loadKeyError("-----BEGIN PRIVATE KEY-----\n-----END PRIVATE KEY-----\n")

    test "PKCS#8 keys of an algorithm BearSSL lacks are named":
      const unsupportedEd25519 =
        "Unsupported private key algorithm Ed25519 in PRIVATE KEY block; " &
        "only RSA and EC keys are supported"
      check unsupportedEd25519 == loadKeyError(ed25519)
      # The first unreadable block is named, whichever kind it is.
      check unsupportedEd25519 == loadKeyError(ed25519 & dsa)
      # Also when a later broken block ends the scan.
      let truncated = readCert("wrong_ca.rsa.key")
      check unsupportedEd25519 ==
        loadKeyError(ed25519 & truncated[0 ..< truncated.find("-----END")])
      # An encrypted key may only need its encryption changed: that is the
      # advice, not converting it to RSA or EC.
      check LegacyEncryptedKeyMsg == loadKeyError(ed25519 & legacyEncryptedKey)
      # A readable key after it still wins.
      check loadPrivateKey(ed25519 & readCert("wrong_ca.rsa.key")) != nil

      check "Unsupported private key algorithm OID 1.2.3.200 in PRIVATE KEY block; " &
        "only RSA and EC keys are supported" ==
        loadKeyError(pkcs8Pem(derTlv(0x06, unnamedOid)))
      # A PSS key is RSA too, so the message names the RSA form that loads.
      check "Unsupported private key algorithm RSASSA-PSS in PRIVATE KEY block; " &
        "only rsaEncryption RSA and EC keys are supported" ==
        loadKeyError(pkcs8Pem(derTlv(0x06, rsaPssOid)))

    test "a key BearSSL rejects after an unsupported one still names the first":
      let brokenRsa = pkcs8Pem(derTlv(0x06, rsaOid))
      let bearSslError = loadKeyError(brokenRsa)
      check "Unsupported" notin bearSslError
      check "Unsupported private key algorithm Ed25519 in PRIVATE KEY block; " &
        "only RSA and EC keys are supported" == loadKeyError(ed25519 & brokenRsa)

    test "EC keys on a curve BearSSL lacks are named":
      const unsupportedCurve = " block; only P-256, P-384 and P-521 are supported"
      check "Unsupported EC curve secp256k1 in PRIVATE KEY" & unsupportedCurve ==
        loadKeyError(pkcs8Pem(derTlv(0x06, ecOid) & derTlv(0x06, secp256k1)))
      let sec1 = sec1Pem(derTlv(0x06, secp256k1))
      check "Unsupported EC curve secp256k1 in EC PRIVATE KEY" & unsupportedCurve ==
        loadKeyError(sec1)
      check "Unsupported EC curve OID 1.2.3.200 in PRIVATE KEY" & unsupportedCurve ==
        loadKeyError(pkcs8Pem(derTlv(0x06, ecOid) & derTlv(0x06, unnamedOid)))
      # A supported curve is left to BearSSL.
      check "Unsupported" notin
        loadKeyError(pkcs8Pem(derTlv(0x06, ecOid) & derTlv(0x06, p256)))
      # A readable key after it still wins.
      check loadPrivateKey(sec1 & readCert("wrong_ca.rsa.key")) != nil

    test "EC keys with explicit curve parameters are named":
      # `openssl ecparam -param_enc explicit`; BearSSL reads named curves only.
      const unsupportedExplicit =
        " block; only the named curves P-256, P-384 and P-521 are supported"
      check "Unsupported explicit EC parameters in PRIVATE KEY" & unsupportedExplicit ==
        loadKeyError(pkcs8Pem(derTlv(0x06, ecOid) & explicitCurve))
      check "Unsupported explicit EC parameters in EC PRIVATE KEY" & unsupportedExplicit ==
        loadKeyError(sec1Pem(explicitCurve))
      # Parameters that are neither an OID nor a SEQUENCE are left to BearSSL.
      check "Unsupported" notin
        loadKeyError(pkcs8Pem(derTlv(0x06, ecOid) & @[0x05'u8, 0x00]))
      check loadPrivateKey(sec1Pem(explicitCurve) & readCert("wrong_ca.rsa.key")) != nil

    test "a malformed unsupported block is reported as malformed":
      for pem in [
        "-----BEGIN OPENSSH PRIVATE KEY-----\nAAAA\n",
        "-----BEGIN DSA PRIVATE KEY-----\nAAAA\n-----END EC PRIVATE KEY-----\n",
      ]:
        check loadKeyError(pem).startsWith("Invalid PEM encoding in ")

    test "banner text in key errors is bounded and escaped":
      let label = "\x1b[31m" & 'X'.repeat(100) & " PRIVATE KEY"
      let msg = loadKeyError(
        "-----BEGIN " & label & "-----\nAAAA\n-----END " & label & "-----\n"
      )
      check "Unsupported private key type \\x1B[31m" & 'X'.repeat(59) &
        "...; only RSA and EC keys are supported" == msg

    test "OID text in key errors is bounded":
      var oid = newSeq[byte](60)
      oid[0] = 0x2A # 1.2, then 59 zero arcs
      let text = "1.2" & ".0".repeat(59)
      check "Unsupported private key algorithm OID " & text[0 ..< 64] &
        "... in PRIVATE KEY block; only RSA and EC keys are supported" ==
        loadKeyError(pkcs8Pem(derTlv(0x06, oid)))

    test "truncated key blocks are reported as malformed":
      for key in [pkcs8EncryptedKey, legacyEncryptedKey]:
        let truncated = key[0 ..< key.find("-----END")]
        check "Invalid PEM encoding" in loadKeyError(truncated)

    test "key DER that ends before its algorithm or curve is left to BearSSL":
      # Each stops the pre-check at a different missing field; reading on would
      # index past the DER.
      let version = @[0x02'u8, 0x01, 0x01]
      for (label, der) in [
        ("PRIVATE KEY", @[0x30'u8]), # SEQUENCE tag without a length
        ("PRIVATE KEY", derTlv(0x30, newSeq[byte]())), # no version
        ("PRIVATE KEY", derTlv(0x30, @[0x02'u8, 0x01, 0x00])), # no algorithm
        ("EC PRIVATE KEY", @[0x04'u8, 0x00]), # not a SEQUENCE
        ("EC PRIVATE KEY", derTlv(0x30, version)), # no privateKey
        ("EC PRIVATE KEY", derTlv(0x30, version & @[0x04'u8, 0x01, 0x01])), # no [0]
      ]:
        # BearSSL's errors carry its code; the pre-check's do not.
        check "(code: " in loadKeyError(derPem(label, der))

    test "a 4-byte DER length at the sign bit is rejected, not wrapped":
      # 0x80000000 wraps negative in a 32-bit int and passed the bounds check.
      # On the OID, an unchecked length would index past the data.
      let msg = loadKeyError(pkcs8Pem(@[0x06'u8, 0x84, 0x80, 0x00, 0x00, 0x00]))
      check msg.len > 0
      check "Unsupported" notin msg
      expect TLSStreamProtocolError:
        discard loadCertificate(
          derPem("TRUSTED CERTIFICATE", @[0x30'u8, 0x84, 0x80, 0x00, 0x00, 0x00])
        )

    test "a malformed key block is reported as such, not as encrypted":
      const corrupt = "-----BEGIN PRIVATE KEY-----\nAA*A\n-----END PRIVATE KEY-----\n"
      let msg = loadKeyError(corrupt & legacyEncryptedKey)
      check "Invalid PEM encoding" in msg

    test "structurally broken blocks are reported, not skipped":
      let cert = readCert("ca.crt")
      let truncated = cert[0 ..< cert.find("-----END")]
      let mismatched =
        cert.replace("-----END CERTIFICATE-----", "-----END PRIVATE KEY-----")
      let lines = cert.splitLines
      let colonInBody = (lines[0 .. 2] & @["AAAA:AAAA"] & lines[3 .. ^1]).join("\n")
      for pem in [cert & truncated, mismatched, colonInBody]:
        expect TLSStreamProtocolError:
          discard loadCertificate(pem)
        expect PgConfigError:
          discard parseTrustAnchors(pem)

    test "base64 that BearSSL would reject is not decoded leniently":
      let lines = readCert("ca.crt").splitLines
      var mangled = lines
      mangled[1] = mangled[1][0 ..< ^2] & "-_"
      var truncated = lines
      truncated[1] = truncated[1][0 ..< ^1]
      for pem in [mangled.join("\n"), truncated.join("\n")]:
        expect PgConfigError:
          discard parseTrustAnchors(pem)

    test "folded RFC 1421 headers are not body text":
      check LegacyEncryptedKeyMsg ==
        loadKeyError(
          legacyEncryptedKey.replace("DEK-Info", "Comment: a\n  b\nDEK-Info")
        )

    test "banners are matched case-sensitively, as by OpenSSL":
      expect TLSStreamProtocolError:
        discard
          loadCertificate(readCert("ca.crt").replace("CERTIFICATE", "certificate"))

    test "text around PEM blocks is ignored":
      let key = readCert("wrong_ca.rsa.key")
      check loadPrivateKey(key & "\n") != nil
      check loadPrivateKey("# comment\n" & key & "# trailing note\n") != nil
      check loadCertificate(readCert("ca.crt") & "\n# note\n") != nil
      check parseTrustAnchors(readCert("ca.crt") & "\n# note\n").backing.len > 0

    test "loadPrivateKey rejects a PEM with no key block":
      expect TLSStreamProtocolError:
        discard loadPrivateKey(readCert("ca.crt"))

    test "a PEM with no anchor is a config fault, not a connection failure":
      # `PgConnectionError` is the reconnect-worthy family; a PEM that can never
      # parse must not land an application in a retry loop.
      const pem = "-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n"
      var raised: ref PgError
      try:
        discard parseTrustAnchors(pem)
      except PgError as e:
        raised = e
      check raised != nil
      check raised of PgConfigError

    test "PEM that does not decode at all is a config fault too":
      # Garbage yields no block at all, the anchorless case.
      var raised: ref PgError
      try:
        discard parseTrustAnchors("not a PEM certificate")
      except PgError as e:
        raised = e
      check raised != nil
      check raised of PgConfigError

    test "PEM with only non-CERTIFICATE blocks raises PgError":
      const pem =
        "-----BEGIN PRIVATE KEY-----\n" &
        "MC4CAQAwBQYDK2VwBCIEIN+NLDLNCHmoBpZm5oR0MpsHtL9tS1kYtL9x9wxTx9ZM\n" &
        "-----END PRIVATE KEY-----\n"
      expect PgError:
        discard parseTrustAnchors(pem)

    test "CERTIFICATE block with garbage body is skipped, not crashed":
      # Garbage DER hits the decoder-error path (safe pre-fix); regression guard.
      const pem =
        "-----BEGIN CERTIFICATE-----\n" & "QUFBQQ==\n" & "-----END CERTIFICATE-----\n"
      expect PgError:
        discard parseTrustAnchors(pem)

    # `openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256` and
    # `-newkey ed25519`, keys discarded.
    const
      ecCaCert =
        "-----BEGIN CERTIFICATE-----\n" &
        "MIIBgDCCASegAwIBAgIUH6ykHUZ6VL3URAUId84kZOgw1QswCgYIKoZIzj0EAwIw\n" &
        "FTETMBEGA1UEAwwKRUMgVGVzdCBDQTAgFw0yNjEwMjYxMDM4MjFaGA8yMTI2MTAw\n" &
        "MjEwMzgyMVowFTETMBEGA1UEAwwKRUMgVGVzdCBDQTBZMBMGByqGSM49AgEGCCqG\n" &
        "SM49AwEHA0IABKhoQVoTOvNooQtw1V2Ii3KmKZR/bsCWnD0bZ8n1qr8h9orzohA8\n" &
        "3JIc+cNn3g+57KP4oCP/grVC1XCVD6KhVw2jUzBRMB0GA1UdDgQWBBSMziPgfhTb\n" &
        "Trxpvv8ZVxqtOeGeZjAfBgNVHSMEGDAWgBSMziPgfhTbTrxpvv8ZVxqtOeGeZjAP\n" &
        "BgNVHRMBAf8EBTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIHwyb8+bAOHGk/FMjB/e\n" &
        "zXgLdb0AZPG7k4ekP2if5USjAiA2X/XoMBNyux2sAryrMT2xvK8CHsOUlaHMqVq3\n" &
        "dWLBnA==\n" & "-----END CERTIFICATE-----\n"
      ed25519CaCert =
        "-----BEGIN CERTIFICATE-----\n" &
        "MIIBSjCB/aADAgECAhQwCVBsntEtqbSEEuz1FA1v0SfqEjAFBgMrZXAwGjEYMBYG\n" &
        "A1UEAwwPRWQyNTUxOSBUZXN0IENBMCAXDTI2MTAyNjEwNDAyOFoYDzIxMjYxMDAy\n" &
        "MTA0MDI4WjAaMRgwFgYDVQQDDA9FZDI1NTE5IFRlc3QgQ0EwKjAFBgMrZXADIQB9\n" &
        "xJ88bOfZNqI9zSpjs+vt1bLwVEPb9sFKYtzgIunst6NTMFEwHQYDVR0OBBYEFAQ6\n" &
        "xdjDmoH+DueK3OKkQncqHvmkMB8GA1UdIwQYMBaAFAQ6xdjDmoH+DueK3OKkQncq\n" &
        "HvmkMA8GA1UdEwEB/wQFMAMBAf8wBQYDK2VwA0EA+iB5St8tBY/v/O130hRv7g09\n" &
        "2HmlG1jRhwuVzZ1Ulx51qtNW6EPykGjGnG6+tsdODXMlRM4y7Pz9HdAbXij5Bw==\n" &
        "-----END CERTIFICATE-----\n"
      # ecCaCert with an empty EC point, and with an RSA key of modulus 0. The
      # stale signatures don't matter: anchor decoding does not check them.
      emptyEcPointCert =
        "-----BEGIN CERTIFICATE-----\n" &
        "MIIBPjCB5qADAgECAhQfrKQdRnpUvdREBQh3ziRk6DDVCzAKBggqhkjOPQQDAjAV\n" &
        "MRMwEQYDVQQDDApFQyBUZXN0IENBMCAXDTI2MTAyNjEwMzgyMVoYDzIxMjYxMDAy\n" &
        "MTAzODIxWjAVMRMwEQYDVQQDDApFQyBUZXN0IENBMBgwEwYHKoZIzj0CAQYIKoZI\n" &
        "zj0DAQcDAQCjUzBRMB0GA1UdDgQWBBSMziPgfhTbTrxpvv8ZVxqtOeGeZjAfBgNV\n" &
        "HSMEGDAWgBSMziPgfhTbTrxpvv8ZVxqtOeGeZjAPBgNVHRMBAf8EBTADAQH/MAoG\n" &
        "CCqGSM49BAMCA0cAMEQCIHwyb8+bAOHGk/FMjB/ezXgLdb0AZPG7k4ekP2if5USj\n" &
        "AiA2X/XoMBNyux2sAryrMT2xvK8CHsOUlaHMqVq3dWLBnA==\n" &
        "-----END CERTIFICATE-----\n"
      zeroRsaModulusCert =
        "-----BEGIN CERTIFICATE-----\n" &
        "MIIBQjCB6qADAgECAhQfrKQdRnpUvdREBQh3ziRk6DDVCzAKBggqhkjOPQQDAjAV\n" &
        "MRMwEQYDVQQDDApFQyBUZXN0IENBMCAXDTI2MTAyNjEwMzgyMVoYDzIxMjYxMDAy\n" &
        "MTAzODIxWjAVMRMwEQYDVQQDDApFQyBUZXN0IENBMBwwDQYJKoZIhvcNAQEBBQAD\n" &
        "CwAwCAIBAAIDAQABo1MwUTAdBgNVHQ4EFgQUjM4j4H4U2068ab7/GVcarTnhnmYw\n" &
        "HwYDVR0jBBgwFoAUjM4j4H4U2068ab7/GVcarTnhnmYwDwYDVR0TAQH/BAUwAwEB\n" &
        "/zAKBggqhkjOPQQDAgNHADBEAiB8Mm/PmwDhxpPxTIwf3s14C3W9AGTxu5OHpD9o\n" &
        "n+VEowIgNl/16DATcrsdrAK8qzE9sbyvAh7DlJWhzKlat3ViwZw=\n" &
        "-----END CERTIFICATE-----\n"

    test "an EC CA certificate becomes an EC trust anchor":
      privateAccess(TrustAnchorStore)
      var parsed = parseTrustAnchors(ecCaCert) # var: `addr` of its backing
      check parsed.store.anchors.len == 1
      let anchor = parsed.store.anchors[0]
      check anchor.pkey.keyType == byte(KEYTYPE_EC)
      check anchor.pkey.key.ec.curve == EC_secp256r1
      check anchor.pkey.key.ec.qlen == 65 # uncompressed P-256 point
      check anchor.flags == cuint(X509_TA_CA)
      # BearSSL keeps these pointers; they must not point into the decoder.
      check anchor.dn.data == addr parsed.backing[^2][0]
      check anchor.pkey.key.ec.q == addr parsed.backing[^1][0]
      let mixed = parseTrustAnchors(readCert("ca.crt") & ecCaCert)
      check mixed.store.anchors.len == 2
      check mixed.store.anchors[0].pkey.keyType == byte(KEYTYPE_RSA)
      check mixed.store.anchors[1].pkey.keyType == byte(KEYTYPE_EC)

    test "a certificate BearSSL cannot decode does not drop the rest of the bundle":
      privateAccess(TrustAnchorStore)
      expect PgConfigError:
        discard parseTrustAnchors(ed25519CaCert)
      let mixed = parseTrustAnchors(ed25519CaCert & readCert("ca.crt"))
      check mixed.store.anchors.len == 1
      check mixed.store.anchors[0].pkey.keyType == byte(KEYTYPE_RSA)

    test "a certificate whose public key decodes empty is skipped, not copied from":
      # BearSSL decodes both; copying their key would index an empty buffer.
      privateAccess(TrustAnchorStore)
      for pem in [emptyEcPointCert, zeroRsaModulusCert]:
        expect PgConfigError:
          discard parseTrustAnchors(pem)
        let mixed = parseTrustAnchors(pem & readCert("ca.crt"))
        check mixed.store.anchors.len == 1
        check mixed.store.anchors[0].pkey.key.rsa.nlen > 0

    test "a certificate without CA basic constraints is pinned, not an issuer":
      # BearSSL lets only X509_TA_CA anchors sign other certificates.
      privateAccess(TrustAnchorStore)
      # gen_certs.sh gives server.crt a SAN extension only.
      let leaf = parseTrustAnchors(readCert("server.crt"))
      check leaf.store.anchors.len == 1
      check leaf.store.anchors[0].flags == 0
      check parseTrustAnchors(readCert("ca.crt")).store.anchors[0].flags ==
        cuint(X509_TA_CA)

  suite "cdecl callback len guards":
    test "appendDnCallback appends normal-size chunks":
      var buf: seq[byte]
      let src = @[byte 0xAA, 0xBB, 0xCC]
      appendDnCallback(
        cast[pointer](addr buf), cast[pointer](unsafeAddr src[0]), csize_t(src.len)
      )
      check buf == src

    test "appendDnCallback ignores len > high(int) instead of RangeDefect":
      var buf: seq[byte]
      let src = @[byte 0x11]
      let hugeLen = csize_t(high(int)) + csize_t(1)
      appendDnCallback(
        cast[pointer](addr buf), cast[pointer](unsafeAddr src[0]), hugeLen
      )
      check buf.len == 0

    test "appendDnCallback handles csize_t.high":
      var buf: seq[byte]
      let src = @[byte 0x22]
      appendDnCallback(
        cast[pointer](addr buf), cast[pointer](unsafeAddr src[0]), csize_t.high
      )
      check buf.len == 0

    type InnerEngine = object
      vtable: ptr X509Class # BearSSL passes the address of this first field
      gotLen: csize_t

    proc innerAppend(
        ctx: X509ClassPointerConst, buf: ConstPtrByte, len: csize_t
    ) {.cdecl, gcsafe, raises: [].} =
      cast[ptr InnerEngine](ctx).gotLen = len

    proc captureAppend(
        der: var seq[byte], src: openArray[byte], len: csize_t
    ): csize_t =
      ## Returns the len the inner engine received.
      # Field spelling differs across bearssl versions; see pg_bearssl.
      var innerVtable =
        X509Class(append: cast[typeof(default(X509Class).append)](innerAppend))
      var inner = InnerEngine(vtable: addr innerVtable, gotLen: high(csize_t))
      var cap = X509CertCaptureContext(
        inner: cast[X509ClassPointerConst](addr inner),
        certDer: addr der,
        capturing: true,
      )
      x509CaptureAppend(
        cast[X509ClassPointerConst](addr cap),
        cast[ConstPtrByte](unsafeAddr src[0]),
        len,
      )
      inner.gotLen

    test "x509CaptureAppend skips a chunk whose length overflows the buffer":
      var der = @[byte 0x33]
      let hugeLen = csize_t(high(int))
      check captureAppend(der, [byte 0x44], hugeLen) == hugeLen
      check der == @[byte 0x33]

    test "x509CaptureAppend accepts a zero-length chunk":
      var der: seq[byte]
      check captureAppend(der, [byte 0x55], 0) == 0
      check der.len == 0

    test "x509CaptureAppend appends a chunk and forwards it":
      var der = @[byte 0x33]
      check captureAppend(der, [byte 0x44, 0x45], 2) == 2
      check der == @[byte 0x33, 0x44, 0x45]

when hasChronos:
  import chronos/streams/asyncstream

  suite "chronos TLS handshake classification":
    # Self-signed RSA for localhost, valid only 2020-01-01..02. Regenerate:
    #   openssl req -x509 -newkey rsa:2048 -nodes \
    #     -keyout k.pem -out c.pem -subj "/CN=localhost" \
    #     -addext "subjectAltName=DNS:localhost" \
    #     -not_before 20200101000000Z -not_after 20200102000000Z
    const expiredCert = """-----BEGIN CERTIFICATE-----
MIIDHzCCAgegAwIBAgIUKXkWe/HrCbKSDlCqZoFrqXwtN+UwDQYJKoZIhvcNAQEL
BQAwFDESMBAGA1UEAwwJbG9jYWxob3N0MB4XDTIwMDEwMTAwMDAwMFoXDTIwMDEw
MjAwMDAwMFowFDESMBAGA1UEAwwJbG9jYWxob3N0MIIBIjANBgkqhkiG9w0BAQEF
AAOCAQ8AMIIBCgKCAQEA9w24nF7eFappWaptKD9SVQ66cNZJtl2iry8TzpIEdc6x
JSl6U2wnLnmCSPMz1airphykgvX1xfgejtbdy0X0ikbVbhlMxMFDRYR3laaSvMGx
KuPAedY4GOjri+M5CZ0k0PZ0JTTGWkmoUNkxtaRkgbHDLdPUzmag0sBbcFyynmkI
bWSbjqptDMGls+gwwGixks8L0B4s8rNNJYGPHvurk+wYkxrKOLX18INBlJ5qfyLs
rH875vVerr6//judsnKHEtaKCnKRhG2pt2mk/NHuhqnZRGWqVnLGOQa+LrUcVI5+
9XtLloNMu98Mn/cqROxN68FEMIv7ZZcyIpAHO+MNPwIDAQABo2kwZzAdBgNVHQ4E
FgQUoiI06AcVVlkxlpNrmqa4UPbfrREwHwYDVR0jBBgwFoAUoiI06AcVVlkxlpNr
mqa4UPbfrREwDwYDVR0TAQH/BAUwAwEB/zAUBgNVHREEDTALgglsb2NhbGhvc3Qw
DQYJKoZIhvcNAQELBQADggEBAOlcov2NXiabaZf+WhLggDfs6k1HhS2wSiMMgqJs
HiRIUZqqh5KrlhTMEeFOlVkadYs2JLNnXmiJ6fvO04eB9fuZidrrGgD3a2MBtJ7p
kMMENuhdRx9aN5bl37TLxZOKW6CZPDMlsHe7kn6D5Ag90LAeEVSrzV4xROQJAvxG
eM0r6Aweo7myN3bPBMzkD5oOLBoGo/Q6mn5PmuY5qGEX/R1Nfj6WfVwOKJwHOx58
rdyah4R2cjwIASd81W6i4vxUZH6sBFYVrPCDpUmHimxabTw6uXS8tpKKC3vZfcZS
Ifzbx3fAolwkb+N86Rs1+O3E18zk69+7krfxx0EkXPc1kX4=
-----END CERTIFICATE-----
"""
    const expiredKey = """-----BEGIN PRIVATE KEY-----
MIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQD3DbicXt4VqmlZ
qm0oP1JVDrpw1km2XaKvLxPOkgR1zrElKXpTbCcueYJI8zPVqKumHKSC9fXF+B6O
1t3LRfSKRtVuGUzEwUNFhHeVppK8wbEq48B51jgY6OuL4zkJnSTQ9nQlNMZaSahQ
2TG1pGSBscMt09TOZqDSwFtwXLKeaQhtZJuOqm0MwaWz6DDAaLGSzwvQHizys00l
gY8e+6uT7BiTGso4tfXwg0GUnmp/Iuysfzvm9V6uvr/+O52ycocS1ooKcpGEbam3
aaT80e6GqdlEZapWcsY5Br4utRxUjn71e0uWg0y73wyf9ypE7E3rwUQwi/tllzIi
kAc74w0/AgMBAAECggEAOpr4KKv+feA7dohNtabzxnakdqD2wnqK3YjK541O3o1m
C11ABesZjlZHuDttF+mXsmOICQMExu4ZfaPt4Esbe/ParG/2/JOl/Cc04PyvQXSn
LPfzEFPnYc1bFweTX7r14VYdbjgLN57SfT9Qofi52ORM2yGtkTraOrRj3I841ge4
IpKbJjkcxDVHFtQedTYSso3XLYBEnlj7xi/4LSttKLv5LzGlCzEh9YL81iianXYt
62ZySTUZ50Z2o8yTtpv/CO+w4XFC6TmrpnZg1bQuesJM8wKLUyqhTdNLBHeQJirA
mtv3xXYAS8jnEsO8u28KW0j+IZmHlm2xbySUM054wQKBgQD/G2oZ+35AxTMQu2jE
gNU/dMaK6FJgtZlCljjrBtkBKAClJlzdafGAXN4TIY06mPEUrQxCdEQM2AXUpvBl
vqWaGOCSa8dSJl+CyaFJv2TDRq8Q3EwEdTwAcOxmQLry8hWKHRi9vgv3/go9p+FX
qmzQblWdTlNif0QHfQu05e3ffwKBgQD36xcnlCw23MLiMqm81MF64j3tD8DlFccJ
6A1H2oYBCsneSoTD3aieqsYNMUiVvJH4YNw6ByqxsZE+fl/Am04J95ozgdEfmFaC
SLg9Iy2e7f7SbgUkMUrar9iHTu6VaS0SwVat7qJUZBnOcHwfTX6+kb4xV7d+uf3n
dO58NmmyQQKBgQD68Smuw1BPQGxaEjAd1Clw0VsYey3Fif1nncQBlWvTklkIG7OP
7c4tGa0uHnwBXz8Ouqbrm9jw1XLu2wRw4VefPMdz4Odh7PNZASRSGh5xZM+DA2EX
pYbPXEV+1D/SCcacZMDYrOCzIsdKHSEyjieZ5F79bXXi1xPBVgU0/lS+2wKBgQDI
lzxa17aWhTRhlKBlmrcZWCjGwHJQaLhsuYbVVmgKO9Jtu1mEqLof9wjb775M+RAa
KTTG9rmCoKtmJxYOXxpbUi0/849iwv1r2K7JOMdWyjXdyQr7564rFxBZGnJMDZdc
j3Y0sNpC8eM3dyfWo/si8gUzI0fij1ZyidfURKpsgQKBgQDP0gF3ONn+OGwCgUEj
Q4+esbU1u048dEtivYu0yMEdaRXOYYooXT/B5vR91LaSy1B1EbeSAXAYaXHQ8qFu
LQ0pnbWDcbpdJRYVH24gp9f/RbLT2q7ETXH3bMtqfWToXyvMIFOCl5kEu7YRdWBQ
JeOmWtVZvOCrgXRtH9DmA+/cbA==
-----END PRIVATE KEY-----
"""

    proc expiredCertError(
        mode: SslMode, rootCert = expiredCert
    ): ref PgConnectionError =
      ## `connect`'s error against a server presenting `expiredCert`.
      var err: ref PgConnectionError

      proc testBody(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
        let ms = startMockServer()

        # The server stream keeps no reference to `key` and `cert`, so they
        # arrive as parameters that outlive the handshake.
        proc serverHandler(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
          let st = await ms.accept()
          let reader = newAsyncStreamReader(st)
          let writer = newAsyncStreamWriter(st)
          var tls: TLSAsyncStream
          try:
            discard await readN(st, 8) # SSLRequest
            await sendBytes(st, @[byte('S')])
            tls = newTLSServerAsyncStream(
              reader, writer, key, cert, minVersion = TLSVersion.TLS12
            )
            await tls.handshake()
          except CatchableError:
            discard
          if tls != nil:
            await tls.reader.closeWait()
            await tls.writer.closeWait()
          await reader.closeWait()
          await writer.closeWait()
          await closeClient(st)

        let serverFut = serverHandler(key, cert)
        let config = ConnConfig(
          host: "127.0.0.1",
          port: ms.port,
          user: "test",
          database: "test",
          sslMode: mode,
          sslRootCert: rootCert,
        )
        try:
          let conn = await connect(config)
          await conn.close()
        except PgConnectionError as e:
          err = e
        await serverFut
        await closeServer(ms)

      waitFor testBody(TLSPrivateKey.init(expiredKey), TLSCertificate.init(expiredCert))
      err

    test "an expired certificate sslmode asked to verify is a PgSecurityError":
      # require with a CA verifies too, as in libpq.
      for mode in [sslVerifyCa, sslRequire]:
        let err = expiredCertError(mode)
        require err != nil
        check err of PgSecurityError
        check "TLS handshake failed" in err.msg

    test "BearSSL rejecting a certificate nothing asked to verify is no PgSecurityError":
      let err = expiredCertError(sslRequire, rootCert = "")
      require err != nil
      check "TLS handshake failed" in err.msg
      check not (err of PgSecurityError)

  suite "chronos TLS trust anchors":
    test "sslVerifyCa completes the handshake against the configured CA":
      # BearSSL's anchors point into `trustAnchorBufs`; had the buffers been
      # copied on their way into the connection, the originals would be freed
      # before the handshake reads them, and the chain would not verify.
      var sslEnabled = false
      var certDerLen = 0

      proc testBody(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
        let ms = startMockServer()

        proc serverHandler(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
          let st = await ms.accept()
          let reader = newAsyncStreamReader(st)
          let writer = newAsyncStreamWriter(st)
          var tls: TLSAsyncStream
          try:
            discard await readN(st, 8) # SSLRequest
            await sendBytes(st, @[byte('S')])
            tls = newTLSServerAsyncStream(
              reader, writer, key, cert, minVersion = TLSVersion.TLS12
            )
            await tls.handshake()
            var lenBuf = newSeq[byte](4)
            await tls.reader.readExactly(addr lenBuf[0], 4)
            discard await tls.reader.read(decodeInt32(lenBuf, 0) - 4) # StartupMessage
            var resp: seq[byte]
            resp.add(buildBackendMsg('R', @[0'u8, 0, 0, 0]))
            resp.add(buildBackendMsg('Z', @[byte('I')]))
            await tls.writer.write(resp)
            discard await tls.reader.read() # Terminate, then EOF
          except CatchableError:
            discard
          if tls != nil:
            await tls.reader.closeWait()
            await tls.writer.closeWait()
          await reader.closeWait()
          await writer.closeWait()
          await closeClient(st)

        let serverFut = serverHandler(key, cert)
        let config = ConnConfig(
          host: "127.0.0.1",
          port: ms.port,
          user: "test",
          database: "test",
          sslMode: sslVerifyCa,
          sslRootCert: readCert("ca.crt"),
        )
        try:
          let conn = await connect(config)
          sslEnabled = conn.sslEnabled
          certDerLen = conn.serverCertDer.len
          await conn.close()
        finally:
          await serverFut
          await closeServer(ms)

      # chronos's own PEM parsing rejects the CRLF a Windows openssl writes.
      waitFor testBody(
        loadPrivateKey(readCert("server.key")), loadCertificate(readCert("server.crt"))
      )
      check sslEnabled
      check certDerLen > 0

suite "sslrootcert=system config validation":
  test "initConnConfig takes it only with verify-full and no PEM CA":
    let cfg = initConnConfig(sslMode = sslVerifyFull, sslRootCertSystem = true)
    check cfg.sslRootCertSystem
    check cfg.verifiesServerCert
    validateTlsConfig(cfg) # stands in for sslrootcert
    var msg = ""
    try:
      discard initConnConfig(sslRootCertSystem = true)
    except PgConfigError as e:
      msg = e.msg
    # The default prefer is not raised, unlike parseDsn's unset sslmode.
    check msg ==
      "weak sslmode \"prefer\" may not be used with sslrootcert=system (use \"verify-full\")"
    expect PgConfigError:
      discard initConnConfig(
        sslMode = sslVerifyFull,
        sslRootCertSystem = true,
        sslRootCert = readCert("ca.crt"),
      )

  test "a hand-built config with a weak sslmode fails before I/O":
    for direct in [false, true]:
      let (err, sslRequestSeen, _) = connectBeforeSsl(
        ConnConfig(
          host: "localhost",
          hostaddr: "127.0.0.1",
          user: "test",
          database: "test",
          sslMode: sslRequire,
          sslRootCertSystem: true,
        ),
        direct,
      )
      require err != nil
      check err of PgConfigError
      check "sslrootcert=system" in err.msg
      check not sslRequestSeen

when defined(windows):
  proc msvcrtPutenv(
    entry: cstring
  ): cint {.cdecl, dynlib: "msvcrt.dll", importc: "_putenv".}

proc setCertEnv(name, val: string) =
  ## Sets `name`, or unsets it for "".
  if val.len > 0:
    putEnv(name, val)
  else:
    delEnv(name)
  when defined(windows):
    # Nim's OpenSSL DLLs read msvcrt's copy of the environment, which a UCRT
    # executable's putEnv does not reach.
    doAssert msvcrtPutenv(cstring(name & "=" & val)) == 0

template withCertEnv(file, dir: string, body: untyped) =
  ## `body` with only the given SSL_CERT_FILE / SSL_CERT_DIR ("" unsets).
  let saved = [
    ("SSL_CERT_FILE", getEnv("SSL_CERT_FILE")), ("SSL_CERT_DIR", getEnv("SSL_CERT_DIR"))
  ]
  setCertEnv("SSL_CERT_FILE", file)
  setCertEnv("SSL_CERT_DIR", dir)
  try:
    body
  finally:
    for (name, val) in saved:
      setCertEnv(name, val)

when hasChronos:
  var
    anyCaDn = [0x30'u8, 0] ## An empty DN.
    anyCaName = X500Name(data: addr anyCaDn[0], len: uint(anyCaDn.len))

  proc serveTlsStartup(
      ms: MockServer,
      key: TLSPrivateKey,
      cert: TLSCertificate,
      hangUp = false,
      askCert = false,
      startupSeen: ref bool = nil,
  ) {.async.} =
    ## Answer one SSLRequest, then a StartupMessage over TLS with ReadyForQuery
    ## (``hangUp``: by closing, as a pooler refusing the version does).
    ## ``askCert``: request a client certificate, accepting any.
    let st = await ms.accept()
    let reader = newAsyncStreamReader(st)
    let writer = newAsyncStreamWriter(st)
    var tls: TLSAsyncStream
    try:
      discard await readN(st, 8)
      await sendBytes(st, @[byte('S')])
      tls = newTLSServerAsyncStream(
        reader, writer, key, cert, minVersion = TLSVersion.TLS12
      )
      if askCert:
        x509MinimalInitFull(tls.x509, nil, 0)
        x509NoanchorInit(tls.xwc, X509ClassPointerConst(addr tls.x509.vtable))
        sslEngineSetX509(tls.scontext.eng, X509ClassPointerConst(addr tls.xwc.vtable))
        # A server context cannot check the client's signature by default.
        sslEngineSetDefaultRsavrfy(tls.scontext.eng)
        # BearSSL asks for a certificate only with a CA name to list.
        sslServerSetTrustAnchorNames(tls.scontext, addr anyCaName, 1)
      await tls.handshake()
      var lenBuf = newSeq[byte](4)
      await tls.reader.readExactly(addr lenBuf[0], 4)
      if startupSeen != nil:
        startupSeen[] = true
      discard await tls.reader.read(decodeInt32(lenBuf, 0) - 4)
      if hangUp:
        raise newException(CatchableError, "hang up")
      var resp: seq[byte]
      resp.add(buildBackendMsg('R', @[0'u8, 0, 0, 0]))
      resp.add(buildBackendMsg('Z', @[byte('I')]))
      await tls.writer.write(resp)
      discard await tls.reader.read() # Terminate, then EOF
    except CatchableError:
      discard
    if tls != nil:
      await tls.reader.closeWait()
      await tls.writer.closeWait()
    await reader.closeWait()
    await writer.closeWait()
    await closeClient(st)

elif hasAsyncDispatch:
  proc serveTlsStartup(
      ms: MockServer,
      hangUp = false,
      certFile = "server.crt",
      askCert = false,
      startupSeen: ref bool = nil,
  ) {.async.} =
    ## As the chronos one, with OpenSSL.
    let st = await ms.accept()
    try:
      discard await readN(st, 8)
      await sendBytes(st, @[byte('S')])
      let ctx = newContext(
        verifyMode = if askCert: CVerifyPeer else: CVerifyNone,
        certFile = CertDir / certFile,
        keyFile = CertDir / "server.key",
        caFile =
          if askCert:
            CertDir / "ca.crt"
          else:
            "",
      )
      wrapConnectedSocket(ctx, st, handshakeAsServer)
      let lenBuf = await readN(st, 4)
      if startupSeen != nil:
        startupSeen[] = true
      discard await readN(st, decodeInt32(lenBuf, 0) - 4)
      if hangUp:
        raise newException(CatchableError, "hang up")
      var resp: seq[byte]
      resp.add(buildBackendMsg('R', @[0'u8, 0, 0, 0]))
      resp.add(buildBackendMsg('Z', @[byte('I')]))
      await sendBytes(st, resp)
      discard await st.recv(5) # Terminate
    except CatchableError:
      discard
    finally:
      st.close()

proc connectSystemRoots(): tuple[err: ref CatchableError, sslEnabled: bool] =
  ## verify-full with sslrootcert=system to a server whose certificate
  ## `ca.crt` signed for localhost.
  doAssert ensureTestCerts(),
    "test certificates missing; install openssl and run `bash tests/gen_certs.sh`"
  var res: tuple[err: ref CatchableError, sslEnabled: bool]

  proc body(ms: MockServer, serverFut: Future[void]) {.async.} =
    let config = ConnConfig(
      host: "localhost",
      hostaddr: "127.0.0.1",
      port: ms.port,
      user: "test",
      database: "test",
      sslMode: sslVerifyFull,
      sslRootCertSystem: true,
      connectTimeout: seconds(5),
    )
    try:
      let conn = await connect(config)
      res.sslEnabled = conn.sslEnabled
      await conn.close()
    except CatchableError as e:
      res.err = e
    finally:
      await serverFut.wait(seconds(5))
      await closeServer(ms)

  when hasChronos:
    proc testBody(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms, key, cert))

    # Made outside the async frames, which must not own them.
    waitFor testBody(
      loadPrivateKey(readCert("server.key")), loadCertificate(readCert("server.crt"))
    )
  else:
    proc testBody() {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms))

    waitFor testBody()
  res

proc connectHangUpOverTls(): ref CatchableError =
  ## Protocol 3.2 over TLS to a server that closes on the StartupMessage.
  doAssert ensureTestCerts(),
    "test certificates missing; install openssl and run `bash tests/gen_certs.sh`"
  var res: ref CatchableError

  proc body(ms: MockServer, serverFut: Future[void]) {.async.} =
    let config = ConnConfig(
      host: "127.0.0.1",
      port: ms.port,
      user: "test",
      database: "test",
      sslMode: sslRequire,
      maxProtocolVersion: pv32,
      connectTimeout: seconds(5),
    )
    try:
      let conn = await connect(config)
      await conn.close()
    except CatchableError as e:
      res = e
    finally:
      await serverFut.wait(seconds(5))
      await closeServer(ms)

  when hasChronos:
    proc testBody(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms, key, cert, hangUp = true))

    waitFor testBody(
      loadPrivateKey(readCert("server.key")), loadCertificate(readCert("server.crt"))
    )
  else:
    proc testBody() {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms, hangUp = true))

    waitFor testBody()
  res

proc connectWithClientKey(
    keyFile, passphrase: string,
    askCert = false,
    required = false,
    maxVersion = none(SslProtocolVersion),
    startupSeen: ref bool = nil,
): ref CatchableError =
  ## Load `server.crt` and `keyFile` as the client certificate, then finish the
  ## handshake and startup. `askCert`: the server requests it.
  let cert = readCert("server.crt")
  let key = readCert(keyFile)
  var res: ref CatchableError

  proc body(ms: MockServer, serverFut: Future[void]) {.async.} =
    let config = ConnConfig(
      host: "127.0.0.1",
      port: ms.port,
      user: "test",
      database: "test",
      sslMode: sslRequire,
      sslCert: cert,
      sslKey: key,
      sslPassword: passphrase,
      sslCertRequired: required,
      sslMaxProtocolVersion: maxVersion,
      connectTimeout: seconds(5),
    )
    try:
      let conn = await connect(config)
      await conn.close()
    except CatchableError as e:
      res = e
    finally:
      await serverFut.wait(seconds(5))
      await closeServer(ms)

  when hasChronos:
    proc testBody(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
      let ms = startMockServer()
      await body(
        ms, serveTlsStartup(ms, key, cert, askCert = askCert, startupSeen = startupSeen)
      )

    waitFor testBody(loadPrivateKey(readCert("server.key")), loadCertificate(cert))
  else:
    proc testBody() {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms, askCert = askCert, startupSeen = startupSeen))

    waitFor testBody()
  res

suite "passphrase-protected client key":
  test "sslPassword decrypts it":
    let err = connectWithClientKey("server.enc.key", "test")
    if err != nil:
      checkpoint err.msg
    check err == nil

  test "sslPassword is unused for a plain key":
    check connectWithClientKey("server.key", "unused") == nil

  test "a missing or wrong passphrase is a config fault":
    let missing = connectWithClientKey("server.enc.key", "")
    check missing of PgConfigError
    check EncryptedKeyMsg in missing.msg
    let wrong = connectWithClientKey("server.enc.key", "S3CRET")
    check wrong of PgConfigError
    check WrongPassphraseMsg in wrong.msg
    check "S3CRET" notin wrong.msg
    when hasAsyncDispatch:
      # OpenSSL's outermost error, the same for every cause.
      check "PEM lib" notin wrong.msg

  when hasAsyncDispatch:
    test "a passphrase longer than OpenSSL's buffer is refused, not cut":
      let err = connectWithClientKey("server.enc.key", "x".repeat(2000))
      check err of PgConfigError
      check "sslPassword is too long" in err.msg

    test "a decrypted key that is not the certificate's is not blamed on the passphrase":
      let err = connectWithClientKey("encrypted.key", "test")
      check err of PgConfigError
      check WrongPassphraseMsg notin err.msg

proc connectRequiredCertRefusedTls(): tuple[err: ref CatchableError, extra: int] =
  ## prefer with sslCertRequired to a server answering 'N'. `extra`: bytes the
  ## client sent after that.
  var err: ref CatchableError
  var extra = 0

  proc testBody() {.async.} =
    let ms = startMockServer()

    proc serverHandler() {.async.} =
      let st = await ms.accept()
      try:
        discard await readN(st, 8)
        await sendBytes(st, @[byte('N')])
        extra = (await readN(st, 1)).len
      except CatchableError:
        discard
      await closeClient(st)

    let serverFut = serverHandler()
    try:
      let conn = await connect(
        ConnConfig(
          host: "127.0.0.1",
          port: ms.port,
          user: "test",
          database: "test",
          sslMode: sslPrefer,
          sslCert: readCert("server.crt"),
          sslKey: readCert("server.key"),
          sslCertRequired: true,
          connectTimeout: seconds(5),
        )
      )
      await conn.close()
    except CatchableError as e:
      err = e
    await serverFut.wait(seconds(5))
    await closeServer(ms)

  waitFor testBody()
  (err, extra)

when hasAsyncDispatch:
  var certCbSet, certCbCleared = 0

  proc countCertCb(ssl: SslPtr, cb: CertCb, arg: pointer) {.cdecl, raises: [].} =
    if cb == nil:
      inc certCbCleared
    else:
      inc certCbSet

  proc cancelStalledTls(): tuple[err: ref CatchableError, sslRequestSeen: bool] =
    ## A cancel over TLS timing out on a server that stalls after 'S'.
    var res: tuple[err: ref CatchableError, sslRequestSeen: bool]

    proc testBody() {.async.} =
      let ms = startMockServer()

      proc serverHandler() {.async.} =
        let st = await ms.accept()
        try:
          discard await readN(st, 8)
          res.sslRequestSeen = true
          await sendBytes(st, @[byte('S')])
          while (await st.recv(4096)).len > 0:
            discard
        except CatchableError:
          discard
        await closeClient(st)

      let serverFut = serverHandler()
      let conn = PgConnection(
        host: "127.0.0.1",
        port: ms.port,
        cancelKey: @[0'u8, 0, 0, 1],
        sslEnabled: true,
        config: ConnConfig(
          sslMode: sslRequire,
          sslCert: readCert("server.crt"),
          sslKey: readCert("server.key"),
          sslCertRequired: true,
        ),
      )
      try:
        await conn.cancelWithin(milliseconds(500))
      except CatchableError as e:
        res.err = e
      await serverFut.wait(seconds(5))
      # The abandoned handshake unwinds after the close.
      await sleepAsync(milliseconds(50))
      await closeServer(ms)

    waitFor testBody()
    res

suite "sslcertmode=require":
  when hasAsyncDispatch:
    test "a cancel timing out mid-handshake leaves the freed SSL alone":
      let slot = unsafeAddr sslSetCertCb # a `let`
      let saved = slot[]
      slot[] = countCertCb
      certCbSet = 0
      certCbCleared = 0
      defer:
        slot[] = saved
      let (err, sslRequestSeen) = cancelStalledTls()
      require err != nil
      checkpoint err.msg
      check err of PgTimeoutError
      check sslRequestSeen
      check certCbSet == 1 # else the cancel never reached the handshake
      check certCbCleared == 0

  test "a certificate the server asked for connects":
    if not canSeeCertRequest():
      skip()
    else:
      for version in [none(SslProtocolVersion), some(sslTls12)]:
        checkpoint $version
        let err = connectWithClientKey(
          "server.key", "", askCert = true, required = true, maxVersion = version
        )
        if err != nil:
          checkpoint err.msg
        check err == nil

  test "a server asking for none is refused before the StartupMessage":
    if not canSeeCertRequest():
      skip()
    else:
      for version in [none(SslProtocolVersion), some(sslTls12)]:
        checkpoint $version
        let seen = new(bool)
        let err = connectWithClientKey(
          "server.key", "", required = true, maxVersion = version, startupSeen = seen
        )
        require err != nil
        check err of PgSecurityError
        check "server did not request a client certificate" in err.msg
        check not seen[]

  test "without it, a server asking for none is accepted":
    let seen = new(bool)
    check connectWithClientKey("server.key", "", startupSeen = seen) == nil
    check seen[]

  test "a certificate asked for but not sent is refused":
    checkClientCertSent(requested = true, sent = true)
    for (requested, text) in [(true, "was not sent"), (false, "did not request")]:
      var msg = ""
      try:
        checkClientCertSent(requested, sent = false)
      except PgSecurityError as e:
        msg = e.msg
      check text in msg

  when hasChronos:
    test "a certificate sent for static ECDH counts as sent":
      check choseClientCert(authType = 0, hashId = 0xFF) # BR_AUTH_ECDH
      check choseClientCert(authType = 3, hashId = 4) # ECDSA, SHA-256
      check not choseClientCert(authType = 0, hashId = 0)

  test "under prefer, a server without TLS gets no plaintext fallback":
    if not canSeeCertRequest():
      skip()
    else:
      let (err, extra) = connectRequiredCertRefusedTls()
      require err != nil
      check err of PgSecurityError
      check "server does not support SSL" in err.msg
      check extra == 0

  test "a config that would send no certificate fails before the dial":
    for mode in [sslDisable, sslAllow, sslPrefer, sslRequire]:
      for direct in [false, true]:
        checkpoint $mode & ", direct: " & $direct
        let (err, _, dialed) = connectBeforeSsl(
          ConnConfig(
            host: "127.0.0.1",
            user: "test",
            database: "test",
            sslMode: mode,
            sslCertRequired: true,
          ),
          direct,
        )
        require err != nil
        check err of PgConfigError
        check (
          if mode in {sslDisable, sslAllow}: "needs sslmode of prefer or stronger"
          else: "needs a client certificate"
        ) in err.msg
        check not dialed

  test "a Unix-socket host fails alone, not the whole host list":
    if not canSeeCertRequest():
      skip()
    else:
      let (err, sslRequestSeen, _) = connectBeforeSsl(
        ConnConfig(
          hosts: @[HostEntry(host: "/nonexistent"), HostEntry(host: "127.0.0.1")],
          user: "test",
          database: "test",
          sslMode: sslPrefer,
          sslCert: readCert("server.crt"),
          sslKey: readCert("server.key"),
          sslCertRequired: true,
        )
      )
      require err != nil
      check not (err of PgConfigError)
      check "Unix-socket connection has no TLS" in err.msg
      check sslRequestSeen

  test "only Unix-socket hosts are a config fault":
    for hosts in [
      @[HostEntry(host: "/nonexistent")],
      @[HostEntry(host: "/nonexistent"), HostEntry(host: "/nonexistent2")],
    ]:
      let (err, _, dialed) = connectBeforeSsl(
        ConnConfig(
          hosts: hosts,
          user: "test",
          database: "test",
          sslMode: sslPrefer,
          sslCert: readCert("server.crt"),
          sslKey: readCert("server.key"),
          sslCertRequired: true,
        )
      )
      require err != nil
      check err of PgConfigError
      check "Unix-socket connection has no TLS" in err.msg
      check not dialed

suite "protocol version hint over TLS":
  test "a hang-up on the StartupMessage carries the hint":
    let err = connectHangUpOverTls()
    check err of PgConnectionError
    let cause = (ref PgConnectionError)(err).attempts[^1]
    checkpoint cause.msg
    check "a server or pooler that predates protocol negotiation" in cause.msg

proc connectVerified(
    host, certFile, rootFile: string, mode = sslVerifyFull, crlFile = "", crlDir = ""
): ref CatchableError =
  ## `mode` to `host` (dialed at 127.0.0.1) trusting `rootFile`, the server
  ## presenting `certFile`.
  doAssert ensureTestCerts(),
    "test certificates missing; install openssl and run `bash tests/gen_certs.sh`"
  var res: ref CatchableError

  proc body(ms: MockServer, serverFut: Future[void]) {.async.} =
    let config = ConnConfig(
      host: host,
      hostaddr: "127.0.0.1",
      port: ms.port,
      user: "test",
      database: "test",
      sslMode: mode,
      sslRootCert: readCert(rootFile),
      sslCrlFile: crlFile,
      sslCrlDir: crlDir,
      connectTimeout: seconds(5),
    )
    try:
      let conn = await connect(config)
      await conn.close()
    except CatchableError as e:
      res = e
    finally:
      await serverFut.wait(seconds(5))
      await closeServer(ms)

  when hasChronos:
    proc testBody(key: TLSPrivateKey, cert: TLSCertificate) {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms, key, cert))

    waitFor testBody(
      loadPrivateKey(readCert("server.key")), loadCertificate(readCert(certFile))
    )
  else:
    proc testBody() {.async.} =
      let ms = startMockServer()
      await body(ms, serveTlsStartup(ms, certFile = certFile))

    waitFor testBody()
  res

proc connectVerifyFull(host, certFile, rootFile: string): ref CatchableError =
  connectVerified(host, certFile, rootFile)

proc canVerifyHostnames(): bool =
  ## Without these symbols verify-full by hostname fails closed.
  when hasChronos:
    true
  else:
    sslSet1Host != nil and sslGet0Param != nil and x509VerifyParamSetHostflags != nil

proc canVerifySystemRoots(): bool =
  ## Apple's system libssl lacks `SSL_set1_host`, so verify-full fails closed.
  when hasChronos:
    true
  else:
    canVerifyHostnames() and sslCtxSetDefaultVerifyPaths != nil

suite "verify-full wildcard matching":
  # `wildcard.crt` carries `f*.partial.example` and `*.full.example`.
  test "a wildcard covering the whole leftmost label matches":
    let err = connectVerifyFull("foo.full.example", "wildcard.crt", "wildcard_ca.crt")
    if canVerifyHostnames():
      if err != nil:
        checkpoint err.msg
      check err == nil
    else:
      # Missing symbols must fail closed rather than skip the check.
      require err != nil
      checkpoint err.msg
      check err of PgSecurityError
      check "does not export" in err.msg

  test "a partial-label wildcard does not match":
    let err =
      connectVerifyFull("foo.partial.example", "wildcard.crt", "wildcard_ca.crt")
    require err != nil
    checkpoint err.msg
    check err of PgSecurityError
    if canVerifyHostnames():
      when hasChronos:
        check "X509BadServerName" in err.msg
      else:
        check "certificate verify failed" in err.msg
        if x509VerifyErrorString != nil:
          check "ostname mismatch" in err.msg # capitalised in some versions
        # The same chain verifying for the other name rules out a chain failure.
        check connectVerifyFull("foo.full.example", "wildcard.crt", "wildcard_ca.crt") ==
          nil

when defined(posix):
  proc connectStderr(mode: SslMode, crlFile = "", crlDir = ""): string =
    ## What a successful connect with these CRL settings writes to stderr.
    var err: ref CatchableError
    result = capturedStderr:
      err = connectVerified(
        "localhost", "server.crt", "ca.crt", mode, crlFile = crlFile, crlDir = crlDir
      )
    if err != nil:
      raise err

  suite "unused CRL notice":
    test "a CRL no CA is checked with is reported on stderr":
      const Notice = "sslcrl/sslcrldir is NOT checked"
      check Notice in connectStderr(sslPrefer, crlFile = "/nonexistent.crl")
      check Notice in connectStderr(sslPrefer, crlDir = "/nonexistent")
      check Notice notin connectStderr(sslPrefer)

    test "a plaintext fallback does not blame a missing CA":
      proc attempt() {.async.} =
        let ms = startMockServer()

        proc serverSide() {.async.} =
          let st = await ms.accept()
          discard await readN(st, 8)
          await sendBytes(st, @[byte('N')])
          await closeClient(st)

        let server = serverSide()
        try:
          let conn = await connect(
            ConnConfig(
              host: "127.0.0.1",
              port: ms.port,
              sslMode: sslPrefer,
              sslCrlFile: "/nonexistent.crl",
            )
          )
          await conn.close()
        except PgConnectionError:
          discard # closed during startup
        await server
        await closeServer(ms)

      let written = capturedStderr:
        waitFor attempt()
      check "falling back to plaintext" in written
      check "sslcrl" notin written

when hasChronos:
  suite "certificate revocation on chronos":
    test "a CRL that would be checked is refused before the dial":
      for (file, dir, key) in [("/x", "", "sslcrl"), ("", "/x", "sslcrldir")]:
        let config = ConnConfig(
          host: "127.0.0.1",
          port: 1,
          sslMode: sslVerifyCa,
          sslRootCert: "ca",
          sslCrlFile: file,
          sslCrlDir: dir,
        )
        var msg = ""
        try:
          discard waitFor connect(config)
        except PgConfigError as e:
          msg = e.msg
        check msg.startsWith(key & " is not supported by the chronos backend")
else:
  proc connectCrl(
      crlFile = "",
      crlDir = "",
      certFile = "crl_server.crt",
      rootFile = "crl_ca.crt",
      mode = sslVerifyCa,
  ): ref CatchableError =
    connectVerified("localhost", certFile, rootFile, mode, crlFile, crlDir)

  template withCrlDir(body: untyped) =
    let dir {.inject.} = createTempDir("pg_crl_", "")
    try:
      body
    finally:
      removeDir(dir)

  suite "certificate revocation":
    test "an unrevoked certificate connects":
      check connectCrl() == nil # no CRL, no check
      let err = connectCrl(CertDir / "crl_good.pem")
      if err != nil:
        checkpoint err.msg
      check err == nil

    test "a revoked, missing or expired CRL entry is a PgSecurityError":
      for (crl, reason) in [
        ("crl_revoked.pem", "certificate revoked"),
        ("crl_expired.pem", "CRL has expired"),
      ]:
        for mode in [sslRequire, sslVerifyCa]:
          let err = connectCrl(CertDir / crl, mode = mode)
          require err != nil
          checkpoint err.msg
          check err of PgSecurityError
          check reason in err.msg
      # A CRL of another CA says nothing about this one's certificates.
      let other = connectCrl(
        CertDir / "crl_good.pem", certFile = "server.crt", rootFile = "ca.crt"
      )
      require other != nil
      check other of PgSecurityError
      check "unable to get certificate CRL" in other.msg

    test "a CRL no CA is checked with is not read":
      check connectCrl("/nonexistent.crl", mode = sslPrefer) == nil

    test "an unreadable CRL fails closed, unlike libpq":
      # A certificate file is no CRL either.
      for path in ["/nonexistent.crl", CertDir / "crl_ca.crt"]:
        let err = connectCrl(path)
        require err != nil
        checkpoint err.msg
        check err of PgSecurityError
        check path in err.msg
        # It may be mid-replacement: a retry loop or a pool must not stop.
        check retryAdvice(err) != raStop
        if defined(posix) and path == "/nonexistent.crl":
          check "No such file" in err.msg

    test "a directory as sslCrlFile is named as one":
      withCrlDir:
        let err = connectCrl(dir)
        require err != nil
        check err of PgSecurityError
        check "is a directory (sslcrldir takes one)" in err.msg

    when defined(posix):
      test "a FIFO is refused, not opened":
        withCrlDir:
          let path = dir / "0123abcd.r0"
          require mkfifo(path.cstring, 0o600) == 0
          let link = dir / "link.crl"
          createSymlink(path, link)
          for err in [connectCrl(path), connectCrl(link), connectCrl(crlDir = dir)]:
            require err != nil
            checkpoint err.msg
            check err of PgSecurityError
            check "not a regular file" in err.msg

    test "the file is read again on each connection":
      withCrlDir:
        let path = dir / "current.crl"
        writeFile(path, "")
        check connectCrl(path) of PgSecurityError
        copyFile(CertDir / "crl_good.pem", path)
        check connectCrl(path) == nil
        copyFile(CertDir / "crl_revoked.pem", path)
        check connectCrl(path) of PgSecurityError

    test "a certificate in the CRL file is not trusted":
      withCrlDir:
        let path = dir / "mixed.pem"
        writeFile(path, readCert("crl_ca.crt") & readCert("crl_good.pem"))
        check connectCrl(path) == nil
        check connectCrl(path, rootFile = "wrong_ca.crt") of PgSecurityError

    test "sslCrlDir reads the hashed CRLs, and is no CA directory":
      withCrlDir:
        let missing = connectCrl(crlDir = dir / "none")
        require missing != nil
        check missing of PgSecurityError
        check "none" in missing.msg
        check "Additional info" notin missing.msg # the path again
        check retryAdvice(missing) != raStop
        # Not a hashed CRL name.
        copyFile(CertDir / "crl_good.pem", dir / "good.pem")
        copyFile(CertDir / "crl_ca.crt", dir / "0123abcd.0")
        let empty = connectCrl(crlDir = dir)
        require empty != nil
        check empty of PgSecurityError
        check dir in empty.msg
        check "openssl rehash" in empty.msg
        # A hashed name that cannot be read is no naming problem.
        writeFile(dir / "0123abcd.r1", "broken")
        let broken = connectCrl(crlDir = dir)
        require broken != nil
        checkpoint broken.msg
        check broken of PgSecurityError
        check "0123abcd.r1" in broken.msg
        check "openssl rehash" notin broken.msg
        # Nor is it skipped beside a good one: it may be the CA's newer CRL.
        copyFile(CertDir / "crl_good.pem", dir / "0123abcd.r0")
        let stale = connectCrl(crlDir = dir)
        require stale != nil
        check stale of PgSecurityError
        check "0123abcd.r1" in stale.msg
        check retryAdvice(stale) != raStop
        removeFile(dir / "0123abcd.r1")
        let good = connectCrl(crlDir = dir)
        if good != nil:
          checkpoint good.msg
        check good == nil
        check connectCrl(crlDir = dir, rootFile = "wrong_ca.crt") of PgSecurityError
        copyFile(CertDir / "crl_revoked.pem", dir / "0123abcd.r0")
        check connectCrl(crlDir = dir) of PgSecurityError

    when defined(posix):
      test "a symlinked sslCrlDir is resolved before its CRLs are listed":
        withCrlDir:
          createDir(dir / "v1")
          createSymlink(dir / "v1", dir / "current")
          copyFile(CertDir / "crl_good.pem", dir / "v1" / "0123abcd.r0")
          check connectCrl(crlDir = dir / "current") == nil
          # The path opened is the real one, which a switch cannot redirect.
          writeFile(dir / "v1" / "0123abcd.r0", "broken")
          let err = connectCrl(crlDir = dir / "current")
          require err != nil
          checkpoint err.msg
          check err of PgSecurityError
          check "v1" / "0123abcd.r0" in err.msg

    test "a broken CRL is not hidden by the CA's older one in sslCrlFile":
      withCrlDir:
        # Another CA's good one is no reason to skip it.
        copyFile(CertDir / "crl_good.pem", dir / "89abcdef.r0")
        let revoked = readCert("crl_revoked.pem")
        writeFile(dir / "0123abcd.r0", revoked[0 ..< revoked.len div 2])
        let err = connectCrl(CertDir / "crl_good.pem", dir)
        require err != nil
        check err of PgSecurityError
        check "0123abcd.r0" in err.msg

    test "a CRL with a damaged BEGIN or END line is refused, not skipped":
      withCrlDir:
        const Header = "-----BEGIN X509 CRL-----"
        const Footer = "-----END X509 CRL-----"
        let path = dir / "chain.pem"
        let good = readCert("crl_good.pem")
        let revoked = readCert("crl_revoked.pem")
        require Header in revoked and Footer in revoked
        var damaged = @[
          revoked.replace(Header, "-----BEGIN CRL-----"),
          revoked.replace(Header, "-----BEGIN CERTIFICATE REVOCATION LIST-----").replace(
            Footer, "-----END CERTIFICATE REVOCATION LIST-----"
          ),
          revoked.replace(Header, "----- BEGIN X509 CRL -----").replace(Footer, ""),
          revoked.replace(Header, "BEGIN X509 CRL-----").replace(Footer, ""),
          revoked.replace(Header, "----BEGIN X509 CRL-----"),
          revoked.replace(Header, "-----BEGIN X509 "),
          revoked.replace(Header, ""),
          revoked.replace(Footer, ""),
          # Both lines damaged alike.
          revoked.replace("-----BEGIN", "> -----BEGIN").replace(
            "-----END", "> -----END"
          ),
          # Mislabelled as well, and quoted on every line.
          revoked.replace("X509 CRL", "CRL").strip.indent(1, "> ") & "\n",
          revoked.replace("X509 CRL", "CERTIFICATE REVOCATION LIST").strip.indent(
            1, "> "
          ) & "\n",
          revoked.strip.indent(1, ">") & "\n",
          revoked.replace("-----", "\u2014\u2014"),
          revoked.replace("BEGIN", "Begin").replace("END", "End"),
        ]
        for cut in [1, 5, 8, 16, Header.len - 1, Header.len]:
          damaged.add Header[0 ..< cut]
        for broken in damaged:
          writeFile(path, good & broken)
          let err = connectCrl(path)
          checkpoint broken
          require err != nil
          checkpoint err.msg
          check err of PgSecurityError
          check "only 1 of 2 CRLs could be read" in err.msg

    test "a CRL without its BEGIN and END lines is refused, not skipped":
      withCrlDir:
        const Header = "-----BEGIN X509 CRL-----\n"
        const Footer = "-----END X509 CRL-----\n"
        let path = dir / "bare.pem"
        let good = readCert("crl_good.pem").replace("\r\n", "\n")
        let revoked = readCert("crl_revoked.pem").replace("\r\n", "\n")
        let bare = revoked.replace(Header, "").replace(Footer, "")
        # Joined to the CRL before it, after it, and before it.
        for (text, lineNo) in [
          (good.replace(Footer, "") & bare & Footer, good.countLines - 1),
          (good & bare, good.countLines),
          (bare & good, 1),
        ]:
          checkpoint text
          writeFile(path, text)
          let err = connectCrl(path)
          require err != nil
          checkpoint err.msg
          check err of PgSecurityError
          check "only 1 of 2 CRLs could be read" in err.msg
          # Only its place: the file may be a private key set by mistake.
          check "unexpected base64 on line " & $lineNo in err.msg
          check bare.splitLines[0] notin err.msg

    test "a private key as sslCrlFile is not quoted":
      withCrlDir:
        const Header = "-----BEGIN PRIVATE KEY-----"
        let path = dir / "key.pem"
        let key = readCert("server.key").replace("\r\n", "\n")
        require Header in key
        let body = key.splitLines[1]
        # The BEGIN line lost, and run into the body.
        for text in [key.replace(Header & "\n", ""), key.replace(Header & "\n", Header)]:
          writeFile(path, text)
          let err = connectCrl(path)
          require err != nil
          checkpoint err.msg
          check err of PgSecurityError
          check body[0 ..< 8] notin err.msg
        # The closing dashes lost too, whatever the END line looks like.
        for sep in ["", " "]:
          for text in [
            "-----BEGIN EC PRIVATE KEY" & sep & body & "\n",
            "-----BEGIN EC PRIVATE KEY" & sep & body & "-----END EC PRIVATE KEY\n",
          ]:
            writeFile(path, text)
            let err = connectCrl(path)
            require err != nil
            checkpoint err.msg
            check err of PgSecurityError
            check "unrecognised line \"-----BEGIN EC PRIVATE" in err.msg
            check body[0 ..< 8] notin err.msg

    test "a CRL in DER is refused, naming the conversion":
      withCrlDir:
        let path = dir / "ca.crl"
        var body = ""
        for line in readCert("crl_good.pem").splitLines:
          if not line.startsWith("-----"):
            body.add line.strip
        writeFile(path, decode(body))
        let err = connectCrl(path)
        require err != nil
        checkpoint err.msg
        check err of PgSecurityError
        check "openssl crl -inform DER" in err.msg

    test "a PKCS#7 block, which may hold CRLs, is refused, not skipped":
      withCrlDir:
        let path = dir / "p7.pem"
        for label in ["PKCS7", "PKCS #7 SIGNED DATA", "CMS"]:
          let begin = "-----BEGIN " & label & "-----"
          writeFile(
            path,
            readCert("crl_good.pem") & begin & "\nMAA=\n-----END " & label & "-----\n",
          )
          let err = connectCrl(path)
          checkpoint label
          require err != nil
          checkpoint err.msg
          check err of PgSecurityError
          check begin in err.msg

    test "an indented CRL is refused, naming its BEGIN line":
      withCrlDir:
        let path = dir / "indented.pem"
        writeFile(path, readCert("crl_good.pem").indent(2))
        let err = connectCrl(path)
        require err != nil
        checkpoint err.msg
        check err of PgSecurityError
        check "unrecognised line \"  -----BEGIN X509 CRL-----\"" in err.msg

    test "the line that made a CRL file unreadable is named":
      withCrlDir:
        let path = dir / "odd.pem"
        writeFile(path, readCert("crl_good.pem") & "-----BEGIN Root CA-----\n")
        let err = connectCrl(path)
        require err != nil
        checkpoint err.msg
        check err of PgSecurityError
        check "unrecognised line \"-----BEGIN Root CA-----\"" in err.msg

    test "text around the CRLs is no damage":
      withCrlDir:
        let path = dir / "commented.pem"
        let good = readCert("crl_good.pem")
        for (before, after) in [
          (
            "# --- BEGIN root CA ---\nCertificate Revocation List (CRL):\n----------\n",
            "\n----------\n",
          ),
          ("Issuer: Foo -- VENDOR CA\n", ""),
          ("--- BEGIN root CA ---\n", "---- END OF FILE ----\n"),
          ("The X509 CRL begins below - and ends there\n", ""),
          ("0123456789abcdef".repeat(4) & "\n", "=".repeat(64) & "\n"),
          # base64 SHA-384 and SHA-512
          (
            "OLBgp1GsljhM2TJ+sbHjaiH9txEUvgdDTAzHv2P24donTt6/529l+9Ua0vFImLlb\n",
            "z4PhNX7vuL3xVChQ1m2AB9Yg5AULVxXcg/SpIdNs6c5H0NE8XYXysP+DGNKHfuwv" &
              "Y7kxvUdBeoGlODJ6+SfaPg==\n",
          ),
          (
            "",
            "-----BEGIN PGP SIGNATURE-----\n\niQEz\n=abcd\n-----END PGP SIGNATURE-----\n",
          ),
          ("# Begin X509 CRL for Root CA\n", "# End X509 CRL for Root CA\n"),
          ("# --- Begin X509 CRL ---\nIssuer: Root CA\n", "# --- End X509 CRL ---\n"),
          ("# Begin CRL for Root CA\n", "# End CRL for Root CA\n"),
          (
            "# Begin X509 CRL for Root CA\n# SHA384: " &
              "OLBgp1GsljhM2TJ+sbHjaiH9txEUvgdDTAzHv2P24donTt6/529l+9Ua0vFImLlb\n",
            "",
          ),
          # Both decode to the start of a DER sequence, but one too short.
          ("# Begin CRL for Root CA\n# Contact: MAINTAINER@example.com\n", ""),
          ("MBhgp1GsljhM2TJ+sbHjaiH9txEUvgdDTAzHv2P24donTt6/529l+9Ua0vFImLlb\n", ""),
          ("# Backend X509 CRL\n", "# Append X509 CRL here\n"),
          ("", "-\n"),
          ("", "---\n"),
          ("", "-----\n\n"),
          ("-----BEGIN DH PARAMETERS-----\nMAA=\n-----END DH PARAMETERS-----\n", ""),
          (readCert("server.key"), readCert("crl_ca.crt")),
        ]:
          writeFile(path, before & good & after)
          let err = connectCrl(path)
          checkpoint before & "..." & after
          if err != nil:
            checkpoint err.msg
          check err == nil

    test "blanks inside the body lines are no second CRL":
      withCrlDir:
        let path = dir / "spaced.pem"
        for blank in [" ", "\t"]:
          var text = ""
          for line in readCert("crl_good.pem").splitLines:
            if line.len > 6 and not line.startsWith("-----"):
              text.add line[0 ..< 5] & blank & line[5 .. ^1] & "\n"
            else:
              text.add line & "\n"
          writeFile(path, text)
          let err = connectCrl(path)
          if err != nil:
            checkpoint err.msg
          check err == nil

    test "an oversized CRL file is refused, not read":
      withCrlDir:
        let path = dir / "huge.pem"
        let f = open(path, fmWrite)
        f.write(readCert("crl_good.pem"))
        f.setFilePos(64 * 1024 * 1024)
        f.write("\n")
        f.close()
        let err = connectCrl(path)
        require err != nil
        checkpoint err.msg
        check err of PgSecurityError
        check "exceeds the size limit" in err.msg

    test "every certificate in the chain is checked, not only the server's":
      withCrlDir:
        let path = dir / "chain.pem"
        let inter = readCert("crl_inter.pem")
        for (crls, reason) in [
          (readCert("crl_good.pem") & inter, ""),
          (readCert("crl_inter_revoked.pem") & inter, "certificate revoked"),
          (inter, "unable to get certificate CRL"), # none from the root
        ]:
          writeFile(path, crls)
          let err = connectCrl(path, certFile = "crl_chain.crt")
          if err != nil:
            checkpoint err.msg
          if reason.len == 0:
            check err == nil
          else:
            require err != nil
            check err of PgSecurityError
            check reason in err.msg

    test "the same CRL twice is accepted":
      withCrlDir:
        let good = readCert("crl_good.pem")
        let path = dir / "twice.pem"
        writeFile(path, good & good)
        copyFile(CertDir / "crl_good.pem", dir / "0123abcd.r0")
        check connectCrl(path, dir) == nil
        # What follows a repeated one is still read.
        let revoked = readCert("crl_revoked.pem")
        writeFile(path, good & good & revoked[0 ..< revoked.len div 2])
        let err = connectCrl(path)
        require err != nil
        checkpoint err.msg
        check "only 2 of 3 CRLs could be read" in err.msg

    test "a file that breaks after its first CRL is refused":
      withCrlDir:
        # OpenSSL has added the first one by the time it meets the break.
        copyFile(CertDir / "crl_good.pem", dir / "89abcdef.r0")
        let revoked = readCert("crl_revoked.pem")
        let path = dir / "0123abcd.r0"
        writeFile(path, readCert("crl_good.pem") & revoked[0 ..< revoked.len div 2])
        for err in [connectCrl(crlDir = dir), connectCrl(path)]:
          require err != nil
          check err of PgSecurityError
          check "0123abcd.r0" in err.msg

suite "sslrootcert=system handshake":
  test "SSL_CERT_FILE's roots verify the server":
    if not canVerifySystemRoots():
      skip()
    else:
      withCertEnv(CertDir / "ca.crt", ""):
        let (err, sslEnabled) = connectSystemRoots()
        if err != nil:
          checkpoint err.msg
        check err == nil
        check sslEnabled

  test "a server certificate no system root signed is a PgSecurityError":
    if not canVerifySystemRoots():
      skip()
    else:
      withCertEnv(CertDir / "wrong_ca.crt", ""):
        let (err, _) = connectSystemRoots()
        require err != nil
        check err of PgSecurityError

  when hasChronos:
    test "SSL_CERT_DIR's hashed names verify the server":
      let dir = createTempDir("pg_cert_dir_", "")
      try:
        copyFile(CertDir / "ca.crt", dir / "0123abcd.0")
        withCertEnv("", dir):
          let (err, sslEnabled) = connectSystemRoots()
          check err == nil
          check sslEnabled
      finally:
        removeDir(dir)

    test "an unreadable SSL_CERT_FILE is a PgConfigError naming it":
      let missing = CertDir / "missing.crt"
      withCertEnv(missing, ""):
        let (err, _) = connectSystemRoots()
        require err != nil
        check err of PgConfigError
        check ("SSL_CERT_FILE \"" & missing & "\"") in err.msg

when hasChronos:
  suite "systemRootPem (chronos)":
    test "SSL_CERT_FILE alone is read, named in the source":
      let file = CertDir / "ca.crt"
      withCertEnv(file, CertDir):
        let roots = systemRootPem()
        check roots.pem == readFile(file)
        check roots.source == "SSL_CERT_FILE \"" & file & "\""

    test "SSL_CERT_DIR reads only OpenSSL's hashed names, in every directory":
      let a = createTempDir("pg_cert_dir_", "")
      let b = createTempDir("pg_cert_dir_", "")
      try:
        writeFile(a / "0123abcd.0", "a0")
        writeFile(a / "0123abcd.1", "a1")
        writeFile(a / "0123abcd.r0", "crl")
        writeFile(a / "89ABCDEF.0", "upper")
        writeFile(a / "bundle.pem", "bundle")
        writeFile(b / "ffffffff.0", "b0")
        let dirs = a & PathSep & b
        withCertEnv("", dirs):
          let roots = systemRootPem()
          check roots.pem == "a0\na1\nb0\n"
          check roots.source == "SSL_CERT_DIR \"" & dirs & "\""
        withCertEnv("", a / "missing"):
          var msg = ""
          try:
            discard systemRootPem()
          except PgConfigError as e:
            msg = e.msg
          check msg == "no certificates found in SSL_CERT_DIR \"" & a / "missing" & "\""
      finally:
        removeDir(a)
        removeDir(b)

    test "a hashed file with broken PEM is left out, the rest still trusted":
      let dir = createTempDir("pg_cert_dir_", "")
      try:
        let ca = readCert("ca.crt")
        writeFile(dir / "00000000.0", ca[0 ..< ca.len div 2]) # cut off mid-body
        writeFile(dir / "11111111.0", ca)
        withCertEnv("", dir):
          let roots = systemRootPem()
          check roots.pem == ca & "\n"
          check parseTrustAnchors(roots.pem, roots.source).backing.len > 0
      finally:
        removeDir(dir)

    when defined(linux) or defined(macosx):
      test "without either variable the OS bundle is found and parses":
        withCertEnv("", ""):
          let roots = systemRootPem()
          check roots.pem.len > 0
          check parseTrustAnchors(roots.pem, roots.source).backing.len > 0
