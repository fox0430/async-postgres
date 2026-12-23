## Connection lifecycle: auth, single/multi-host connect, and close.
##
## Internal module: not part of the public API. Import the `pg_connection` hub instead.

import std/[options, random, sequtils, strutils, sysrand]

import ../[async_backend, pg_errors, pg_protocol, pg_auth]
from ../pg_bytes import readString
import pkg/nimcrypto/utils as ncutils
import types, buffer_io, ssl, simple_query, dsn, conf_files

when hasChronos:
  when defined(posix):
    import std/posix
  elif defined(windows):
    from std/winlean import nil
elif hasAsyncDispatch:
  import std/asyncnet

type AuthStep = enum
  ## The last authentication request accepted, recorded before the client
  ## answers it. Each value names the position for a refusal message.
  asNone = "before any authentication request"
  asCleartextSent = "after a cleartext password request"
  asMd5Sent = "after an MD5 password request"
  asScramStarted = "after AuthenticationSASL"
  asScramContinued = "after AuthenticationSASLContinue"
    ## the expected server signature is computed only once the client-final
    ## is built
  asScramVerified = "after AuthenticationSASLFinal"
    ## the server proved it knows the password

# Error message helpers

proc startupError(
    fields: seq[ErrorField], providedCredentials: bool, passFileNote = "", hint = ""
): ref PgConnectionError =
  ## The server refused the session; keep its fields so callers can tell a
  ## bad password from a server that is still starting up. A refused password
  ## also says what the password file had to do with it, as libpq does.
  var msg = formatError(fields)
  if passFileNote.len > 0 and getErrorField(fields, 'C') == SqlStateInvalidPassword:
    msg.add("\n" & passFileNote)
  if hint.len > 0:
    msg.add("\n" & hint) # own line: not part of the server's HINT/DETAIL
  newStartupError(msg, newPgQueryError(fields), providedCredentials)

proc foldFailures(
    msg: string, attempts: seq[ref CatchableError], perHost = false
): ref PgConnectionError =
  ## One error summing up ``attempts`` (the last one as ``parent``): a
  ## ``PgSecurityError`` when every attempt was. ``perHost``: they are
  ## ``connect``'s hosts.
  let parent =
    if attempts.len > 0:
      attempts[^1]
    else:
      nil
  if attempts.len > 0 and attempts.allIt(it of PgSecurityError):
    result = (ref PgSecurityError)(msg: msg, parent: parent, attempts: attempts)
  else:
    result = (ref PgConnectionError)(msg: msg, parent: parent, attempts: attempts)
  result.setPerHost(perHost)

const PreV3MaxErrLen = 30000 # libpq's MAX_ERRLEN

proc readPreV3Error(conn: PgConnection): Future[string] {.async.} =
  ## The pre-3.0 error text, read up to its NUL (or the server's close), at
  ## most ``PreV3MaxErrLen`` bytes.
  # Offsets are relative to the text start: fillRecvBuf compacts the buffer.
  template start(): int =
    conn.recvBufStart + 1

  var scanned = 0 # text bytes already searched for the NUL
  while true:
    let avail = min(conn.recvBufLen() - 1, PreV3MaxErrLen)
    let i = conn.recvBuf.toOpenArray(start + scanned, start + avail - 1).find(0'u8)
    if i >= 0:
      return readString(conn.recvBuf, start, scanned + i)
    scanned = avail
    if avail == PreV3MaxErrLen:
      break
    try:
      await conn.fillRecvBuf()
    except PgConnectionError:
      break # the postmaster closes right after the text
  return readString(conn.recvBuf, start, scanned)

proc checkPreV3Error(conn: PgConnection) {.async.} =
  ## Raise the first reply if it is a pre-3.0 error ('E' + NUL-terminated
  ## text): as in libpq, a length below 8 or above MAX_ERRLEN marks the old
  ## format.
  # Only the first reply: past it, a long v3 ErrorResponse keeps its fields.
  # Every v3 message has these 5 bytes: an 'E' the server closes short of them
  # can only be a pre-3.0 text.
  while conn.recvBufLen() < 5:
    try:
      await conn.fillRecvBuf()
    except PgConnectionError as e:
      if conn.recvBufLen() == 0 or conn.recvBuf[conn.recvBufStart] != byte('E'):
        raise e
      break
  let start = conn.recvBufStart
  if conn.recvBuf[start] != byte('E') or (
    conn.recvBufLen() >= 5 and
    decodeInt32(conn.recvBuf, start + 1) in 8 .. PreV3MaxErrLen
  ):
    return
  var text = await conn.readPreV3Error()
  text.stripLineEnd() # the postmaster ends it with '\n'
  # A failed fork clears with load; any other text is a pre-3.0 or non-PG peer.
  let forkFailed = text.startsWith(ForkFailureText)
  if text.len == 0:
    text = "server rejected the connection during startup"
  if forkFailed:
    raise newException(PgUnavailableError, text)
  raise newException(PgConnectionError, text)

# Protocol version negotiation

const SqlStateFeatureNotSupported = "0A000"

const GreaseVersion = (3'i32 shl 16) or 9999'i32
  ## Reserved by PostgreSQL to test version negotiation; never a real offer.

proc versionText(v: int32): string =
  $(v shr 16) & "." & $(v and 0xFFFF)

proc acceptNegotiation(
    msg: BackendMessage, requested, minVersion: PgProtocolVersion
): PgProtocolVersion =
  ## The version a ``NegotiateProtocolVersion`` reply settles on, checked as
  ## libpq checks it (``pqGetNegotiateProtocolVersion3``).
  let v = msg.negotiatedVersion
  template bad(text: string) =
    raise newException(PgProtocolError, text)

  if v == GreaseVersion:
    bad "server requested \"grease\" protocol version 3.9999"
  if v > requested.wireVersion:
    bad "server requested downgrade to a higher-numbered version"
  if v < pv30.wireVersion:
    bad "server requested downgrade to pre-3.0 protocol version"
  if v == ((3'i32 shl 16) or 1'i32):
    bad "server requested downgrade to non-existent 3.1 protocol version"
  if v == requested.wireVersion and msg.unrecognizedOptions.len == 0:
    bad "server negotiated but asks for no changes"
  var found = false
  for pv in PgProtocolVersion:
    if pv.wireVersion == v:
      result = pv
      found = true
  if not found:
    bad "server requested unknown protocol version " & versionText(v)
  if result < minVersion:
    raise newException(
      PgSecurityError,
      "server only supports protocol version " & $result &
        ", but min_protocol_version was set to " & $minVersion,
    )
  if msg.unrecognizedOptions.len > 0:
    # This client sends no `_pq_.` options (validateConnConfig rejects them).
    bad "server reported an unsupported parameter that was not requested"

proc versionHint(config: ConnConfig): string =
  ## Appended to a startup failure that may be a peer choking on the version.
  result =
    "protocol " & $config.maxProtocolVersion &
    " was requested; a server or pooler that predates protocol negotiation may reject it"
  if config.minProtocolVersion == pv30:
    result.add " (max_protocol_version=3.0, or maxProtocolVersion = pv30)"

proc withVersionHint(
    e: ref PgConnectionError, config: ConnConfig
): ref PgConnectionError =
  ## A transport failure with the hint, same class so ``retryAdvice`` holds.
  # A new error, not `e.msg.add`: asyncdispatch cuts a message at its first
  # traceback when re-raised.
  # A subclass names its own cause; rebuilding it as the base would lose that.
  if e of PgProtocolError or e of PgSecurityError or e of PgTimeoutError:
    return e
  let msg = oneLine(e.msg) & "; " & versionHint(config)
  if e of PgUnavailableError:
    (ref PgUnavailableError)(
      msg: msg, parent: e, serverError: e.serverError, attempts: e.attempts
    )
  else:
    (ref PgConnectionError)(
      msg: msg, parent: e, serverError: e.serverError, attempts: e.attempts
    )

# Authentication policy helpers

func saslAuthMethod(mech: string): Option[AuthMethod] =
  ## The require_auth method a SASL mechanism name maps to.
  case mech
  of "SCRAM-SHA-256":
    some(amScramSha256)
  of "SCRAM-SHA-256-PLUS":
    some(amScramSha256Plus)
  else:
    none(AuthMethod)

func permits(allowed: set[AuthMethod], authMethod: AuthMethod): bool =
  ## Whether require_auth ``allowed`` admits ``authMethod``: libpq's
  ## scram-sha-256 covers SCRAM-SHA-256-PLUS too.
  allowed.len == 0 or authMethod in allowed or
    (authMethod == amScramSha256Plus and amScramSha256 in allowed)

func dsnName(authMethod: AuthMethod): string =
  ## libpq `require_auth=` spelling of `authMethod` for error messages.
  case authMethod
  of amNone: "none"
  of amPassword: "password"
  of amMd5: "md5"
  of amScramSha256: "scram-sha-256"
  of amScramSha256Plus: "scram-sha-256-plus"

func dsnList(allowed: set[AuthMethod]): string =
  ## `allowed` as a `require_auth=` value.
  for authMethod in allowed:
    if result.len > 0:
      result.add(',')
    result.add(authMethod.dsnName)

proc enforceAuthAllowed(
    authMethod: AuthMethod, allowed: set[AuthMethod], offered: string = ""
) {.raises: [PgSecurityError].} =
  if not allowed.permits(authMethod):
    var msg =
      "server requested auth method '" & authMethod.dsnName &
      "' refused by require_auth (allowed: " & allowed.dsnList & ")"
    if offered.len > 0:
      msg.add(" (server offered: ")
      msg.add(offered)
      msg.add(")")
    raise newException(PgSecurityError, msg)

proc refuseOutOfOrder(
    kind: BackendMessageKind, step: AuthStep, threat: string
) {.noreturn, raises: [PgSecurityError].} =
  # Drop the "bmk" prefix to get the protocol message name.
  raise newException(
    PgSecurityError,
    "server sent " & substr($kind, 3) & " out of order, " & $step & " (possible " &
      threat & " or MITM)",
  )

proc advanceAuth(
    msg: BackendMessage,
    step: var AuthStep,
    scramState: var ScramState,
    config: ConnConfig,
) {.raises: [PgSecurityError].} =
  ## Refuse an authentication message ``config`` does not allow at this point
  ## of the exchange, as libpq's ``check_expected_areq`` does, and record the
  ## step it takes. SASLFinal is verified here so ``asScramVerified`` is only
  ## ever set together with a matching server signature.
  case msg.kind
  of bmkAuthenticationOk:
    if step == asNone:
      enforceAuthAllowed(amNone, config.requireAuth)
    # SCRAM authenticates both ways: skipping SASLFinal would accept a server
    # that never proved it knows the password.
    if step in {asScramStarted, asScramContinued}:
      raise newException(
        PgSecurityError,
        "server sent AuthenticationOk before completing SCRAM server " &
          "signature verification (possible downgrade or MITM)",
      )
    # The gs2 header is what the server's signature covered.
    if config.channelBinding == cbRequire and
        not (step == asScramVerified and scramState.channelBound):
      raise newException(
        PgSecurityError,
        "channel binding is required, but server authenticated client " &
          "without channel binding",
      )
  of bmkAuthenticationCleartextPassword, bmkAuthenticationMD5Password:
    let (authMethod, next) =
      if msg.kind == bmkAuthenticationMD5Password:
        (amMd5, asMd5Sent)
      else:
        (amPassword, asCleartextSent)
    enforceAuthAllowed(authMethod, config.requireAuth)
    # Refused before the password leaves: only SCRAM-SHA-256-PLUS binds.
    if config.channelBinding == cbRequire:
      raise newException(
        PgSecurityError,
        "channel binding is required, but server requested auth method '" &
          authMethod.dsnName & "'",
      )
    # A repeat of the same request is answered, as libpq does: PAM sends one
    # per prompt. Switching method, e.g. MD5 to cleartext, is a downgrade.
    if step notin {asNone, next}:
      refuseOutOfOrder(msg.kind, step, "downgrade")
    step = next
  of bmkAuthenticationSASL:
    case step
    of asNone:
      discard
    of asCleartextSent, asMd5Sent:
      refuseOutOfOrder(msg.kind, step, "downgrade")
    of asScramStarted, asScramContinued, asScramVerified:
      refuseOutOfOrder(msg.kind, step, "protocol violation")
    step = asScramStarted
  of bmkAuthenticationSASLContinue, bmkAuthenticationSASLFinal:
    # Only Started -> Continue -> Final is valid. A Final before Continue
    # would be checked against an expected signature never computed.
    let expected =
      if msg.kind == bmkAuthenticationSASLContinue: asScramStarted else: asScramContinued
    if step != expected:
      refuseOutOfOrder(msg.kind, step, "protocol violation")
    if msg.kind == bmkAuthenticationSASLContinue:
      step = asScramContinued
    else:
      if not scramVerifyServerFinal(msg.saslFinalData, scramState):
        raise
          newException(PgSecurityError, "SCRAM server signature verification failed")
      step = asScramVerified
  else:
    discard

proc filterSaslByRequireAuth*(
    mechs: seq[string], allowed: set[AuthMethod]
): seq[string] =
  ## Filter a server-offered SASL mechanism list by the client's
  ## `requireAuth` policy. An empty `allowed` set performs no filtering
  ## (matching libpq semantics when `require_auth` is unset).
  if allowed.len == 0:
    return mechs
  for m in mechs:
    let authMethod = saslAuthMethod(m)
    if authMethod.isSome and allowed.permits(authMethod.get):
      result.add(m)

proc plusOnlyError(offered: seq[string], why: string): ref PgConnectionError =
  ## SCRAM-SHA-256-PLUS is all that is left but unusable (``why``, a clause): a
  ## refusal when require_auth dropped SCRAM-SHA-256 from ``offered``.
  if "SCRAM-SHA-256" in offered:
    result = newException(
      PgSecurityError, "require_auth allows only SCRAM-SHA-256-PLUS, but " & why
    )
  else:
    result = newException(
      PgConnectionError, "server only offered SCRAM-SHA-256-PLUS, but " & why
    )

proc selectScramMechanism*(
    sslEnabled: bool,
    serverCertDer: openArray[byte],
    saslMechanisms: seq[string],
    mode: ChannelBindingMode,
    allowed: set[AuthMethod] = {},
    certMissing = ServerCertUnavailable,
): tuple[
  mechanism: string,
  cbType: string,
  cbData: seq[byte],
  cbSupportedButUnused: bool,
  cbLost: bool,
] =
  ## Pick SCRAM mechanism/binding from the server's offer narrowed to
  ## ``allowed`` (raises if ``mode`` or ``allowed`` unsatisfied;
  ## ``cbSupportedButUnused`` → ``y,,`` else ``n,,``). ``cbLost``: ``cbPrefer``
  ## passed over an offered -PLUS for lack of a server certificate, which
  ## ``certMissing`` explains.
  if mode == cbRequire and not sslEnabled:
    raise newException(
      PgSecurityError, "channel binding is required, but SSL is not in use"
    )
  let offeredPlus = "SCRAM-SHA-256-PLUS" in saslMechanisms
  if offeredPlus and not sslEnabled:
    # A server offers -PLUS only over TLS, so TLS was stripped on the way
    # (libpq refuses this too).
    raise newException(
      PgSecurityError,
      "server offered SCRAM-SHA-256-PLUS authentication over a non-SSL connection",
    )
  let mechs = filterSaslByRequireAuth(saslMechanisms, allowed)
  # Mechanisms this client lacks are unsupported below, not refused, unless
  # require_auth rules out SCRAM altogether.
  if allowed.len > 0 and mechs.len == 0 and (
    not allowed.permits(amScramSha256Plus) or
    saslMechanisms.anyIt(saslAuthMethod(it).isSome)
  ):
    raise newException(
      PgSecurityError,
      "server offered SASL mechanisms " & $saslMechanisms &
        ", all refused by require_auth (allowed: " & allowed.dsnList & ")",
    )
  let hasPlus = "SCRAM-SHA-256-PLUS" in mechs
  let hasScram = "SCRAM-SHA-256" in mechs
  case mode
  of cbRequire:
    if not hasPlus:
      raise newException(
        PgSecurityError,
        "channel binding is required, but server did not offer SCRAM-SHA-256-PLUS",
      )
    if serverCertDer.len == 0:
      raise
        newException(PgSecurityError, "channel binding is required, but " & certMissing)
    result.mechanism = "SCRAM-SHA-256-PLUS"
    result.cbType = "tls-server-end-point"
    result.cbData = computeTlsServerEndpoint(serverCertDer)
  of cbPrefer:
    if hasPlus and sslEnabled and serverCertDer.len > 0:
      result.mechanism = "SCRAM-SHA-256-PLUS"
      result.cbType = "tls-server-end-point"
      result.cbData = computeTlsServerEndpoint(serverCertDer)
    elif hasScram:
      result.mechanism = "SCRAM-SHA-256"
      result.cbLost = hasPlus
      # "y,," lets the server detect a MITM that stripped -PLUS; if it did
      # offer -PLUS and we just couldn't use it, "y,," would make it abort.
      result.cbSupportedButUnused = sslEnabled and not offeredPlus
    elif hasPlus:
      raise plusOnlyError(saslMechanisms, certMissing)
    else:
      raise newException(
        PgConnectionError,
        "server doesn't support SCRAM-SHA-256 or SCRAM-SHA-256-PLUS (offered: " &
          $saslMechanisms & ")",
      )
  of cbDisable:
    if hasScram:
      result.mechanism = "SCRAM-SHA-256"
    elif hasPlus:
      raise plusOnlyError(saslMechanisms, "channel binding is disabled")
    else:
      raise newException(
        PgConnectionError,
        "server doesn't support SCRAM-SHA-256 (offered: " & $saslMechanisms & ")",
      )

proc validateSecurityConfig(
    config: ConnConfig, overTcp: bool
) {.raises: [PgConfigError].} =
  ## Reject security settings no server can satisfy, before any dial. A
  ## requirement only the server's answer can fail stays a per-host
  ## ``PgSecurityError``. ``overTcp`` as in ``validateTlsConfig``.
  validateTlsConfig(config, overTcp)
  if config.sslMode == sslDisable and config.requireAuth == {amScramSha256Plus}:
    raise newException(
      PgConfigError,
      "require_auth allows only SCRAM-SHA-256-PLUS, which needs TLS, but " &
        "sslmode=disable never negotiates it",
    )
  case config.channelBinding
  of cbRequire:
    if config.sslMode == sslDisable:
      raise newException(
        PgConfigError,
        "channel_binding=require needs TLS, but sslmode=disable never negotiates it",
      )
    if not config.requireAuth.permits(amScramSha256Plus):
      raise newException(
        PgConfigError,
        "channel_binding=require needs SCRAM-SHA-256-PLUS, but require_auth " &
          config.requireAuth.dsnList & " does not allow it",
      )
  of cbDisable:
    if config.requireAuth == {amScramSha256Plus}:
      raise newException(
        PgConfigError,
        "require_auth allows only SCRAM-SHA-256-PLUS, but channel_binding=disable " &
          "never uses it",
      )
  of cbPrefer:
    discard

# Single-host bootstrap

proc hostConfig(config: ConnConfig, entry: HostEntry, validated = false): ConnConfig =
  ## ``config`` for dialing ``entry``, checked before any lookup or dial.
  ## ``validated``: ``connect`` already checked what every host shares.
  # Local mutable copy: ``validateConnConfig`` may normalize ``connectTimeout``.
  result = config

  # Validation below checks the scalars, but the caller dials ``entry``; a bare
  # config plus an explicit entry would otherwise trip the empty-host guard.
  # With a ``hosts`` list the scalars are re-derived there instead.
  if result.hosts.len == 0:
    result.host = entry.host
    result.hostaddr = entry.hostaddr
    result.port = entry.port

  # Re-check numeric / hostaddr / mTLS pairing here as well: `connect` validates
  # them in `wrapped`, but `connectToHost` is public and a direct caller would
  # otherwise bypass the parsers (port wrap, keepalive ``cint`` RangeDefect,
  # negative timeout footgun) or have certs silently dropped by a successful
  # sslAllow plaintext attempt.
  if not validated:
    # The TLS minimum and the CRL settings are checked against `entry` below.
    validateConnSettings(result)
    validateClientCertConfig(result)
    validateRootCertConfig(result)
    # The sslAllow plaintext leg skips `negotiateSSL`: a direct/weak-sslmode
    # conflict has to fail here, before any dial.
    validateDirectSslCompatible(result)
  validateSecurityConfig(result, overTcp = not isUnixSocket(entry.dialAddr))
  when hasTls:
    if not isUnixSocket(entry.dialAddr):
      # Before the dial; `negotiateSSL` repeats it for direct callers.
      validateVerifyFullHost(result, entry.effectiveHost)
      if result.tlsFirst(overTcp = true):
        checkSslMinProtocolSupported(result)
        checkSslCrlSupported(result)
        checkCrlFunctionsPresent(result)
        checkCertCallbackPresent(result)
        checkTlsVersionBoundsSupported(result)

  if entry.hostaddr.len > 0 and entry.hostaddr[0] == '/':
    # `hostaddr` is a numeric IP (libpq forces TCP/IP whenever it is
    # non-empty). A '/' value would otherwise select AF_UNIX via `dialAddr`
    # and skip TLS entirely. Unix sockets stay available via `host`.
    # Checked here (not just in `buildHosts`) so a directly constructed
    # `HostEntry`/`ConnConfig` cannot bypass the DSN parsers.
    raise newException(
      PgConfigError,
      "Invalid hostaddr: must be a numeric IP address, not a Unix socket path (use host for Unix sockets): " &
        entry.hostaddr,
    )
  if result.sslCertRequired and isUnixSocket(entry.dialAddr):
    const msg =
      "sslcertmode=require: a Unix-socket connection has no TLS to send the client certificate over"
    if result.onlyUnixSockets:
      raise newException(PgConfigError, msg)
    # Per host, not a config fault: another entry is TCP.
    raise newException(PgSecurityError, msg)

type AllowLeg = enum
  ## Which leg of sslmode=allow's plaintext-then-TLS sequence a call runs.
  ## The plaintext leg keeps sslmode=allow, so only this value marks it.
  alNone ## Not inside the sequence: the allow branch may run.
  alPlaintext ## The plaintext leg: TLS negotiation is skipped for it.
  alTls ## The TLS leg.

type AuthCreds = object
  ## What one host is authenticated with. Passed apart from ``ConnConfig``,
  ## which the connection keeps: a provider's password must not end up there.
  user, password: string
  provided: bool ## From ``credentialsProvider``.
  passFileNote: string ## What the password file did (`PassFileLookup.note`).

proc passFileHost(config: ConnConfig, entry: HostEntry): string =
  ## `entry`'s host as the password file names it: libpq's key, except that
  ## every Unix socket directory is ``localhost``, not only a compiled-in one.
  if config.hostDefaulted and entry.host == DefaultHost and entry.hostaddr.len == 0:
    return "localhost" # libpq dials its default socket here
  let host = entry.displayHost
  if isUnixSocket(host): "localhost" else: host

proc fixedCredentials(config: ConnConfig, entry: HostEntry): AuthCreds =
  ## The fixed ``user`` and ``password``, or the password file's for `entry`.
  result = AuthCreds(user: config.user, password: config.password)
  if result.password.len == 0 and config.passFile.len > 0:
    let database =
      if config.isPhysicalReplication:
        # As walreceiver, whatever the database: the server ignores it there,
        # and it may be PGDATABASE's, meant for other connections.
        "replication"
      elif config.database.len > 0:
        config.database
      else:
        config.user # the server's default
    let got = lookupPassFile(
      config.passFile, passFileHost(config, entry), $entry.port, database, config.user
    )
    result.password = got.password
    result.passFileNote = got.note

proc provideCredentials(
    config: ConnConfig, entry: HostEntry
): Future[AuthCreds] {.async.} =
  ## ``credentialsProvider``'s credentials for ``entry``. A failure is a
  ## ``PgConnectionError``, never a config fault, whatever the provider raised:
  ## a ``CancelledError`` passes through only when this call was cancelled.
  var got: ConnCredentials
  var cancelledHere = false
  try:
    let pending =
      config.credentialsProvider(CredentialsRequest(host: entry, user: config.user))
    when hasChronos:
      # `race` keeps our cancellation off `pending`, telling it apart from a
      # `CancelledError` the provider raised on its own.
      try:
        discard await race(FutureBase(pending))
      except CancelledError as e:
        cancelledHere = true
        await cancelAndWaitPumped(pending)
        raise e
    got = await pending
  except CatchableError as e:
    if cancelledHere:
      raise e
    raise newException(
      PgConnectionError, "credentialsProvider failed: " & oneLine(e.msg), e
    )
  if got.password.len == 0:
    # libpq never sends an empty password either; the server would answer 28P01.
    raise
      newException(PgConnectionError, "credentialsProvider returned an empty password")
  # Here, not where they are encoded: that would raise `PgTypeError`.
  if got.user.find('\0') >= 0 or got.password.find('\0') >= 0:
    raise newException(PgConnectionError, "credentialsProvider returned a zero byte")
  return AuthCreds(
    user: if got.user.len > 0: got.user else: config.user,
    password: got.password,
    provided: true,
  )

proc hostCredentials(
    config: ConnConfig, entry: HostEntry
): Future[AuthCreds] {.async.} =
  ## What ``entry`` is authenticated with: the fixed ``user`` and ``password``
  ## (the password file's when ``password`` is empty), or
  ## ``credentialsProvider``'s within a ``connectTimeout`` of its own.
  if config.credentialsProvider == nil:
    return fixedCredentials(config, entry)
  if config.connectTimeout == default(Duration):
    return await provideCredentials(config, entry)
  try:
    # Nothing to release if the call outlives the timeout: no dial yet.
    return await provideCredentials(config, entry).wait(
      normalizeTimeout(config.connectTimeout)
    )
  except AsyncTimeoutError as e:
    # Still an `AsyncTimeoutError`, as a dial's is, but not a bare "Timeout".
    raise newException(AsyncTimeoutError, "credentialsProvider timed out", e)

proc connectToHostImpl(
    config: ConnConfig,
    entry: HostEntry,
    allowLeg: AllowLeg,
    targets: seq[DialTarget],
    creds: AuthCreds,
    reached: ref bool = nil,
    checked = false,
): Future[PgConnection] {.async.} =
  ## ``connectToHost``; ``allowLeg`` which sslmode=allow leg this call is,
  ## ``targets`` what to dial (empty: what ``entry`` resolves to), ``creds``
  ## what to authenticate with. Sets ``reached`` once a dial succeeds.
  ## ``checked``: ``config`` is already ``hostConfig``'s.
  let config =
    if checked:
      config
    else:
      hostConfig(config, entry)

  # Once, for both sslmode=allow legs to dial.
  var toDial = targets
  if toDial.len == 0:
    toDial = await resolveTargets(entry.dialAddr, entry.port)

  # Without TLS there is no second leg: `negotiateSSL` leaves allow plaintext.
  if hasTls and config.sslMode == sslAllow and allowLeg == alNone:
    if isUnixSocket(entry.dialAddr):
      # libpq never sends SSLRequest over AF_UNIX, so allow has no TLS leg
      # there: one plaintext attempt, its error returned as-is (not folded
      # with a second, identical one).
      return await connectToHostImpl(
        config, entry, alPlaintext, toDial, creds, reached, true
      )
    if config.authNeedsTls:
      return await connectToHostImpl(config, entry, alTls, toDial, creds, reached, true)
    # sslAllow: try plaintext first, then fall back to SSL (libpq semantics).
    # WARNING: This is vulnerable to MITM downgrade attacks. A network
    # attacker can force the first attempt to fail and then intercept
    # the SSL connection. Use sslRequire or stronger if security is needed.
    var plainErr: ref CatchableError
    try:
      return await connectToHostImpl(
        config, entry, alPlaintext, toDial, creds, reached, true
      )
    except CancelledError as e:
      raise e
    except CatchableError as e:
      plainErr = e
    let plainErrMsg = oneLine(plainErr.msg)

    # A TLS range this client cannot negotiate rules out the TLS leg, not the
    # config: plaintext may work later, so its failure alone is the verdict.
    try:
      checkSslMinProtocolSupported(config)
      checkTlsVersionBoundsSupported(config)
    except PgConfigError as e:
      raise foldFailures(
        "sslmode=allow: plaintext attempt failed (" & plainErrMsg &
          ") and SSL was not tried (" & oneLine(e.msg) & ")",
        @[plainErr],
      )

    # Still allow, not require: an 'N' here is no refusal of required TLS.
    try:
      return await connectToHostImpl(config, entry, alTls, toDial, creds, reached, true)
    except CancelledError as e:
      raise e
    except PgConfigError as e:
      # A cert or key that will not load is the shared config's fault, never
      # hidden behind the plaintext leg's outcome.
      raise e
    except CatchableError as e:
      # A server still starting up refuses plaintext, then 'N' fails the SSL
      # leg: either leg failing transiently keeps the pair retryable.
      raise foldFailures(
        "sslmode=allow: plaintext attempt failed (" & plainErrMsg &
          ") and SSL fallback failed (" & oneLine(e.msg) & ")",
        @[plainErr, e],
      )

  let hostAddr = entry.dialAddr
  let hostPort = entry.port
  let isUnix = isUnixSocket(hostAddr)
  # Here, not only in `getHosts`: `connectToHost` callers bypass it.
  let sslHost = entry.effectiveHost

  var conn: PgConnection

  let dialed = await dialTargets(toDial, dialUserTimeout(config))
  if reached != nil:
    reached[] = true
  try:
    configureDialed(dialed, config)
  except CatchableError as e:
    when hasChronos:
      try:
        await noCancel dialed.stream.closeWait()
      except CatchableError:
        discard
    else:
      dialed.stream.close()
    raise newException(PgConnectionError, e.msg, e)
  conn = newPgConnection(hostAddr, hostPort, config)
  conn.attachTransport(dialed.stream, dialed.target, sslHost)

  var scramState: ScramState
  try:
    checkPeer(dialed, config)
    # SSL negotiation (before StartupMessage). Unix sockets skip it (libpq 17
    # parity: sslnegotiation is ignored for AF_UNIX), and allow's plaintext leg
    # (allowLeg) too. Certificate verification must use the host *name*, never
    # the dialed hostaddr, and must be per-entry: with multi-host failover
    # config.host only reflects the first entry.
    if isUnix and config.explicitClientCert:
      # Unix sockets skip TLS regardless of sslmode, so a configured client
      # cert is silently dropped — warn like the sslPrefer 'N' fallback path.
      warnStderr "pg_connection: client certificate will NOT be sent over Unix-socket connection (TLS is skipped for AF_UNIX)"
    if config.sslMode != sslDisable and not isUnix and allowLeg != alPlaintext:
      await negotiateSSL(conn, config, sslHost)

    when hasChronos:
      # If SSL was not established, create plain streams
      conn.initPlainStreams()

    # Send StartupMessage
    # Decoders assume UTF8 and the ISO DateStyle; checkPinnedParamStatus closes
    # on a later change. Startup values, unlike a SET, are what RESET restores.
    var startupParams = @[("client_encoding", "UTF8")]
    var dateStyle = ""
    var timeZone = none(string)
    var optionsZone = none(string)
    for p in config.extraParams:
      if isGucName(p[0], "DateStyle"):
        dateStyle = p[1]
      elif isGucName(p[0], "TimeZone"):
        timeZone = some(p[1])
      elif not isGucName(p[0], "client_encoding"):
        startupParams.add(p)
        if p[0] == "options":
          optionsZone = optionsTimeZone(p[1])
    startupParams.add(("DateStyle", startupDateStyle(dateStyle)))
    # DateTime params are zoneless timestamps of the UTC wall clock, which a
    # timestamptz target reads in the session TimeZone. Ours would override a
    # -c switch; "DEFAULT" sends none, as libpq does for PGTZ. From here
    # `timeZone` is the value sent.
    var zoneDefault = false
    if timeZone.isSome and cmpIgnoreCase(timeZone.get, "DEFAULT") == 0:
      zoneDefault = true
      timeZone = none(string)
    elif timeZone.isNone and optionsZone.isNone:
      timeZone = some("UTC")
    if timeZone.isSome:
      startupParams.add(("TimeZone", timeZone.get))
    if config.applicationName.len > 0:
      startupParams.add(("application_name", config.applicationName))
    await conn.sendMsg(
      encodeStartup(
        creds.user, config.database, startupParams, config.maxProtocolVersion
      )
    )
    conn.noteProtocolVersion(config.maxProtocolVersion)
    conn.markState(csAuthentication)
    let hintable = config.maxProtocolVersion > pv30
    try:
      await conn.checkPreV3Error()
    except PgConnectionError as e:
      # Closed without a byte: what pgcat and Odyssey 1.5 do to 3.2.
      if hintable and conn.recvBufLen() == 0:
        raise e.withVersionHint(config)
      raise e

    # Authentication loop
    var authStep = asNone
    # Reported only once startup completes, so a failed attempt stays quiet.
    var cbLost = false
    var negotiated = false
    var answered = false # any auth request or 'v': the version got past the peer

    block authLoop:
      while true:
        while (let opt = conn.nextMessage(); opt.isSome):
          let msg = opt.get
          if msg.kind in bmkAuthenticationOk .. bmkAuthenticationSASLFinal:
            advanceAuth(msg, authStep, scramState, config)
          let firstReply = not answered
          if msg.kind != bmkErrorResponse:
            answered = true
          case msg.kind
          of bmkNegotiateProtocolVersion:
            if negotiated:
              raise newException(
                PgProtocolError, "received duplicate protocol negotiation message"
              )
            negotiated = true
            conn.noteProtocolVersion(
              acceptNegotiation(
                msg, config.maxProtocolVersion, config.minProtocolVersion
              )
            )
          of bmkAuthenticationOk:
            break authLoop
          # The advisory hooks fire only for a request the client answers.
          of bmkAuthenticationCleartextPassword:
            if not conn.sslEnabled:
              fireInsecureAuth(conn, amPassword)
            var pwMsg = encodePassword(creds.password)
            try:
              await conn.sendMsg(pwMsg)
            finally:
              ncutils.burnMem(pwMsg)
          of bmkAuthenticationMD5Password:
            fireDeprecatedAuth(conn, amMd5)
            var hash = md5AuthHash(creds.user, creds.password, msg.md5Salt)
            var hashMsg = encodePassword(hash)
            burnStr(hash)
            try:
              await conn.sendMsg(hashMsg)
            finally:
              ncutils.burnMem(hashMsg)
          of bmkAuthenticationSASL:
            let choice = selectScramMechanism(
              conn.sslEnabled, conn.serverCertDer, msg.saslMechanisms,
              config.channelBinding, config.requireAuth, conn.serverCertMissing,
            )
            cbLost = choice.cbLost
            let chosen = saslAuthMethod(choice.mechanism).get
            # Defensive: selectScramMechanism only picks from the require_auth
            # filtered offer; this guards against a future fallback past it.
            enforceAuthAllowed(chosen, config.requireAuth, $msg.saslMechanisms)
            let clientFirst = scramClientFirstMessage(
              creds.user, scramState, choice.cbType, choice.cbData,
              choice.cbSupportedButUnused,
            )
            await conn.sendMsg(encodeSASLInitialResponse(choice.mechanism, clientFirst))
          of bmkAuthenticationSASLContinue:
            var clientFinal = scramClientFinalMessage(
              creds.password, msg.saslData, scramState,
              config.effectiveMaxScramIterations,
            )
            var saslMsg = encodeSASLResponse(clientFinal)
            ncutils.burnMem(clientFinal)
            try:
              await conn.sendMsg(saslMsg)
            finally:
              ncutils.burnMem(saslMsg)
          of bmkAuthenticationSASLFinal:
            discard # verified by advanceAuth
          of bmkErrorResponse:
            # Old servers (0A000), PgBouncer before 1.23 and CockroachDB before
            # 26.1 (08P01) refuse the version itself.
            let hint =
              if hintable and firstReply and
                  getErrorField(msg.errorFields, 'C') in
                  [SqlStateProtocolViolation, SqlStateFeatureNotSupported]:
                versionHint(config)
              else:
                ""
            raise
              startupError(msg.errorFields, creds.provided, creds.passFileNote, hint)
          else:
            # As libpq: skipping it would wait for an AuthenticationOk that
            # never comes.
            raise newException(
              PgProtocolError,
              "expected authentication request from server, but received '" &
                msg.kind.typeByte & "'",
            )
        await conn.fillRecvBuf()

    # Collect ParameterStatus, BackendKeyData until ReadyForQuery
    block readyLoop:
      while true:
        while (let opt = conn.nextMessage(); opt.isSome):
          let msg = opt.get
          # ParameterStatus is recorded into conn.serverParams centrally by
          # nextMessage, so it is never returned here.
          case msg.kind
          of bmkBackendKeyData:
            # 3.2 may still carry a 4-byte key (libpq accepts it too).
            if conn.protocolVersion == pv30 and msg.backendSecretKey.len != 4:
              raise newException(
                PgProtocolError,
                "BackendKeyData: cancel key of " & $msg.backendSecretKey.len &
                  " bytes under protocol 3.0",
              )
            conn.noteBackendKeyData(msg.backendPid, msg.backendSecretKey)
          of bmkReadyForQuery:
            conn.txStatus = msg.txStatus
            conn.markReady()
            break readyLoop
          of bmkErrorResponse:
            raise startupError(msg.errorFields, creds.provided, creds.passFileNote)
          else:
            # Skipping it would wait for a ReadyForQuery that may never come.
            raise newException(
              PgProtocolError,
              "expected BackendKeyData or ReadyForQuery from server, but received '" &
                msg.kind.typeByte & "'",
            )
        await conn.fillRecvBuf()

    # A proxy may drop the startup value. A SET in its place would not outlive
    # transaction pooling, so fail rather than shift DateTime params. Other
    # zones go unchecked: the server reports e.g. "+09" as "<+09>-09".
    let zone = conn.serverParam("TimeZone")
    # The zone the startup packet actually asks for: a startup value is
    # applied after the ``options`` switches and wins over them.
    let requiredZone = if timeZone.isSome: timeZone else: optionsZone
    if requiredZone.isSome and isUtcZoneName(requiredZone.get) and zone.len > 0 and
        not isUtcZoneName(zone):
      raise newException(
        PgConnectionError,
        "TimeZone is " & zone & ", not UTC; a proxy may have dropped the startup " &
          "value. Set TimeZone=DEFAULT to keep it, or make UTC the server's, " &
          "database's or role's zone",
      )

    if cbLost:
      warnStderr "pg_connection: " & conn.serverCertMissing &
        "; channel_binding=prefer falls back from SCRAM-SHA-256-PLUS to SCRAM-SHA-256"

    conn.createdAt = Moment.now()
    conn.noteConnectTimeZone(followsServer = zoneDefault and optionsZone.isNone)
    return conn
  except CatchableError as e:
    # SASLFinal wipes the expected server signature; an exit before it (e.g.
    # an ErrorResponse for a wrong password) must too. A future abandoned
    # mid-await (asyncdispatch timeout) never resumes to get here.
    scramState.wipeServerSignature()
    if conn.state == csReady:
      # Refused after ReadyForQuery: end the session cleanly, not as an
      # unexpected EOF. Errors are ignored as in closeImpl.
      try:
        await conn.sendMsg(encodeTerminate())
      except CatchableError:
        discard
    await conn.closeTransport()
    raise e

proc connectToHost*(config: ConnConfig, entry: HostEntry): Future[PgConnection] =
  ## Connect to a single host (dial ``hostaddr`` else ``host``; verify via ``host``).
  ## With a ``hostaddr``, a ``"127.0.0.1"`` ``host`` is not verified (see
  ## ``effectiveHost``), so ``sslVerifyFull`` then needs a real name.
  ##
  ## Low-level dial primitive. Unlike ``connect`` it does **not** apply
  ## ``targetSessionAttrs``, ``connectTimeout`` or connect tracing, and it
  ## moves on to the host's next address only when a dial fails.
  ##
  ## On Unix sockets TLS is skipped (libpq parity); if ``sslCert`` is set a
  ## stderr warning is emitted because the client certificate is not sent,
  ## unless ``parseDsn`` took it from libpq's default ``postgresql.crt``.
  ## With ``sslCertRequired`` the call fails instead: ``PgSecurityError``, or
  ## ``PgConfigError`` when ``config`` names only Unix sockets.
  ## A ``credentialsProvider`` is called without a timeout.
  if config.credentialsProvider == nil:
    return
      connectToHostImpl(config, entry, alNone, @[], fixedCredentials(config, entry))
  proc withProvider(): Future[PgConnection] {.async.} =
    # Checked before the provider runs, as `connect` does.
    let checkedConfig = hostConfig(config, entry)
    let creds = await provideCredentials(checkedConfig, entry)
    return
      await connectToHostImpl(checkedConfig, entry, alNone, @[], creds, checked = true)

  withProvider()

# Close

proc closeImpl*(conn: PgConnection, byUser: bool): Future[void] {.async.} =
  ## Close with ownership flag: ``byUser=false`` keeps ``PgConnectionError`` for pool evictions.
  # Set ``closedByUser`` before first suspension so racing ``waitNotification`` sees it.
  if byUser:
    conn.closedByUser = true
  # Stop background listen pump if running
  if conn.listenTask != nil and not conn.listenTask.finished:
    when hasAsyncDispatch:
      # cancelAndWait is a no-op here: signal stop so the reconnect loop bails
      # instead of re-LISTENing into an orphan socket, close the transport to
      # break its recv, then await the pump. A pump inside connect() cannot be
      # cancelled, so the wait is bounded and it is orphaned on timeout; the
      # stop flag stays set to disarm reconnectInPlace's graft.
      conn.requestListenStop()
      let pump = conn.listenTask
      await conn.closeTransport()
      var pumpStopped = false
      try:
        await pump.wait(milliseconds(listenReconnectStopWaitMs))
        pumpStopped = true
      except AsyncTimeoutError:
        discard
      except CatchableError:
        pumpStopped = true
      if pumpStopped:
        conn.clearListenStop()
    else:
      await cancelAndWaitPumped(conn.listenTask)
  conn.clearListenTask()
  # Only send Terminate if we haven't already detected the connection is dead.
  # A scope retired on cancel left the wire settled; without Terminate the
  # server logs an unexpected EOF for its open transaction.
  if (conn.state != csClosed or conn.retiredInScope) and conn.isConnected():
    try:
      await conn.sendMsg(encodeTerminate())
    except CatchableError:
      discard
  conn.markClosed()
  conn.resetWireState()
  conn.clearSessionLocks()
  conn.failNotifyWaiter() # `closedByUser` maps it to PgStateError
  await conn.closeTransport()

proc close*(conn: PgConnection): Future[void] =
  ## Idempotent close; asyncdispatch may orphan blocking pump until it unwinds. Waiter → ``PgStateError``.
  conn.closeImpl(byUser = true)

# Multi-host connect

proc matchesOrClose(
    conn: PgConnection, attrs: TargetSessionAttrs
): Future[bool] {.async.} =
  ## Probe against ``attrs``; non-match/failure closes ``conn`` (no leak).
  # `byUser = false` throughout: the application never saw a handle for this
  # probe, so discarding it must not stamp `closedByUser`.
  try:
    if await conn.checkSessionAttrs(attrs):
      return true
  except CatchableError as e:
    # A cancelled connection's bare awaits re-raise immediately, so force the
    # teardown to run under chronos; close() swallows its own errors.
    await noCancel conn.closeImpl(byUser = false)
    # Re-raise the captured exception rather than a bare `raise`: if close()
    # suspended, the resumed coroutine has no "current exception" and a bare
    # raise dies with ReraiseDefect ("no exception to reraise").
    raise e
  await conn.closeImpl(byUser = false)
  return false

proc attemptHost(
    config: ConnConfig,
    entry: HostEntry,
    attrs: TargetSessionAttrs,
    target: DialTarget,
    creds: AuthCreds,
    reached: ref bool,
): Future[PgConnection] {.async.} =
  ## Dial ``target`` and verify ``attrs``; nil = wrong role (already closed).
  let conn =
    await connectToHostImpl(config, entry, alNone, @[target], creds, reached, true)
  if attrs == tsaAny or await conn.matchesOrClose(attrs):
    return conn
  return nil

proc attemptHostTimed(
    config: ConnConfig,
    entry: HostEntry,
    attrs: TargetSessionAttrs,
    targets: seq[DialTarget],
    creds: AuthCreds,
): Future[PgConnection] {.async.} =
  ## ``attemptHost`` at each of ``targets`` in turn with ``creds``, each within
  ## its own ``connectTimeout`` (libpq semantics). Only a failed dial or a
  ## timeout moves on: past the dial, the host's one server has answered.
  # The loop is inlined, not a proc per address: an extra future layer delays
  # a pump's cancellation by a tick, which chronos (4.4) may run only at the
  # next I/O or timer event.
  var failures: seq[ref CatchableError]
  var errors: seq[string]
  var timedOut = false
  for target in targets:
    let reached = new(bool)
    try:
      if config.connectTimeout == default(Duration):
        return await attemptHost(config, entry, attrs, target, creds, reached)
      when hasAsyncDispatch:
        # asyncdispatch's wait() cannot cancel the attempt: close a connection
        # it produces after the timeout instead of leaking it.
        let attempt = attemptHost(config, entry, attrs, target, creds, reached)
        return await attempt.wait(
          config.connectTimeout,
          onOrphan = proc(fut: Future[PgConnection]) =
            if fut.completed():
              asyncSpawn (
                proc() {.async.} =
                  try:
                    let orphan = fut.read()
                    if orphan != nil:
                      # Nobody ever held this one: the library dialled it and
                      # the library discards it (see `matchesOrClose`).
                      await orphan.closeImpl(byUser = false)
                  except CatchableError:
                    discard
              )()
          ,
        )
      else:
        return await attemptHost(config, entry, attrs, target, creds, reached).wait(
          normalizeTimeout(config.connectTimeout)
        )
    except CancelledError as e:
      raise e
    except PgConfigError as e:
      raise e
    except CatchableError as e:
      # A server's verdict stands alone: summed with a refused dial before it,
      # a bad password would look transient.
      if targets.len == 1 or (reached[] and not (e of AsyncTimeoutError)):
        raise e
      timedOut = timedOut or e of AsyncTimeoutError
      failures.add(e)
      errors.add(target.shown & ": " & oneLine(e.msg))
  if timedOut:
    # Raw, as `connect` promises for a single host's timeout.
    raise newException(AsyncTimeoutError, errors.join("; "), failures[^1])
  raise foldFailures(errors.join("; "), failures)

proc orderedHosts*(config: ConnConfig): seq[HostEntry] =
  ## Hosts per ``loadBalanceHosts`` (``lbhRandom`` shuffles via ``urandom``; no global state).
  result = config.getHosts()
  if config.loadBalanceHosts == lbhRandom and result.len > 1:
    let bytes =
      try:
        urandom(8)
      except OSError as e:
        raise newException(
          PgConnectionError,
          "Failed to read entropy for load_balance_hosts=random: " & e.msg,
        )
    var seed: uint64
    for b in bytes:
      seed = (seed shl 8) or b
    # initRand expects a signed seed; use a bit-preserving cast so any
    # 64-bit random value is valid, not just values <= int64.high.
    var rng = initRand(cast[int64](seed))
    rng.shuffle(result)

proc connect*(config: ConnConfig): Future[PgConnection] =
  ## Connect with multi-host failover, ``targetSessionAttrs``, ``connectTimeout``
  ## per address a host resolves to and per lookup.
  ## Per-host failures fold into one ``PgConnectionError``; a ``PgConfigError`` escapes the fold.
  ## Unlike libpq, a failed authentication or security check moves on to the next
  ## host; a host's next address is tried only after a failed dial or a timeout.
  ## Its ``attempts`` hold each host's latest failure, a mismatch included
  ## (``serverErrors`` collects their ErrorResponses), its ``parent`` the last
  ## one; a ``PgSecurityError`` when every host was.
  ## A single host's timeout raises ``AsyncTimeoutError`` (not folded).
  # Local mutable copy: ``validateConnConfig`` may normalize ``connectTimeout``.
  var config = config
  proc perform(hosts: seq[HostEntry]): Future[PgConnection] {.async.} =
    # `hosts` is already ordered by the caller (shuffled under lbhRandom), so
    # both the preferStandby two-pass loop and the single-pass loop below share
    # one order.
    # Reject sslnDirect + weak sslmode once — a per-host check would repeat the
    # identical error across the aggregate.
    validateDirectSslCompatible(config)
    # A shared-config fault raised per host (e.g. a PEM that will not load)
    # would repeat on every entry and, folded, look retryable: only
    # `PgConfigError` escapes; per-host outcomes still fail over.
    template reraiseConfigFault(err: ref CatchableError) =
      if err of PgConfigError:
        raise err

    # One line each: asyncdispatch cuts a message at the first traceback in it.
    var errors: seq[string]
    # Each host's latest failure (a preferStandby second pass overwrites the
    # first), so every host that failed is judged by its last attempt.
    var failures = newSeq[ref CatchableError](hosts.len)
    # Each host is checked, resolved and given its credentials once, on first
    # use: the preferStandby passes share the lookup and the credentials.
    # `ready`: all three succeeded.
    var prepared = newSeq[
      tuple[config: ConnConfig, targets: seq[DialTarget], creds: AuthCreds, ready: bool]
    ](hosts.len)

    template prepare(i: int) =
      prepared[i].config = hostConfig(config, hosts[i], validated = true)
      # After the check: a config fault must not hide behind a failed lookup.
      prepared[i].targets =
        await resolveTargets(hosts[i].dialAddr, hosts[i].port, config.connectTimeout)

    template attempt(i: int, attrs: TargetSessionAttrs): untyped =
      attemptHostTimed(
        prepared[i].config, hosts[i], attrs, prepared[i].targets, prepared[i].creds
      )

    if config.targetSessionAttrs == tsaPreferStandby:
      # First pass: look for a standby
      for i, entry in hosts:
        try:
          prepare(i)
          prepared[i].creds = await hostCredentials(prepared[i].config, entry)
          prepared[i].ready = true
          let conn = await attempt(i, tsaStandby)
          if conn != nil:
            return conn
        except CancelledError as e:
          raise e
        except CatchableError as e:
          reraiseConfigFault(e)
          failures[i] = e
          errors.add(entry.displayHost & ":" & $entry.port & ": " & oneLine(e.msg))
      # Second pass: accept any server
      for i, entry in hosts:
        if not prepared[i].ready:
          continue # its check, lookup or credentials failed in the first pass
        try:
          return await attempt(i, tsaAny)
        except CancelledError as e:
          raise e
        except CatchableError as e:
          reraiseConfigFault(e)
          failures[i] = e
          errors.add(entry.displayHost & ":" & $entry.port & ": " & oneLine(e.msg))
    else:
      for i, entry in hosts:
        try:
          prepare(i)
          prepared[i].creds = await hostCredentials(prepared[i].config, entry)
          let conn = await attempt(i, config.targetSessionAttrs)
          if conn != nil:
            return conn
          # A failover may promote a standby or demote a primary, so the
          # mismatch retries like a lost connection.
          let mismatch = newException(
            PgUnavailableError,
            "server does not match target_session_attrs " & $config.targetSessionAttrs,
          )
          failures[i] = mismatch
          errors.add(entry.displayHost & ":" & $entry.port & ": " & mismatch.msg)
        except CancelledError as e:
          raise e
        except CatchableError as e:
          reraiseConfigFault(e)
          failures[i] = e
          errors.add(entry.displayHost & ":" & $entry.port & ": " & oneLine(e.msg))

    # With a single host there is no failover. Preserve the contract that its
    # `connectTimeout` surfaces as a raw `AsyncTimeoutError` (callers and the
    # pool branch on the type) instead of being folded into the aggregate
    # `PgConnectionError` below — which only makes sense across multiple hosts.
    if hosts.len == 1 and failures[0] of AsyncTimeoutError:
      raise failures[0]
    var attempts: seq[ref CatchableError]
    for f in failures:
      if f != nil:
        attempts.add(f)
    raise foldFailures(
      "Could not connect to any host: " & errors.join("; "), attempts, perHost = true
    )

  proc wrapped(): Future[PgConnection] {.async.} =
    # ConnConfig may be built or mutated without passing through the parsers'
    # validation — re-check here so every connect path rejects bad numeric /
    # hostaddr / cert config (``initConnConfig`` alone is not enough).
    validateConnConfig(config)
    validateClientCertConfig(config)
    validateRootCertConfig(config)
    # sslrootcert is left to each host's attempt: a Unix socket needs none.
    validateSecurityConfig(config, overTcp = false)
    # Compute the ordered host list once so the trace and the actual connection
    # attempts see the same order under lbhRandom.
    let hosts = config.orderedHosts()
    var conn: PgConnection
    withTracing(
      config.tracer,
      onConnectStart,
      onConnectEnd,
      TraceConnectStartData(hosts: hosts),
      TraceConnectEndData,
      TraceConnectEndData(conn: conn),
    ):
      # `connectTimeout` is enforced per address inside `attemptHostTimed`, so
      # `perform()` is awaited directly here — no outer total-timeout wrapper.
      conn = await perform(hosts)
      conn.tracer = config.tracer
    return conn

  wrapped()

proc connect*(dsn: string): Future[PgConnection] =
  ## Shorthand for ``connect(parseDsn(dsn))``.
  connect(parseDsn(dsn))
