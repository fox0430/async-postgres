## TLS/SSL negotiation for PostgreSQL connections.
##
## Implements both libpq negotiation styles: the traditional SSLRequest
## handshake (`sslnegotiation=postgres`) and Direct SSL, which starts TLS
## immediately and requires the "postgresql" ALPN protocol
## (`sslnegotiation=direct`, PostgreSQL 17+). The TLS handshake itself is shared
## by `establishTls` under both async backends:
##
## - **chronos**: BearSSL-based TLS via `chronos/streams/tlsstream`, with
##   custom trust anchor parsing (`parseTrustAnchors`) and X.509 capture for
##   SCRAM-SHA-256-PLUS channel binding (`installX509Capture`).
## - **asyncdispatch**: OpenSSL via `std/asyncnet.wrapConnectedSocket`, with PEM
##   trust anchors written to a temp file and `SSL_get_peer_certificate` used
##   for channel binding.
##
## User-visible backend differences and the stderr-only downgrade notices are
## listed in the ``async_postgres`` module doc ("Async Backend"), and the ones
## that matter for choosing a backend again in the README; update both with any
## behavior change here.
##
## Internal module: not part of the public API. Import the `pg_connection` hub instead.

import std/[net, strutils]
import ../[async_backend, pg_errors, pg_protocol, pg_types]
import types
when hasTls:
  import buffer_io
when not hasChronos:
  import std/options

proc normalizeIpLiteralHost(host: string): string =
  ## Strip bracketing (`[::1]`) and zone suffixes (`fe80::1%eth0`) from an
  ## IP-literal host, leaving the bare IP; non-IP hosts are unchanged.
  result = host
  if result.len >= 2 and result[0] == '[' and result[^1] == ']':
    result = result[1 .. ^2]
  let zone = result.find('%')
  if zone >= 0:
    let base = result[0 ..< zone]
    if isIpAddress(base):
      result = base

proc isIpLiteralHost(host: string): bool =
  ## IP-literal host? `std/net.isIpAddress` misses bracketed/zone-scoped IPv6.
  isIpAddress(normalizeIpLiteralHost(host))

when hasTls:
  proc handshakeCutShort(
      direct: bool, msg: string, parent: ref Exception = nil
  ): ref PgConnectionError =
    ## The peer broke off the TLS handshake: a server going down, but not
    ## transient under direct SSL, where a pre-17 server does so too.
    if direct:
      (ref PgConnectionError)(
        msg: msg & " (sslnegotiation=direct needs PostgreSQL 17 or later)",
        parent: parent,
      )
    else:
      (ref PgUnavailableError)(msg: msg, parent: parent)

when hasChronos:
  import chronos/streams/tlsstream
  when not declared(getSelectedAlpnProtocol):
    {.error: "the chronos backend requires chronos >= 4.4.0".}
  from bearssl/x509 import ERR_X509_OK, ERR_X509_NOT_TRUSTED
  import ../pg_bearssl
  import std/[algorithm, os, ssl_certs]
elif hasAsyncDispatch:
  when defined(ssl):
    import std/[asyncnet, base64, dynlib, openssl, tempfiles, os]
    from ../pg_pkcs8 import EncryptedKeyMsg, WrongPassphraseMsg
    import conf_files
    when defined(posix):
      from std/posix import DIR, Dirent, closedir, errno, opendir, readdir

when hasTls:
  const PgAlpnProtocol = "postgresql"
    ## ALPN protocol name required for `sslnegotiation=direct` (PostgreSQL 17+).

  proc isHashedName(name, infix: string): bool =
    ## OpenSSL's name for a file in a hashed directory: 8 hex digits, ``infix``
    ## (``.`` for a certificate, ``.r`` for a CRL) and a number.
    let digits = 8 + infix.len
    if name.len <= digits or not name.continuesWith(infix, 8):
      return false
    for i in 0 ..< 8:
      if name[i] notin {'0' .. '9', 'a' .. 'f'}:
        return false
    for i in digits ..< name.len:
      if name[i] notin Digits:
        return false
    true

when hasAsyncDispatch and defined(ssl):
  const PgAlpnWire = char(PgAlpnProtocol.len) & PgAlpnProtocol
    ## Length-prefixed wire form for `SSL_CTX_set_alpn_protos` (RFC 7301 §3.1).

  const
    sslCtrlSetMinProtoVersion = 123
      ## OpenSSL `SSL_CTRL_SET_MIN_PROTO_VERSION` (1.1.0+); 0 means refused.
    sslCtrlSetMaxProtoVersion = 124 ## OpenSSL `SSL_CTRL_SET_MAX_PROTO_VERSION` (1.1.0+)
    sslCtrlGetMinProtoVersion = 130
      ## OpenSSL `SSL_CTRL_GET_MIN_PROTO_VERSION`; 0 means no minimum, or no
      ## such control.
    sslCtrlGetMaxProtoVersion = 131
      ## OpenSSL `SSL_CTRL_GET_MAX_PROTO_VERSION`; 0 as for the minimum.
    sslTls12Version = 0x0303 ## Wire value of TLS 1.2.
    sslTls13Version = 0x0304 ## Wire value of TLS 1.3.
    sslOpNoSslv2 = 0x01000000'i64
      ## OpenSSL `SSL_OP_NO_SSLv2` (bit 24). 1.1.0+ removed SSLv2 (value 0);
      ## 1.0.x still honors the mask, which is when this fallback runs.
    sslOpNoTlsv11 = 0x10000000'i64
      ## OpenSSL `SSL_OP_NO_TLSv1_1` (bit 28). std/openssl misdefines it as
      ## bit 27 (`SSL_OP_NO_TLSv1_2`); shadow it so the fallback mask disables
      ## TLS 1.1 and below.

  func wireVersion(v: SslProtocolVersion): clong =
    case v
    of sslTls12: sslTls12Version
    of sslTls13: sslTls13Version

  proc applyTlsVersionBounds(
      ctx: SslCtx, min, max: Option[SslProtocolVersion], keepsLibSslMin = false
  ): bool {.raises: [PgConfigError].} =
    ## Set the TLS version range. ``ctx`` starts with the range openssl.cnf
    ## sets; the minimum replaces its own, TLS 1.2 by default, as in libpq.
    ## With ``keepsLibSslMin`` and no ``min``, one above TLS 1.2 stays.
    ## Returns false if the NO_* option mask was used instead.
    let minVersion = min.get(sslTls12)
    let keepMin =
      keepsLibSslMin and min.isNone and
      SSL_CTX_ctrl(ctx, sslCtrlGetMinProtoVersion, 0, nil) > sslTls12Version
    if not keepMin and
        SSL_CTX_ctrl(ctx, sslCtrlSetMinProtoVersion, minVersion.wireVersion, nil) == 0:
      # No min-version control (OpenSSL < 1.1.0, old LibreSSL), or a TLS 1.3
      # minimum on 1.1.0, which tops out at TLS 1.2.
      if minVersion > sslTls12:
        raise newException(
          PgConfigError,
          "ssl_min_protocol_version " & $minVersion & " is not supported by this libssl",
        )
      # Such a libssl predates TLS 1.3 (LibreSSL has the control since 2.7),
      # so a TLS 1.2 cap already holds.
      discard SSL_CTX_ctrl(
        ctx,
        SSL_CTRL_OPTIONS,
        clong(sslOpNoSslv2 or SSL_OP_NO_SSLv3 or SSL_OP_NO_TLSv1 or sslOpNoTlsv11),
        nil,
      )
      return false
    if max.isSome and
        SSL_CTX_ctrl(ctx, sslCtrlSetMaxProtoVersion, max.get.wireVersion, nil) == 0 and
        max.get != sslTls13:
      # OpenSSL 1.1.0 refuses a TLS 1.3 bound, but has no TLS 1.3 to cap.
      raise newException(
        PgConfigError, "could not set ssl_max_protocol_version " & $max.get
      )
    # Without a requested maximum, openssl.cnf's may lie below the minimum.
    # OpenSSL accepts an empty range and only fails the handshake.
    let maxSet = SSL_CTX_ctrl(ctx, sslCtrlGetMaxProtoVersion, 0, nil)
    if maxSet != 0 and maxSet < SSL_CTX_ctrl(ctx, sslCtrlGetMinProtoVersion, 0, nil):
      raise newException(
        PgConfigError,
        if keepMin and max.isSome:
          "ssl_max_protocol_version " & $max.get &
            " is below the MinProtocol set in openssl.cnf"
        elif keepMin:
          "the MaxProtocol set in openssl.cnf is below its MinProtocol"
        elif min.isNone:
          "the MaxProtocol set in openssl.cnf is below " & $minVersion &
            ", the lowest version this client accepts"
        else:
          "ssl_min_protocol_version " & $minVersion &
            " is above the MaxProtocol set in openssl.cnf",
      )
    return true

  # On asyncdispatch `conn.socket` is an `AsyncSocket`, so `wrapConnectedSocket`
  # resolves to `std/asyncnet`'s overload, which only sets SNI — it never matches
  # the certificate against the host (unlike `std/net`'s) and defers the
  # handshake, leaving the peer cert unavailable on return. With `newContext`
  # requesting only `SSL_VERIFY_PEER` (chain verification), sslVerifyFull would
  # accept any CA-trusted cert for any host. So tell OpenSSL the expected identity
  # *before* the handshake; it then matches the cert during its own verification
  # and fails closed. std/openssl doesn't bind these symbols, so resolve them
  # ourselves.
  type
    SslSet1HostFn =
      proc(ssl: SslPtr, hostname: cstring): cint {.cdecl, gcsafe, raises: [].}
    SslGet0ParamFn = proc(ssl: SslPtr): pointer {.cdecl, gcsafe, raises: [].}
    X509SetIpAscFn =
      proc(param: pointer, ipasc: cstring): cint {.cdecl, gcsafe, raises: [].}
    X509SetHostflagsFn =
      proc(param: pointer, flags: cuint) {.cdecl, gcsafe, raises: [].}
    SslGetBioFn = proc(ssl: SslPtr): BIO {.cdecl, gcsafe, raises: [].}
    SslGet0AlpnSelectedFn =
      proc(ssl: SslPtr, data: ptr pointer, len: ptr cuint) {.cdecl, gcsafe, raises: [].}
    SslCtxSetAlpnProtosFn = proc(ctx: SslCtx, protos: cstring, protos_len: cuint): cint {.
      cdecl, gcsafe, raises: []
    .}
    SslCtxSetDefaultPasswdCbFn =
      proc(ctx: SslCtx, cb: pem_password_cb) {.cdecl, gcsafe, raises: [].}
    SslCtxSetDefaultPasswdCbUserdataFn =
      proc(ctx: SslCtx, userdata: pointer) {.cdecl, gcsafe, raises: [].}
    SslCtxSetDefaultVerifyPathsFn =
      proc(ctx: SslCtx): cint {.cdecl, gcsafe, raises: [].}
    SslGetPeerCertificateFn = proc(ssl: SslPtr): PX509 {.cdecl, gcsafe, raises: [].}
    X509FreeFn = proc(cert: PX509) {.cdecl, gcsafe, raises: [].}
    # std/openssl before Nim 2.2.14 has no PX509_STORE on Windows.
    SslCtxGetCertStoreFn = proc(ctx: SslCtx): SslPtr {.cdecl, gcsafe, raises: [].}
    X509StoreSetFlagsFn =
      proc(store: SslPtr, flags: culong): cint {.cdecl, gcsafe, raises: [].}
    X509StoreAddCrlFn =
      proc(store: SslPtr, crl: pointer): cint {.cdecl, gcsafe, raises: [].}
    PemReadBioX509CrlFn = proc(
      bio: BIO, crl: ptr pointer, cb: pem_password_cb, userdata: pointer
    ): pointer {.cdecl, gcsafe, raises: [].}
    X509CrlFreeFn = proc(crl: pointer) {.cdecl, gcsafe, raises: [].}
    CertCb = proc(ssl: SslPtr, arg: pointer): cint {.cdecl, gcsafe, raises: [].}
    SslSetCertCbFn =
      proc(ssl: SslPtr, cb: CertCb, arg: pointer) {.cdecl, gcsafe, raises: [].}
    X509VerifyErrorStringFn = proc(code: clong): cstring {.cdecl, gcsafe, raises: [].}

  # Apple's system libssl/libcrypto omit some of these symbols; an eager
  # `{.dynlib.}` binding would abort the process at startup. Resolve via
  # `symAddr` (nil when missing) and let callers handle nil. Resolution runs at
  # module init, before user threads can exist, so no synchronization is needed.
  proc resolveSym(lib: LibHandle, symbol: string): pointer =
    if lib == nil:
      nil
    else:
      symAddr(lib, symbol)

  proc resolveFirstSym(lib: LibHandle, primary, fallback: string): pointer =
    ## OpenSSL 3 renamed `SSL_get_peer_certificate` to
    ## `SSL_get1_peer_certificate`.
    result = resolveSym(lib, primary)
    if result == nil:
      result = resolveSym(lib, fallback)

  let
    sslDynlib = loadLibPattern(DLLSSLName)
    utilDynlib = loadLibPattern(DLLUtilName)
    sslSet1Host = cast[SslSet1HostFn](resolveSym(sslDynlib, "SSL_set1_host"))
    sslGet0Param = cast[SslGet0ParamFn](resolveSym(sslDynlib, "SSL_get0_param"))
    x509VerifyParamSet1IpAsc =
      cast[X509SetIpAscFn](resolveSym(utilDynlib, "X509_VERIFY_PARAM_set1_ip_asc"))
    x509VerifyParamSetHostflags = cast[X509SetHostflagsFn](resolveSym(
      utilDynlib, "X509_VERIFY_PARAM_set_hostflags"
    ))
    sslGetRbio = cast[SslGetBioFn](resolveSym(sslDynlib, "SSL_get_rbio"))
    sslGetWbio = cast[SslGetBioFn](resolveSym(sslDynlib, "SSL_get_wbio"))
    sslGet0AlpnSelected =
      cast[SslGet0AlpnSelectedFn](resolveSym(sslDynlib, "SSL_get0_alpn_selected"))
    sslSetCertCb = cast[SslSetCertCbFn](resolveSym(sslDynlib, "SSL_set_cert_cb"))
    sslCtxSetAlpnProtos =
      cast[SslCtxSetAlpnProtosFn](resolveSym(sslDynlib, "SSL_CTX_set_alpn_protos"))
    sslCtxSetDefaultPasswdCb = cast[SslCtxSetDefaultPasswdCbFn](resolveSym(
      sslDynlib, "SSL_CTX_set_default_passwd_cb"
    ))
    sslCtxSetDefaultPasswdCbUserdata = cast[SslCtxSetDefaultPasswdCbUserdataFn](resolveSym(
      sslDynlib, "SSL_CTX_set_default_passwd_cb_userdata"
    ))
    sslCtxSetDefaultVerifyPaths = cast[SslCtxSetDefaultVerifyPathsFn](resolveSym(
      sslDynlib, "SSL_CTX_set_default_verify_paths"
    ))
    # std/openssl intentionally omits these declarations on Windows. Resolve
    # them ourselves so Windows keeps SCRAM-SHA-256-PLUS channel binding.
    sslGetPeerCertificate = cast[SslGetPeerCertificateFn](resolveFirstSym(
      sslDynlib, "SSL_get1_peer_certificate", "SSL_get_peer_certificate"
    ))
    x509Free = cast[X509FreeFn](resolveSym(utilDynlib, "X509_free"))
    sslCtxGetCertStore =
      cast[SslCtxGetCertStoreFn](resolveSym(sslDynlib, "SSL_CTX_get_cert_store"))
    x509StoreSetFlags =
      cast[X509StoreSetFlagsFn](resolveSym(utilDynlib, "X509_STORE_set_flags"))
    x509StoreAddCrl =
      cast[X509StoreAddCrlFn](resolveSym(utilDynlib, "X509_STORE_add_crl"))
    pemReadBioX509Crl =
      cast[PemReadBioX509CrlFn](resolveSym(utilDynlib, "PEM_read_bio_X509_CRL"))
    x509CrlFree = cast[X509CrlFreeFn](resolveSym(utilDynlib, "X509_CRL_free"))
    x509VerifyErrorString = cast[X509VerifyErrorStringFn](resolveSym(
      utilDynlib, "X509_verify_cert_error_string"
    ))

  proc noteCertRequest(ssl: SslPtr, arg: pointer): cint {.cdecl, raises: [].} =
    ## OpenSSL calls it when the server asks for a client certificate.
    cast[ptr bool](arg)[] = true
    1

  type PemPassphrase = object ## Userdata of `givePemPassphrase`.
    text: cstring ## Borrowed from the config, not copied.
    len: int
    asked: bool ## The key is encrypted.
    tooLong: bool ## `text` does not fit OpenSSL's buffer.

  proc givePemPassphrase(
      buf: cstring, size, rwflag: cint, userdata: pointer
  ): cint {.cdecl, raises: [].} =
    ## Passphrase callback; fails without a passphrase. OpenSSL's default one
    ## prompts on the controlling TTY, which would block the async event loop.
    let pass = cast[ptr PemPassphrase](userdata)
    if pass == nil:
      return -1
    pass.asked = true
    pass.tooLong = pass.len > int(size)
    if pass.len == 0 or pass.tooLong:
      return -1
    copyMem(buf, pass.text, pass.len)
    cint(pass.len)

  proc sslErrorText(code: culong): string =
    ## Text for an OpenSSL error-queue code, "" for 0.
    if code != 0:
      result = ": " & $ERR_error_string(code, nil)

  proc lastSslErrorText(): string =
    ## Last entry of the thread-global OpenSSL error queue, "" when empty.
    sslErrorText(ERR_peek_last_error())

  proc formatSslError(prefix: string): string =
    prefix & lastSslErrorText()

  proc loadClientKey(ctx: SslCtx, path, pem, passphrase: string) {.raises: [IOError].} =
    ## Load the client key at `path`, whose content is `pem`.
    var pass = PemPassphrase(text: passphrase.cstring, len: passphrase.len)
    let hasCallback =
      sslCtxSetDefaultPasswdCb != nil and sslCtxSetDefaultPasswdCbUserdata != nil
    if hasCallback:
      sslCtxSetDefaultPasswdCb(ctx, givePemPassphrase)
      sslCtxSetDefaultPasswdCbUserdata(ctx, addr pass)
    elif "ENCRYPTED" in pem:
      # PKCS#8 "BEGIN ENCRYPTED PRIVATE KEY" / PKCS#1 "Proc-Type: 4,ENCRYPTED":
      # OpenSSL would prompt on the TTY (see givePemPassphrase).
      raise newException(
        IOError,
        if passphrase.len == 0:
          EncryptedKeyMsg
        else:
          "client private key is passphrase-protected and libssl exports no " &
            "passphrase callback",
      )
    defer:
      if hasCallback:
        # SSL_new copies the pointer; `pass` dies here.
        sslCtxSetDefaultPasswdCbUserdata(ctx, nil)
    ErrClearError()
    if SSL_CTX_use_PrivateKey_file(ctx, path.cstring, SSL_FILETYPE_PEM) != 1:
      let reason = lastSslErrorText()
      # The last entry is only "PEM lib"; the first tells a bad decrypt from an
      # unsupported cipher.
      let rootReason = sslErrorText(ERR_get_error())
      raise newException(
        IOError,
        if pass.tooLong:
          "sslPassword is too long for OpenSSL (len=" & $passphrase.len & ")"
        elif pass.asked and passphrase.len == 0:
          EncryptedKeyMsg
        elif pass.asked and "key values mismatch" notin reason:
          WrongPassphraseMsg & ", or an encryption or key type OpenSSL cannot read" &
            rootReason
        else:
          "Failed to load client private key" & reason,
      )

  proc verifyErrorText(code: int): string =
    ## Text for a certificate verification result, "" if libcrypto lacks it.
    if x509VerifyErrorString != nil:
      result = ": " & $x509VerifyErrorString(clong(code))

  func isOtherPemLabel(label: string): bool =
    ## Whether `label` names a PEM block that holds no CRL. Exact, or a
    ## mislabelled CRL ("CERTIFICATE REVOCATION LIST") would go unnoticed.
    ## Not PKCS#7 or CMS: `openssl crl2pkcs7` puts CRLs in one.
    label in [
      "CERTIFICATE", "X509 CERTIFICATE", "TRUSTED CERTIFICATE", "CERTIFICATE REQUEST",
      "NEW CERTIFICATE REQUEST", "PRIVATE KEY", "PUBLIC KEY", "ATTRIBUTE CERTIFICATE",
      "SSH SIGNATURE",
    ] or label.startsWith("PGP ") or label.endsWith(" PRIVATE KEY") or
      label.endsWith(" PUBLIC KEY") or label.endsWith(" PARAMETERS")

  func namesCrl(line, word: string): bool =
    ## Whether `line` has the whole `word` right before a CRL's label, even a
    ## wrong one, in any case and whatever surrounds it: a quote prefix,
    ## typographic dashes.
    const Labels = ["x509 crl", "crl", "certificate revocation list"]
    let text = line.toLowerAscii
    let word = word.toLowerAscii
    var at = text.find(word)
    while at >= 0:
      let whole = at == 0 or text[at - 1] notin Letters + Digits
      at += word.len
      var label = at
      while label < text.len and text[label] in {' ', '\t', '-'}:
        inc label
      if whole:
        for name in Labels:
          if text.continuesWith(name, label):
            return true
      at = text.find(word, at)

  func isDashedMarker(line, word: string): bool =
    ## Whether `line` starts with dashes and the `word` (BEGIN or END), and
    ## does not mark a PEM block of another kind.
    const Dashes = "-----"
    if "--" notin line:
      return false
    let text = line.strip(chars = {'-', ' '})
    if not text.startsWith(word):
      return false
    let label = text[word.len .. ^1]
    # Prose has a space after its dashes: "--- END OF FILE ---".
    if not line.strip(trailing = false, chars = {'-'}).startsWith(word) or line[0] != '-' or
        (label.len > 0 and label[0] in IdentChars):
      return false
    not (
      line.startsWith(Dashes & word & " ") and line.endsWith(Dashes) and
      isOtherPemLabel(label.strip())
    )

  func quoteMarker(line, word: string): string =
    ## The BEGIN or END line `line` for an error message, up to its closing
    ## dashes or the first run too long for a word: the rest may be the body of
    ## a private key.
    const MaxWord = 20
    let label = max(line.toLowerAscii.find(word.toLowerAscii), 0)
    var stop, wordStart = 0
    while stop < line.len and not (stop >= label and line.continuesWith("--", stop)):
      if line[stop] in {' ', '\t', '-'}:
        wordStart = stop + 1
      elif stop - wordStart >= MaxWord:
        stop = wordStart
        break
      inc stop
    while stop < line.len and line[stop] == '-':
      inc stop
    "unrecognised line " & escape(line[0 ..< min(stop, 80)])

  func isPemBody(line: openArray[char]): bool =
    ## Whether `line` looks like a full line of a PEM body: too long for a
    ## word or a base64 SHA-256, and neither a hex digest nor a separator. A
    ## longer base64 digest looks the same.
    if line.len < 48:
      return false
    var upper, lower, digit = false
    for c in line:
      case c
      of 'A' .. 'Z':
        upper = true
      of 'a' .. 'z':
        lower = true
      of '0' .. '9':
        digit = true
      of '+', '/', '=':
        discard
      else:
        return false
    upper and lower and digit

  func derBase64Len(head: string): int =
    ## Length in base64 of the DER sequence whose first 8 characters are
    ## `head`; `int.high` if it is none or too short for a CRL, which OpenSSL
    ## refuses by itself.
    result = int.high
    let der =
      try:
        decode(head)
      except ValueError:
        return
    if der.len < 6 or der[0] != '\x30':
      return
    # Any CRL has 128 bytes or more, so its length is in the long form. Text
    # that happens to decode to a sequence is mostly in the short one.
    let octets = der[1].ord - 0x80
    if octets notin 1 .. 4:
      return
    var size = 0'i64
    for i in 0 ..< octets:
      size = size shl 8 or int64(der[2 + i].ord)
    let chars = (size + octets + 4) div 3 * 4
    if chars < int.high:
      result = int(chars)

  func startsCrlBody(line: string): bool =
    ## Whether `line`, below one that names a CRL, starts its body, possibly
    ## behind a quote prefix. A base64 digest hardly ever does.
    let text = line[line.rfind({' ', '\t', '>'}) + 1 .. ^1]
    text.len >= 16 and derBase64Len(text[0 ..< 8]) < int.high

  func countCrls(pem: string): tuple[count: int, odd: string] =
    ## How many CRLs `pem` should hold, and what is wrong with the first line
    ## that is not as it should be. Body lines are not quoted, as the file may
    ## be a private key set by mistake. Damaged BEGIN and END lines count too,
    ## as does a CRL that has lost both: OpenSSL skips it, or drops it as
    ## trailing data of the CRL before it.
    const Header = "-----BEGIN X509 CRL-----"
    const Footer = "-----END X509 CRL-----"
    type Place = enum
      outside
      announced ## Below a line that names a CRL but may be a comment.
      inCrl
      inOther ## In a PEM block of another kind.

    var begins, ends = 0
    var place = outside
    # Of the current CRL: its first 8 characters, and its length in base64 so
    # far and by its DER header.
    var head = ""
    var got, need = 0
    var announcement = "" # the line that led to `announced`, quoted
    var last = 0 .. -1
    var pos = 0
    var lineNo = 0
    while pos < pem.len:
      let start = pos
      if start == 0 or pem[start - 1] == '\n':
        inc lineNo
      var first = pos
      var candidate = false
      while pos < pem.len and pem[pos] notin Newlines:
        # Base64 has none, so its lines, nearly all of them, are not copied.
        if pem[pos] in {'-', ' ', '\t'}:
          candidate = true
        inc pos
      var final = pos - 1
      inc pos
      while first <= final and pem[first] in Whitespace:
        inc first
      while final >= first and pem[final] in Whitespace:
        dec final
      if first > final:
        continue
      last = first .. final
      if candidate:
        let line = pem[last]
        let isBegin = isDashedMarker(line, "BEGIN")
        if isBegin or isDashedMarker(line, "END"):
          if isBegin:
            inc begins
            place = inCrl
            head.setLen(0)
            got = 0
            need = int.high
          else:
            inc ends
            place = outside
          # OpenSSL wants the dashes at the very start of the line.
          if result.odd.len == 0 and
              (first != start or (line != Header and line != Footer)):
            result.odd =
              quoteMarker(pem[start .. final], if isBegin: "BEGIN" else: "END")
          continue
        if line.startsWith("-----BEGIN "):
          place = inOther
          continue
        if line.startsWith("-----END "):
          place = outside
          continue
        if namesCrl(line, "BEGIN"):
          place = announced
          announcement = quoteMarker(line, "BEGIN")
          continue
        if namesCrl(line, "END"):
          if place == inCrl and result.odd.len == 0:
            result.odd = quoteMarker(line, "END")
          place = outside
          continue
      case place
      of inOther:
        discard
      of announced:
        if startsCrlBody(pem[last]):
          inc begins
          place = inCrl
          need = int.high # a quote prefix would be counted too
          head = pem[first ..< first + 8]
          if result.odd.len == 0:
            result.odd = announcement
      of outside:
        # A base64 SHA-384 or SHA-512 hardly ever starts a DER sequence.
        if isPemBody(pem.toOpenArray(first, final)) and
            derBase64Len(pem[first ..< first + 8]) < int.high:
          inc begins
          place = inCrl
          head = pem[first ..< first + 8]
          got = last.len
          need = derBase64Len(head)
          if result.odd.len == 0:
            result.odd = "unexpected base64 on line " & $lineNo
      of inCrl:
        # OpenSSL skips blanks inside a line.
        for i in last:
          if pem[i] notin Whitespace:
            inc got
            if head.len < 8:
              head.add pem[i]
              if head.len == 8:
                need = derBase64Len(head)
        if got > need:
          inc begins
          need = int.high
          if result.odd.len == 0:
            result.odd = "unexpected base64 on line " & $lineNo
    # Cut off inside the last BEGIN line, before the word itself is whole.
    # Dashes alone are a separator if their line is complete.
    if last.len in 1 .. Header.len:
      let tail = pem[last]
      if "BEGIN" notin tail and Header.startsWith(tail) and
          ('B' in tail or pem[^1] notin Newlines):
        inc begins
    result.count = max(begins, ends)

  proc loadCrlFile(store: SslPtr, path: string): string {.raises: [].} =
    ## Add every CRL in `path` to `store`. Returns why that failed, "" on
    ## success. Not `X509_load_crl_file`: it takes a damaged BEGIN line for the
    ## end of the file, and before OpenSSL 1.1.0 fails on a CRL added twice.
    const CertAlreadyInHashTable = culong(101) # X509_R_CERT_ALREADY_IN_HASH_TABLE
    const MaxCrlFileBytes = 64 * 1024 * 1024 # a large CA's CRL runs to megabytes
    var pem = ""
    let fault = readConfFile(path, pem, maxBytes = MaxCrlFileBytes)
    if fault != cffNone:
      let osError = osLastError()
      # Windows cannot open a directory at all.
      if dirExists(path):
        return ": is a directory (sslcrldir takes one)"
      return
        case fault
        of cffNotRegular:
          ": not a regular file"
        of cffTooLarge:
          ": exceeds the size limit (" & $MaxCrlFileBytes & " bytes)"
        of cffOpen:
          ": " & osErrorMsg(osError)
        else:
          ": read failed"
    let (expected, odd) = countCrls(pem)
    if expected == 0:
      # A DER SEQUENCE of 128 bytes or more, as any CRL is.
      if pem.len > 1 and pem[0] == '\x30' and pem[1] >= '\x80':
        return
          ": not PEM but apparently DER; convert it with \"openssl crl -inform DER\""
      return ": no PEM CRL found"
    ErrClearError()
    defer:
      ErrClearError()
    let bio = BIO_new_mem_buf(pem.cstring, cint(pem.len))
    if bio == nil:
      return ": could not allocate a buffer" & lastSslErrorText()
    defer:
      discard BIO_free(bio)
    var loaded = 0
    while true:
      # The empty passphrase keeps OpenSSL from prompting on the TTY.
      let crl = pemReadBioX509Crl(bio, nil, nil, cstring"")
      if crl == nil:
        break
      let added = x509StoreAddCrl(store, crl) == 1 # takes its own reference
      x509CrlFree(crl)
      if not added and (ERR_peek_last_error() and 0xfff) != CertAlreadyInHashTable:
        return ": could not add a CRL" & lastSslErrorText()
      ErrClearError()
      inc loaded
    if loaded < expected:
      result =
        ": only " & $loaded & " of " & $expected & " CRLs could be read" &
        sslErrorText(ERR_get_error())
      if odd.len > 0:
        result.add "; " & odd

  proc hashedCrlPaths(dir: string): seq[string] {.raises: [OSError].} =
    ## The CRLs in `dir` by their hashed names.
    when defined(posix):
      # Resolved once: a symlink switched before the files are opened would pair
      # this directory's names with another's files.
      let dir = expandFilename(dir)
      # Not `walkDir`, which takes a failed readdir for the end of the directory.
      let d = opendir(dir.cstring)
      if d == nil:
        raiseOSError(osLastError())
      defer:
        discard closedir(d)
      while true:
        errno = 0
        let entry = readdir(d)
        if entry == nil:
          let code = osLastError()
          if code != OSErrorCode(0):
            raiseOSError(code)
          break
        let name = $cast[cstring](addr entry.d_name)
        if isHashedName(name, ".r") and not dirExists(dir / name):
          result.add dir / name
    else:
      for kind, path in walkDir(dir, checkDir = true):
        if kind in {pcFile, pcLinkToFile} and isHashedName(path.extractFilename, ".r"):
          result.add path

  proc requireCrlFunctions() {.raises: [PgConfigError].} =
    if sslCtxGetCertStore == nil or x509StoreSetFlags == nil or x509StoreAddCrl == nil or
        pemReadBioX509Crl == nil or x509CrlFree == nil:
      raise newException(
        PgConfigError, "libssl/libcrypto lacks the functions to load a CRL"
      )

  proc loadCrls(
      ctx: SslCtx, file, dir: string
  ) {.raises: [PgConfigError, PgSecurityError].} =
    ## Check the server's whole chain against the CRLs in `file` and `dir`.
    ## Not `X509_STORE_load_locations`, as libpq: that also trusts any
    ## certificate found there. A CRL that cannot be read is no
    ## `PgConfigError`: it may be mid-replacement, and a pool never dials again
    ## after one.
    const CrlCheckAll = culong(0x4 or 0x8)
      # X509_V_FLAG_CRL_CHECK | X509_V_FLAG_CRL_CHECK_ALL
    requireCrlFunctions()
    let store = sslCtxGetCertStore(ctx)
    ErrClearError()
    if x509StoreSetFlags(store, CrlCheckAll) != 1:
      raise newException(PgConfigError, formatSslError("could not enable CRL checking"))
    if file.len > 0:
      let fault = loadCrlFile(store, file)
      if fault.len > 0:
        raise newException(
          PgSecurityError, "could not read sslcrl file \"" & file & "\"" & fault
        )
    if dir.len > 0:
      let paths =
        try:
          hashedCrlPaths(dir)
        except OSError as e:
          # Not `e.msg`, which may repeat the path on a second line.
          raise newException(
            PgSecurityError,
            "could not read sslcrldir \"" & dir & "\": " &
              osErrorMsg(OSErrorCode(e.errorCode)),
            e,
          )
      if paths.len == 0:
        raise newException(
          PgSecurityError,
          "no CRL under a hashed name (openssl rehash) in sslcrldir \"" & dir & "\"",
        )
      for path in paths:
        # Never skipped: an older CRL of the same CA, from another file or from
        # before the break in this one, would hide its revocations.
        let fault = loadCrlFile(store, path)
        if fault.len > 0:
          raise newException(
            PgSecurityError,
            "could not read a CRL in sslcrldir: \"" & path & "\"" & fault,
          )

  proc driveTlsHandshake(socket: AsyncSocket, verifyingPeer, direct: bool) {.async.} =
    ## Drive deferred handshake to completion via BIO shuttling.
    ## ``verifyingPeer``: the context checks the server's certificate;
    ## ``direct``: no SSLRequest came first.
    const HandshakeBufSize = 4096
    let ssl = socket.sslHandle
    if ssl == nil:
      raise
        newException(PgConnectionError, "TLS handshake: SSL handle is not initialised")
    if sslGetRbio == nil or sslGetWbio == nil:
      raise newException(
        PgConnectionError,
        "TLS handshake: libssl does not export SSL_get_rbio / SSL_get_wbio",
      )
    let rbio = sslGetRbio(ssl)
    let wbio = sslGetWbio(ssl)
    if rbio == nil or wbio == nil:
      raise newException(PgConnectionError, "TLS handshake: memory BIOs unavailable")
    let fd = socket.getFd.AsyncFD
    while true:
      ErrClearError()
      let ret = sslDoHandshake(ssl)
      # `SSL_get_error` and the error queue are thread-global: capture this
      # handshake's outcome before the flush below suspends, or a concurrent
      # handshake on the same loop is reported as our failure.
      let err = SSL_get_error(ssl, ret)
      let errCode = ERR_peek_last_error()
      # Decided before the flush can change it. Only our own chain check is a
      # security refusal, not the server's alerts.
      let failure: ref PgConnectionError =
        if ret == 1 or err == SSL_ERROR_WANT_READ or err == SSL_ERROR_WANT_WRITE:
          nil
        else:
          let msg =
            "TLS handshake failed (SSL_get_error=" & $err & ")" & sslErrorText(errCode)
          let verifyResult =
            if verifyingPeer:
              SSL_get_verify_result(ssl)
            else:
              X509_V_OK
          if verifyResult != X509_V_OK:
            # The queue only says "certificate verify failed".
            newException(PgSecurityError, msg & verifyErrorText(verifyResult))
          elif err == SSL_ERROR_ZERO_RETURN:
            # The peer's close_notify: a server going down, not refusing.
            newException(PgUnavailableError, msg)
          else:
            newException(PgConnectionError, msg)
      # Flush anything OpenSSL wrote to the outgoing memory BIO (ClientHello,
      # key exchange, Finished, …) regardless of `ret`, so a WANT_READ still
      # sends its handshake record before we block on the peer's reply.
      let pending = bioCtrlPending(wbio)
      if pending > 0:
        var outBuf = newString(pending)
        # `errCode` is already captured, so clearing here lets a BIO_read
        # failure report its own error, not the handshake's leftover entry.
        ErrClearError()
        let read = bioRead(wbio, cast[cstring](addr outBuf[0]), pending)
        if read <= 0:
          if failure != nil:
            # Only the alert is lost; the handshake's failure stands.
            raise failure
          raise newException(
            PgConnectionError, formatSslError("TLS handshake: BIO_read failed")
          )
        outBuf.setLen(read)
        # Qualified to force asyncdispatch's raw AsyncFD overload — asyncnet's
        # `send` would recurse into the handshake loop we drive. A mid-handshake
        # ECONNRESET surfaces as a raw OSError; fold it into the PgError contract.
        try:
          await asyncdispatch.send(fd, outBuf, flags = {})
        except CancelledError as e:
          raise e
        except CatchableError as e:
          if failure != nil:
            raise failure
          raise handshakeCutShort(direct, "TLS handshake: send failed: " & e.msg, e)
      if ret == 1:
        return
      case err
      of SSL_ERROR_WANT_READ:
        var data: string
        try:
          data = await asyncdispatch.recv(fd, HandshakeBufSize, flags = {})
        except CancelledError as e:
          raise e
        except CatchableError as e:
          raise handshakeCutShort(direct, "TLS handshake: recv failed: " & e.msg, e)
        if data.len == 0:
          raise handshakeCutShort(direct, "TLS handshake: connection closed by peer")
        # The recv above suspended, so anything on the queue now may be another
        # connection's; drop it so a BIO_write failure reports its own error.
        ErrClearError()
        let wrote = bioWrite(rbio, cast[cstring](unsafeAddr data[0]), data.len.cint)
        if wrote <= 0:
          raise newException(
            PgConnectionError, formatSslError("TLS handshake: BIO_write failed")
          )
      of SSL_ERROR_WANT_WRITE:
        # With nothing flushed above, the next call sees identical state: fail
        # instead of spinning the loop with no suspension point.
        if pending <= 0:
          raise newException(
            PgConnectionError,
            "TLS handshake: SSL_ERROR_WANT_WRITE with no output" & sslErrorText(errCode),
          )
      else:
        raise failure

  proc getSelectedAlpnOpenssl(ssl: SslPtr): string =
    ## Return the peer-selected ALPN protocol, or "" if none was selected.
    if sslGet0AlpnSelected == nil:
      raise newException(
        PgSecurityError,
        "sslnegotiation=direct: libssl does not export SSL_get0_alpn_selected",
      )
    var protoPtr: pointer
    var protoLen: cuint
    sslGet0AlpnSelected(ssl, addr protoPtr, addr protoLen)
    if protoPtr.isNil or protoLen == 0:
      return ""
    result = newString(protoLen.int)
    copyMem(addr result[0], protoPtr, protoLen.int)

  const X509CheckFlagNoPartialWildcards = 0x4'u32 # X509_CHECK_FLAG_NO_PARTIAL_WILDCARDS

  proc enforceVerifyFullIdentity(sslHandle: SslPtr, host: string) =
    ## Enforce cert identity check for verify-full. Raises if not installable.
    let ipHost = normalizeIpLiteralHost(host)
    let ok =
      if isIpAddress(ipHost):
        if x509VerifyParamSet1IpAsc == nil:
          raise newException(
            PgSecurityError,
            "sslmode=verify-full: libcrypto does not export " &
              "X509_VERIFY_PARAM_set1_ip_asc; cannot verify " & host,
          )
        if sslGet0Param == nil:
          raise newException(
            PgSecurityError,
            "sslmode=verify-full: libssl does not export SSL_get0_param; " &
              "cannot verify " & host,
          )
        x509VerifyParamSet1IpAsc(sslGet0Param(sslHandle), ipHost.cstring)
      else:
        if sslSet1Host == nil:
          raise newException(
            PgSecurityError,
            "sslmode=verify-full: libssl does not export SSL_set1_host; " &
              "cannot verify " & host,
          )
        if sslGet0Param == nil:
          raise newException(
            PgSecurityError,
            "sslmode=verify-full: libssl does not export SSL_get0_param; " &
              "cannot verify " & host,
          )
        if x509VerifyParamSetHostflags == nil:
          raise newException(
            PgSecurityError,
            "sslmode=verify-full: libcrypto does not export " &
              "X509_VERIFY_PARAM_set_hostflags; cannot verify " & host,
          )
        # OpenSSL otherwise lets `f*.example.com` match; libpq and BearSSL
        # accept a wildcard only as the whole leftmost label. Unlike them,
        # OpenSSL also rejects a wildcard with a single label after it
        # (`*.internal`).
        x509VerifyParamSetHostflags(
          sslGet0Param(sslHandle), X509CheckFlagNoPartialWildcards
        )
        sslSet1Host(sslHandle, host.cstring)
    if ok != 1:
      raise newException(
        PgSecurityError,
        "sslmode=verify-full: failed to set certificate verification identity for " &
          host,
      )

proc validateVerifyFullHost*(
    config: ConnConfig, sslHost: string
) {.raises: [PgSecurityError].} =
  ## Reject a ``verify-full`` name no certificate can be checked against.
  ## A per-host error, not ``PgConfigError``, so it folds into the per-host
  ## aggregate.
  if config.sslMode != sslVerifyFull:
    return
  if sslHost.len == 0:
    # hostaddr without host leaves no name to match (as in libpq), and so
    # does hostaddr with 127.0.0.1 (see `effectiveHost`).
    raise newException(
      PgSecurityError, "A host name must be specified for a verified SSL connection"
    )
  if sslHost.startsWith('.'):
    # OpenSSL reads a leading '.' as "any subdomain of" and BearSSL lets the
    # empty label match `*`. Stricter than libpq, which accepts a certificate
    # name equal to it: neither backend can be limited to that.
    raise newException(
      PgSecurityError,
      "sslmode=verify-full: host name must not start with '.': " & sslHost,
    )

proc checkTlsVersionBoundsSupported*(config: ConnConfig) {.raises: [PgConfigError].} =
  ## Fail before any dial on a TLS version range the loaded libssl cannot set,
  ## rather than after the server has accepted the SSLRequest. The caller
  ## checks ``tlsFirst``.
  when hasAsyncDispatch and defined(ssl):
    # A server without TLS gets plaintext; `establishTls` checks for the rest.
    if config.sslMode == sslPrefer and not config.sslCertRequired:
      return
    # Nothing to probe with: `establishTls` reports the failure itself.
    let ctx =
      try:
        SSL_CTX_new(SSLv23_method())
      except LibraryError:
        return
    if ctx == nil:
      return
    try:
      discard applyTlsVersionBounds(
        ctx, config.sslMinProtocolVersion, config.sslMaxProtocolVersion,
        config.keepsLibSslMin,
      )
    finally:
      SSL_CTX_free(ctx)

proc checkCrlFunctionsPresent*(config: ConnConfig) {.raises: [PgConfigError].} =
  ## Fail before any dial on a CRL the loaded libcrypto cannot read. The caller
  ## checks ``tlsFirst``.
  when hasAsyncDispatch and defined(ssl):
    if config.verifiesServerCert and
        (config.sslCrlFile.len > 0 or config.sslCrlDir.len > 0):
      requireCrlFunctions()

proc checkCertCallbackPresent*(config: ConnConfig) {.raises: [PgConfigError].} =
  ## Refuse ``sslCertRequired`` where libssl cannot tell whether the server
  ## asked for a certificate, as libpq does.
  when hasAsyncDispatch and defined(ssl):
    if config.sslCertRequired and sslSetCertCb == nil:
      raise newException(
        PgConfigError,
        "sslcertmode=require is not supported: libssl does not export SSL_set_cert_cb",
      )

proc validateDirectSslCompatible*(config: ConnConfig) {.raises: [PgConfigError].} =
  ## Reject ``sslnegotiation=direct`` with weak ``sslmode``.
  if config.sslNegotiation == sslnDirect and
      config.sslMode notin {sslRequire, sslVerifyCa, sslVerifyFull}:
    raise newException(
      PgConfigError,
      "sslnegotiation=direct requires sslmode=require, verify-ca, or verify-full",
    )

when hasTls:
  proc assertAlpnPostgres(selected: string) {.raises: [PgSecurityError].} =
    if selected.len == 0:
      raise newException(
        PgSecurityError,
        "direct SSL connection established without ALPN: the server does not " &
          "support sslnegotiation=direct (requires PostgreSQL 17+)",
      )
    if selected != PgAlpnProtocol:
      # Peer-controlled value: escape non-printable bytes so an embedded NUL
      # can't truncate a C-string logger and hide the actual selection.
      raise newException(
        PgSecurityError,
        "direct SSL connection negotiated unexpected ALPN protocol '" &
          selected.escape("", "") & "' (expected '" & PgAlpnProtocol & "')",
      )

  proc checkClientCertSent(requested, sent: bool) {.raises: [PgSecurityError].} =
    ## Enforce ``sslCertRequired`` on a finished handshake.
    if not requested:
      const msg = "sslcertmode=require: server did not request a client certificate"
      when hasChronos:
        # BearSSL does not tell the two apart.
        raise newException(
          PgSecurityError, msg & ", or accepts no signature algorithm BearSSL knows"
        )
      else:
        raise newException(PgSecurityError, msg)
    if not sent:
      raise newException(
        PgSecurityError,
        "sslcertmode=require: server accepts no signature algorithm the client " &
          "certificate's key can use, so it was not sent",
      )

when hasChronos:
  func choseClientCert(authType, hashId: byte): bool =
    ## BearSSL's answer to a CertificateRequest named a certificate to send.
    ## Static ECDH has auth type 0, as does no certificate, but hash id -1.
    ## Never false for an RSA key: with no algorithm in common, BearSSL still
    ## sends it, signed with MD5+SHA1, for the server to refuse.
    authType != 0 or hashId == 0xFF

  proc readHashedDir(dir: string, pem: var string) {.raises: [OSError].} =
    var paths: seq[string]
    for kind, path in walkDir(dir):
      if kind in {pcFile, pcLinkToFile} and isHashedName(path.extractFilename, "."):
        paths.add path
    paths.sort()
    for path in paths:
      var text: string
      try:
        text = readFile(path)
      except IOError:
        continue # a dangling link: OpenSSL finds nothing there either
      # OpenSSL reads a hashed file only to look up its own subject, so a
      # broken one must not reject the rest.
      if certPemDecodes(text):
        pem.add text
        pem.add '\n'

  proc systemRootPem(): tuple[pem, source: string] {.raises: [PgConfigError].} =
    ## The roots ``sslrootcert=system`` trusts, read on each connection:
    ## ``SSL_CERT_FILE``, else the hashed names in each ``SSL_CERT_DIR``
    ## directory, else the first file or directory ``std/ssl_certs`` finds.
    try:
      let file = getEnv("SSL_CERT_FILE")
      if file.len > 0:
        result.source = "SSL_CERT_FILE \"" & file & "\""
        try:
          result.pem = readFile(file)
        except IOError as e:
          raise newException(
            PgConfigError, "could not read " & result.source & ": " & e.msg
          )
        return
      let dirs = getEnv("SSL_CERT_DIR")
      if dirs.len > 0:
        result.source = "SSL_CERT_DIR \"" & dirs & "\""
        for dir in dirs.split(PathSep):
          if dir.len > 0:
            readHashedDir(dir, result.pem)
        if result.pem.len == 0:
          raise newException(PgConfigError, "no certificates found in " & result.source)
        return
      for path in scanSSLCertificates():
        result.source = "\"" & path & "\""
        if dirExists(path):
          readHashedDir(path, result.pem)
        else:
          try:
            result.pem = readFile(path)
          except IOError as e:
            raise newException(
              PgConfigError, "could not read " & result.source & ": " & e.msg
            )
        break
    except OSError as e:
      raise
        newException(PgConfigError, "could not read system root certificates: " & e.msg)
    if result.pem.len == 0:
      raise newException(
        PgConfigError, "no system root certificates found; set SSL_CERT_FILE"
      )

proc sniName*(sslHost: string, sslSni: bool): string =
  ## SNI value. Empty = no SNI (IP literal or no host).
  if not sslSni:
    return ""
  if sslHost.len == 0:
    return ""
  if isIpLiteralHost(sslHost):
    return ""
  sslHost

when hasTls:
  proc establishTls(conn: PgConnection, config: ConnConfig, sslHost: string) {.async.} =
    ## TLS handshake and reader/writer wiring. ``config`` is TLS source of truth.

    if not config.verifiesServerCert and
        (config.sslCrlFile.len > 0 or config.sslCrlDir.len > 0):
      warnStderr "pg_connection: sslcrl/sslcrldir is NOT checked: no CA verifies the server certificate"

    when hasChronos:
      let direct = config.sslNegotiation == sslnDirect
      conn.beginTlsBase()

      # BearSSL matches only dNSName SAN; reject IP-literal hosts up front
      # (asyncdispatch handles them via set1_ip_asc). Per host entry, not the
      # shared config: another entry may verify fine, so it folds per host.
      if config.sslMode == sslVerifyFull and isIpLiteralHost(sslHost):
        raise newException(
          PgSecurityError,
          "sslmode=verify-full with an IP-literal host (" & sslHost &
            ") is not supported on the chronos/BearSSL backend " &
            "(iPAddress SAN matching unavailable); " &
            "use a hostname (dNSName SAN) or build with the asyncdispatch backend",
        )

      let flags =
        if config.sslMode == sslVerifyFull:
          {}
        elif config.verifiesServerCert:
          {TLSFlags.NoVerifyServerName}
        else:
          {TLSFlags.NoVerifyHost, TLSFlags.NoVerifyServerName}

      # BearSSL's serverName doubles as SNI wire value and X509 name check input.
      # Under verify-full it must be sslHost for BearSSL to verify. Other modes
      # set NoVerifyServerName, under which chronos drops serverName: no SNI is
      # sent, whatever sslSni says.
      let serverName =
        if config.sslMode == sslVerifyFull:
          sslHost
        else:
          sniName(sslHost, config.sslSni)
      # BearSSL copies serverName into a fixed 256-byte buffer, so a longer name
      # fails br_ssl_client_reset. Per host entry, not the shared config: it folds
      # like the IP-literal rejection above.
      if TLSFlags.NoVerifyServerName notin flags and serverName.len >= 256:
        raise newException(
          PgSecurityError,
          "host name (" & $serverName.len &
            " bytes) exceeds the 255-byte limit of the chronos/BearSSL backend",
        )

      # newTLSClientAsyncStream stores these on TLSAsyncStream
      # (clientCertificate/clientPrivateKey) so BearSSL keeps a valid reference
      # for the lifetime of conn.tlsStream — no extra retention on PgConnection
      # is needed (unlike trustAnchorBufs above).
      var clientCert: TLSCertificate
      var clientKey: TLSPrivateKey
      if config.sslCert.len > 0 and config.sslKey.len > 0:
        try:
          clientCert = loadCertificate(config.sslCert)
          clientKey = loadPrivateKey(config.sslKey, config.sslPassword)
        except TLSStreamProtocolError as e:
          # Config-supplied PEM that will not decode is a config fault, same call
          # as `parseTrustAnchors`.
          raise newException(
            PgConfigError, "Failed to load client certificate/key: " & e.msg
          )

      # Advertise ALPN on every TLS connection (libpq 17 parity: SSL_set_alpn_protos
      # is called unconditionally); enforcement stays direct-only below.
      try:
        if config.verifiesServerCert:
          # Both backends gate sslrootcert alike (see `caPath` below): a CA
          # under allow/prefer stays unread, where libpq would verify and, on
          # failure, reconnect in plaintext.
          var parsed =
            if config.sslRootCertSystem:
              let roots = systemRootPem()
              parseTrustAnchors(roots.pem, roots.source)
            else:
              parseTrustAnchors(config.sslRootCert)
          conn.installTlsStream(
            newTLSClientAsyncStream(
              conn.baseReader,
              conn.baseWriter,
              serverName,
              flags = flags,
              minVersion = TLSVersion.TLS12,
              maxVersion = TLSVersion.TLS12,
              trustAnchors = parsed.store,
              alpnProtocols = [PgAlpnProtocol],
              certificate = clientCert,
              privateKey = clientKey,
            ),
            move(parsed.backing),
          )
        else:
          # NoVerifyHost is set, so trust anchors are ignored regardless.
          conn.installTlsStream(
            newTLSClientAsyncStream(
              conn.baseReader,
              conn.baseWriter,
              serverName,
              flags = flags,
              minVersion = TLSVersion.TLS12,
              maxVersion = TLSVersion.TLS12,
              alpnProtocols = [PgAlpnProtocol],
              certificate = clientCert,
              privateKey = clientKey,
            ),
            @[],
          )
      except TLSStreamInitError as e:
        # Covers cert/key decode failures newTLSClientAsyncStream performs itself
        # (e.g. getSignerAlgo), which the loadCertificate/loadPrivateKey wrapping
        # above misses.
        # With no client cert in play there is no config-supplied input left to
        # blame, so it stays a per-connection fault instead of latching the pool.
        if clientCert.isNil:
          raise newException(
            PgConnectionError, "Failed to initialise TLS stream: " & e.msg, e
          )
        raise
          newException(PgConfigError, "Failed to initialise TLS stream: " & e.msg, e)
      try:
        await conn.tlsStream.handshake()
      except AsyncStreamError as e:
        # Folded so no backend exception escapes the PgError contract. Only our
        # X.509 engine's rejection is a security refusal, not the server's alerts.
        if config.verifiesServerCert and e of TLSStreamProtocolError and
            (ref TLSStreamProtocolError)(e).errCode in
            ERR_X509_OK + 1 .. ERR_X509_NOT_TRUSTED:
          raise newException(PgSecurityError, "TLS handshake failed: " & e.msg, e)
        # A broken stream (EOF or reset) is a handshake cut short; error code 0
        # is the engine closing with no TLS error, at the peer's close_notify.
        if not (e of TLSStreamProtocolError):
          raise handshakeCutShort(direct, "TLS handshake failed: " & e.msg, e)
        if (ref TLSStreamProtocolError)(e).errCode == 0:
          raise newException(PgUnavailableError, "TLS handshake failed: " & e.msg, e)
        raise newException(PgConnectionError, "TLS handshake failed: " & e.msg, e)
      if direct:
        assertAlpnPostgres(conn.tlsStream.getSelectedAlpnProtocol())
      if config.sslCertRequired:
        # All stay 0 without a CertificateRequest: BearSSL stores the signature
        # algorithms it knows of those listed (maybe none), then how the
        # certificate it chose to send authenticates.
        let sent = choseClientCert(
          conn.tlsStream.ccontext.authType, conn.tlsStream.ccontext.hashId
        )
        checkClientCertSent(conn.tlsStream.ccontext.hashes != 0 or sent, sent)
      conn.finishTls()
    else:
      let direct = config.sslNegotiation == sslnDirect
      var ctx: SslContext
      var tmpPaths: seq[string]

      proc removeTempPem(p: string) =
        try:
          removeFile(p)
        except OSError as e:
          warnStderr "pg_connection: failed to remove temp SSL file " & p & ": " & e.msg

      # std/net's newContext accepts only file paths, so each PEM is staged as
      # a private temp file (0600, O_EXCL; /dev/shm tmpfs when available) and
      # removed as soon as newContext has loaded it.
      proc writeTempPem(content, prefix: string): string =
        if content.len == 0:
          return ""
        var f: File
        var p: string
        when defined(linux):
          const shm = "/dev/shm"
          if dirExists(shm):
            try:
              (f, p) = createTempFile(prefix, ".pem", dir = shm)
            except CatchableError:
              (f, p) = createTempFile(prefix, ".pem")
          else:
            (f, p) = createTempFile(prefix, ".pem")
        else:
          (f, p) = createTempFile(prefix, ".pem")
        tmpPaths.add(p)
        try:
          f.write(content)
        finally:
          f.close()
        p

      try:
        # Mirrors the chronos branch.
        let caPath =
          if config.verifiesServerCert and not config.sslRootCertSystem:
            writeTempPem(config.sslRootCert, "pg_ca_")
          else:
            ""
        let certPath = writeTempPem(config.sslCert, "pg_cert_")
        let keyPath = writeTempPem(config.sslKey, "pg_key_")

        try:
          # Always CVerifyNone: with CVerifyPeer, newContext preloads the OS CA
          # bundle (and fails outright when none exists), and the later
          # SSL_CTX_load_verify_locations *appends* sslrootcert instead of
          # replacing that store — any Web-PKI-issued cert would then pass
          # verify-ca/verify-full. Peer verification is enabled manually below
          # so only the pinned CA (or, for system, the default paths) is trusted.
          ctx = newContext(verifyMode = CVerifyNone)
        except CatchableError as e:
          raise
            newException(PgConnectionError, "Failed to create SSL context: " & e.msg, e)
        # std/net leaves the range at the library default, whose minimum may
        # be below TLS 1.2.
        discard applyTlsVersionBounds(
          ctx.context, config.sslMinProtocolVersion, config.sslMaxProtocolVersion,
          config.keepsLibSslMin,
        )
        if config.verifiesServerCert:
          SSL_CTX_set_verify(ctx.context, SSL_VERIFY_PEER, nil)

        # Load CA / cert / key ourselves rather than letting `newContext` do it
        # via its `caFile`/`certFile`/`keyFile` parameters: std/net leaks the
        # SSL_CTX it just allocated when a file load fails (raises before
        # returning the SslContext, so no handle to `destroyContext`). Doing it
        # here keeps `ctx` non-nil so the outer `finally` cleans up.
        try:
          if config.sslRootCertSystem:
            # libpq's call for system. A store with no roots still returns 1
            # and fails the handshake's verification instead.
            if sslCtxSetDefaultVerifyPaths == nil:
              raise newException(
                IOError, "libssl does not export SSL_CTX_set_default_verify_paths"
              )
            if sslCtxSetDefaultVerifyPaths(ctx.context) != 1:
              raise newException(
                IOError, formatSslError("could not load system root certificate paths")
              )
          elif caPath.len > 0:
            if SSL_CTX_load_verify_locations(ctx.context, caPath.cstring, nil) != 1:
              raise newException(IOError, "Failed to load CA certificate: " & caPath)
          if certPath.len > 0:
            if SSL_CTX_use_certificate_chain_file(ctx.context, certPath.cstring) != 1:
              raise
                newException(IOError, "Failed to load client certificate: " & certPath)
          if keyPath.len > 0:
            loadClientKey(ctx.context, keyPath, config.sslKey, config.sslPassword)
            if SSL_CTX_check_private_key(ctx.context) != 1:
              raise
                newException(IOError, "Client certificate and private key do not match")
        except CatchableError as e:
          # Every input here comes from the config, so a load failure is a
          # config fault, matching the chronos backend.
          raise newException(
            PgConfigError, "Failed to load client certificate/key or CA: " & e.msg, e
          )

        # newContext has now copied the PEM bytes into the SslContext (OpenSSL
        # decodes and stores them in memory). Drop the on-disk copies before
        # the TLS handshake / connection attempt so a crash during negotiation
        # cannot leave the client private key behind for another process on
        # the same uid. The outer finally still runs for the newContext-failure
        # path (tmpPaths retains entries only until this loop clears it).
        for p in tmpPaths:
          removeTempPem(p)
        tmpPaths.setLen(0)

        # After the removal: a slow CRL read must not keep the key on disk.
        if config.verifiesServerCert and
            (config.sslCrlFile.len > 0 or config.sslCrlDir.len > 0):
          loadCrls(ctx.context, config.sslCrlFile, config.sslCrlDir)

        # Advertise ALPN unconditionally (libpq 17 parity). The missing-symbol
        # path is only fatal for direct mode; traditional mode degrades to no-ALPN.
        if sslCtxSetAlpnProtos != nil:
          let rc =
            sslCtxSetAlpnProtos(ctx.context, PgAlpnWire.cstring, cuint(PgAlpnWire.len))
          if rc != 0:
            let msg =
              "failed to configure ALPN (SSL_CTX_set_alpn_protos returned " & $rc & ")"
            # Direct mode cannot enforce ALPN without it.
            if direct:
              raise newException(PgSecurityError, msg)
            raise newException(PgConnectionError, msg)
        elif direct:
          raise newException(
            PgSecurityError,
            "sslnegotiation=direct: libssl does not export SSL_CTX_set_alpn_protos",
          )

        let hostname = sniName(sslHost, config.sslSni)
        # asyncnet discards SSL_set_tlsext_host_name's result, so a name over
        # OpenSSL's 255-byte limit goes out without SNI (stated in the module doc).
        wrapConnectedSocket(ctx, conn.socket, handshakeAsClient, hostname)
        # asyncnet skips name matching; make OpenSSL enforce it during handshake.
        if config.sslMode == sslVerifyFull:
          enforceVerifyFullIdentity(conn.socket.sslHandle, sslHost)
        # Drive the handshake now so the peer cert is available before SCRAM
        # decides channel binding (asyncnet defers it to the first send/recv).
        let requested = new(bool)
        if config.sslCertRequired:
          checkCertCallbackPresent(config)
          let socket = conn.socket
          sslSetCertCb(socket.sslHandle, noteCertRequest, addr requested[])
          try:
            await driveTlsHandshake(socket, config.verifiesServerCert, direct)
          finally:
            # A renegotiation must not write to `requested` once it is freed.
            # A close during the handshake (a timed-out cancel) freed the SSL.
            if not socket.isClosed:
              sslSetCertCb(socket.sslHandle, nil, nil)
        else:
          await driveTlsHandshake(conn.socket, config.verifiesServerCert, direct)
        if direct:
          assertAlpnPostgres(getSelectedAlpnOpenssl(conn.socket.sslHandle))
        if config.sslCertRequired:
          # As in libpq, a loaded certificate counts as sent.
          checkClientCertSent(requested[], sent = true)
        conn.sslEnabled = true
        # Server certificate DER for SCRAM-SHA-256-PLUS channel binding. When
        # unavailable, the cause is kept for authentication to report.
        if sslGetPeerCertificate == nil:
          conn.setServerCertMissing(
            "libssl exports neither SSL_get1_peer_certificate nor SSL_get_peer_certificate"
          )
        elif x509Free == nil:
          conn.setServerCertMissing("libcrypto does not export X509_free")
        else:
          let peerCert = sslGetPeerCertificate(conn.socket.sslHandle)
          if peerCert == nil:
            conn.setServerCertMissing("OpenSSL returned no server certificate")
          else:
            try:
              let derStr = i2d_X509(peerCert)
              if derStr.len > 0:
                conn.setServerCertDer(toBytes(derStr))
              else:
                conn.setServerCertMissing("server certificate DER encoding is empty")
            finally:
              x509Free(peerCert)
      finally:
        # asyncnet doesn't free the SslContext (no =destroy on std/net's type).
        # SSL_new inside wrapConnectedSocket takes its own ref, so destroying
        # here on both success and failure balances newContext without freeing
        # the SSL's copy — the socket's SSL_free drops that one on close.
        if ctx != nil:
          ctx.destroyContext()
        # Fallback cleanup for the newContext-failure path — on success we
        # already removed the files above and cleared tmpPaths. Failures are
        # surfaced (not silently dropped) because tmpPaths may contain the
        # client private key PEM — leaving it around would be a footgun.
        for p in tmpPaths:
          removeTempPem(p)

when hasTls:
  proc readsForkFailure(conn: PgConnection, first: string): Future[bool] {.async.} =
    ## Whether the pre-3.0 error text after an 'E' reply, ``first`` of it
    ## already read, is a failed fork's. Reads only while it still matches.
    var text = first
    while text.len < ForkFailureText.len and ForkFailureText.startsWith(text):
      let want = ForkFailureText.len - text.len
      var chunk: string
      try:
        when hasChronos:
          chunk = newString(want)
          chunk.setLen(await conn.transport.readOnce(addr chunk[0], want))
        else:
          chunk = await conn.socket.recv(want)
      except CancelledError as e:
        raise e
      except CatchableError:
        return false
      if chunk.len == 0:
        return false
      text.add(chunk)
    text.startsWith(ForkFailureText)

proc negotiateSSL*(conn: PgConnection, config: ConnConfig, sslHost: string) {.async.} =
  ## Negotiate TLS (SSLRequest or Direct). ``sslHost`` is cert verification name.
  ## Only ``prefer`` falls back to plaintext on 'N', and not with
  ## ``sslCertRequired`` (``PgSecurityError``); without TLS in this build,
  ## ``prefer`` and ``allow`` return at once (a notice only if a client
  ## certificate, a TLS version bound or a CRL is configured).
  ## Downgrade and fallback notices (plaintext fallback, dropped client
  ## certificate, unused CRL) go to stderr only; no tracer event is emitted (full
  ## list in the ``async_postgres`` module doc).
  ## Raises ``PgConfigError`` on an invalid config, ``PgProtocolError`` on a
  ## reply the server must not send, ``PgSecurityError`` on a security refusal
  ## (data trailing 'S' included), and ``PgConnectionError`` otherwise.
  # `connect` already validates; repeated because this proc is exported and a
  # direct caller must not bypass the checks (e.g. chronos drops a lone `sslCert`).
  if config.sslMode == sslDisable:
    raise
      newException(PgConfigError, "negotiateSSL requires sslmode other than disable")
  validateClientCertConfig(config)
  validateRootCertConfig(config)
  validateDirectSslCompatible(config)
  validateTlsConfig(config)
  # TLS is negotiated here, whatever `config.hosts` lists or the sslmode.
  checkSslVersionOrder(config)
  checkSslMinProtocolSupported(config)
  checkSslCrlSupported(config)
  when not hasTls:
    # Only prefer and allow get here: plaintext without an SSLRequest.
    if config.explicitClientCert:
      warnStderr "pg_connection: client certificate will NOT be sent: this build has no TLS (compile with -d:ssl)"
    if config.sslMinProtocolVersion.isSome or config.sslMaxProtocolVersion.isSome:
      warnStderr "pg_connection: the TLS version bounds have no effect, connecting in plaintext: this build has no TLS (compile with -d:ssl)"
    if config.sslCrlFile.len > 0 or config.sslCrlDir.len > 0:
      warnStderr "pg_connection: sslcrl/sslcrldir is NOT checked, connecting in plaintext: this build has no TLS (compile with -d:ssl)"
    return
  else:
    validateVerifyFullHost(config, sslHost)

    if config.sslNegotiation == sslnDirect:
      await establishTls(conn, config, sslHost)
      return

    let sslReq = encodeSSLRequest()
    var respChar: char
    var extraBytesBuffered = false
      ## The reply read pulled in bytes past the reply byte, which the server
      ## must not send.
    var afterReply = ""
      ## What the reply read took past the reply byte: an 'E' text's start.

    when hasChronos:
      # Folded like every other read/write: `negotiateSSL` is exported, so a raw
      # backend transport type must not escape the `PgError` contract here.
      try:
        discard await conn.transport.write(sslReq)
      except CancelledError as e:
        raise e
      except CatchableError as e:
        conn.raiseTransportFailure("negotiateSSL: SSLRequest", e)
      # Two bytes: chronos drains the whole segment beyond MSG_PEEK's reach, so a
      # trailing byte must show up here. `readOnce` never waits for the second.
      # On Windows its posted read takes later segments too, leaving this the
      # only check, as in libpq; bytes it misses after 'S' fail the handshake.
      var response: array[2, byte]
      var n: int
      try:
        n = await conn.transport.readOnce(addr response[0], 2)
      except CancelledError as e:
        raise e
      except CatchableError as e:
        conn.raiseTransportFailure("negotiateSSL: SSL response", e)
      if n == 0:
        raise
          newException(PgUnavailableError, "Connection closed during SSL negotiation")
      respChar = char(response[0])
      extraBytesBuffered = n > 1
      if n > 1:
        afterReply.add(char(response[1]))
    elif hasAsyncDispatch:
      # see the chronos arm for why the exchange is folded
      try:
        await conn.socket.sendRawBytes(sslReq)
      except CancelledError as e:
        raise e
      except CatchableError as e:
        conn.raiseTransportFailure("negotiateSSL: SSLRequest", e)
      # Unbuffered socket: trailing bytes stay in the kernel for
      # `socketHasPendingData`.
      var respStr: string
      try:
        respStr = await conn.socket.recv(1)
      except CancelledError as e:
        raise e
      except CatchableError as e:
        conn.raiseTransportFailure("negotiateSSL: SSL response", e)
      if respStr.len == 0:
        raise
          newException(PgUnavailableError, "Connection closed during SSL negotiation")
      respChar = respStr[0]

    case respChar
    of 'S':
      # Pre-TLS bytes are a MITM injection (CVE-2021-23214 family); libpq rejects too.
      if extraBytesBuffered or conn.socketHasPendingData():
        raise newException(
          PgSecurityError,
          "Received unencrypted data after SSL response (possible man-in-the-middle)",
        )
      await establishTls(conn, config, sslHost)
    of 'N':
      # Checked before sslMode so every mode reports the violation. Still a
      # security refusal when TLS is required: the 'N' itself may be forged.
      let tlsRequired = config.sslMode in {sslRequire, sslVerifyCa, sslVerifyFull}
      if extraBytesBuffered or conn.socketHasPendingData():
        const msg = "Received data after SSL refusal"
        if tlsRequired or config.sslCertRequired:
          raise newException(PgSecurityError, msg)
        raise newException(PgProtocolError, msg)
      if tlsRequired:
        raise newException(PgSecurityError, "Server does not support SSL")
      if config.sslMode == sslAllow:
        # This leg runs alone when auth needs TLS: refuse it as prefer would.
        if config.channelBinding == cbRequire:
          raise newException(
            PgSecurityError,
            "channel binding is required, but server does not support SSL",
          )
        if config.requireAuth == {amScramSha256Plus}:
          raise newException(
            PgSecurityError,
            "require_auth allows only SCRAM-SHA-256-PLUS, but server does not support SSL",
          )
        raise newException(PgConnectionError, "Server does not support SSL")
      if config.sslCertRequired:
        raise newException(
          PgSecurityError, "sslcertmode=require, but server does not support SSL"
        )
      # sslPrefer: a forged 'N' downgrades to plaintext; sslRequire+ prevents it.
      warnStderr "pg_connection: SSL refused by server, falling back to plaintext (sslmode=prefer)"
      if config.explicitClientCert:
        # Make the silent mTLS drop observable on the plaintext fallback.
        warnStderr "pg_connection: client certificate will NOT be sent over the plaintext fallback connection"
    of 'E':
      # A failed fork or a server predating SSL. As in libpq, the text is not
      # shown: the server is not authenticated yet.
      const msg = "server sent an error response during SSL exchange"
      if await conn.readsForkFailure(afterReply):
        raise newException(PgUnavailableError, msg)
      raise newException(PgConnectionError, msg)
    else:
      # Peer-controlled byte: escape it like the ALPN errors above.
      raise newException(
        PgProtocolError, "Unexpected SSL response '" & ($respChar).escape("", "") & "'"
      )
