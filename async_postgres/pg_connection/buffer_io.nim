## Transport-layer message I/O.
##
## - sendBuf management and raw sends
## - Synchronous backend-message parsing (`nextMessage`) and the async wrapper
##   `recvMessage`
## - Background read watch for COPY IN early-error detection (`RecvWatch`)
## - Transport teardown (`closeTransport`)
## - TCP keepalive / TCP_NODELAY socket options
## - The `requirepeer` check (`checkPeer`)
## - Host helpers (`unixSocketPath`, `getHosts`) and dialing
##   (`resolveTargets`, `dialTargets`, `socketError`, `oneLine`); a name is
##   looked up on a thread, one per name and port in flight, as `getaddrinfo`
##   blocks
## - `makeCopyOutCallback` / `makeCopyInCallback` cross-backend templates
##
## The receive buffer and its fills live in `types` with the private
## `recvBuf` / `recvBufStart` pair they move.
##
## The host helpers and `makeCopy*` templates are re-exported through
## `pg_connection.nim`; the message-parsing and send machinery stays here for
## sibling modules and tests. Depends only on `types.nim`, `conf_files.nim` and
## the protocol/error/backend abstraction modules.
##
## Internal module: not part of the public API. Import the `pg_connection` hub instead.

import std/[options, strutils]
when compileOption("threads"):
  import std/[sequtils, tables, typedthreads]
when defined(posix):
  import std/posix

import ../[async_backend, pg_errors, pg_gensym, pg_protocol]
import types
when defined(posix):
  import conf_files

when hasChronos:
  import chronos/streams/tlsstream
  when compileOption("threads"):
    import chronos/threadsync
  when defined(windows):
    from chronos/osdefs import Sockaddr_storage, SockLen
elif hasAsyncDispatch:
  import std/asyncnet
  from std/nativesockets import
    Domain, SockType, Protocol, `==`, toKnownDomain, getAddrString, getSockOptInt
  when defined(posix):
    from std/oserrors import OSErrorCode, newOSError, osLastError

when defined(posix):
  # POSIX socket option constants (used by liveness probes and TCP keepalive)
  var TCP_NODELAY {.importc, header: "<netinet/tcp.h>".}: cint
  var MSG_DONTWAIT {.importc, header: "<sys/socket.h>".}: cint
elif defined(windows):
  from std/winlean import nil
  from std/oserrors import nil

  # winsock2.h values winlean lacks
  const
    WSAENOBUFS = 10055'i32
    IpprotoTcp = 6.cint
    SockStream = 1.cint
    AiNumericHost = 4.cint

type
  RecvWatch* = ref object
    ## Background read watch for unsolicited messages during send (at most one).
    ##
    ## Settle it (``take`` + ``await``, or ``cancel``) before reusing the normal
    ## recv path: an unsettled read shares ``recvBuf`` with whatever runs next.
    fut: Future[void]

  SocketPeek = enum
    ## Outcome of a single non-blocking `MSG_PEEK` byte probe of a socket.
    spData ## bytes are readable in the kernel buffer (`recv` > 0)
    spClosed ## peer has closed: FIN/RST observed (`recv` == 0)
    spIdle ## socket alive with no data ready (`EAGAIN`/`EWOULDBLOCK`)
    spTransient ## transient kernel resource exhaustion (`ENOMEM`/`ENOBUFS`)
    spError ## any other `recv` error
    spUnavailable ## no transport handle

  IdleProbe* = enum
    ## What `idleProbe` sees of a connection parked at ReadyForQuery.
    ipQuiet ## nothing arrived since and no FIN/RST observed
    ipActivity ## bytes arrived since, unread in `recvBuf` or the kernel
    ipDead ## FIN/RST observed

# Host / address helpers

proc unixSocketPath*(host: string, port: int): string =
  ## Build the libpq-compatible Unix socket file path: ``{dir}/.s.PGSQL.{port}``.
  host & "/.s.PGSQL." & $port

proc getHosts*(config: ConnConfig): seq[HostEntry] =
  ## Return the list of hosts to try. If `hosts` is populated, return it;
  ## otherwise synthesize a single entry from `host`/`port`. Each `host` goes
  ## through `effectiveHost`, so errors and traces show the name verified, not
  ## a `127.0.0.1` default left behind by a later `hostaddr`.
  result =
    if config.hosts.len > 0:
      config.hosts
    else:
      @[
        HostEntry(
          host: config.host,
          hostaddr: config.hostaddr,
          port: if config.port == 0: 5432 else: config.port,
        )
      ]
  for entry in result.mitems:
    entry.host = entry.effectiveHost

# Dialing

const AsyncTracebackMarker = "\nAsync traceback:"
  ## Header asyncdispatch prepends to its injected traceback.

proc oneLine*(msg: string): string =
  ## Collapse `msg` to one line, dropping the asyncdispatch traceback.
  ## Cuts at the traceback marker so server DETAIL/HINT lines survive,
  ## joined with " | ".
  let cut = msg.find(AsyncTracebackMarker)
  let body =
    if cut >= 0:
      msg[0 ..< cut]
    else:
      msg
  var parts: seq[string]
  for line in body.splitLines():
    let stripped = line.strip()
    if stripped.len > 0:
      parts.add(stripped)
  parts.join(" | ")

type DialFailure = tuple[target: string, err: ref CatchableError]

when defined(posix):
  proc isTransientErrno(code: int32): bool {.raises: [].} =
    ## Whether an OS error may clear (``ENOENT``: a Unix socket not created yet).
    # Qualified: chronos exports same-named OSErrorCode constants. A proc, not
    # a func: macOS's posix errno constants are importc vars, not consts.
    code in [
      posix.ECONNREFUSED, posix.ECONNRESET, posix.ECONNABORTED, posix.ETIMEDOUT,
      posix.EHOSTUNREACH, posix.ENETUNREACH, posix.ENETDOWN, posix.EADDRNOTAVAIL,
      posix.EPIPE, posix.EAGAIN, posix.ENOENT, posix.EMFILE, posix.ENFILE,
      posix.ENOBUFS, posix.ENOMEM,
    ]

proc isTransientDial(e: ref CatchableError): bool {.raises: [].} =
  ## Whether a failed connect or send may succeed later.
  var code: int32
  when hasChronos:
    if e of TransportTooManyError: # EMFILE and the like, its code not kept
      return true
    if not (e of TransportOsError):
      return false
    code = int32((ref TransportOsError)(e).code)
  else:
    if not (e of OSError):
      return false
    code = (ref OSError)(e).errorCode
  when defined(posix):
    isTransientErrno(code)
  else:
    discard code # Windows' connect error codes are not mapped.
    true

proc dialError(failures: openArray[DialFailure]): ref PgConnectionError {.raises: [].} =
  ## One error for every address that failed, the last as ``parent``: a
  ## ``PgUnavailableError`` when any of them may clear.
  var msg = ""
  var transient = false
  for i, f in failures:
    transient = transient or isTransientDial(f.err)
    if failures.len == 1:
      msg = oneLine(f.err.msg)
    else:
      if i > 0:
        msg.add("; ")
      msg.add(f.target & ": " & oneLine(f.err.msg))
  if transient:
    (ref PgUnavailableError)(msg: msg, parent: failures[^1].err)
  else:
    (ref PgConnectionError)(msg: msg, parent: failures[^1].err)

func lookupFailed(host, reason: string): string =
  ## A failed lookup of ``host``, worded alike on every platform.
  "Could not resolve host " & host & ": " & reason

proc unresolved(host: string): ref PgConnectionError =
  newException(PgUnavailableError, lookupFailed(host, "no addresses"))

when defined(posix):
  type AddrList = ptr posix.AddrInfo
else:
  type AddrList = ptr winlean.AddrInfo

type Lookup = object ## One ``getaddrinfo`` outcome.
  rc: cint
  sysErr: cint ## ``errno`` for ``EAI_SYSTEM``, read on the calling thread
  list: AddrList ## to free with ``freeList``

proc gai(host, service: cstring, numeric: bool): Lookup {.raises: [], gcsafe.} =
  ## ``host``'s TCP addresses; ``numeric``: parse a literal address, no resolver.
  when defined(posix):
    var hints: posix.AddrInfo
    if numeric:
      hints.ai_flags = posix.AI_NUMERICHOST
    hints.ai_family = posix.AF_UNSPEC
    hints.ai_socktype = posix.SOCK_STREAM
    hints.ai_protocol = posix.IPPROTO_TCP
    result.rc = posix.getaddrinfo(host, service, addr hints, result.list)
    if result.rc == posix.EAI_SYSTEM:
      result.sysErr = posix.errno
  else:
    var hints: winlean.AddrInfo
    if numeric:
      hints.ai_flags = AiNumericHost
    hints.ai_family = winlean.AF_UNSPEC
    hints.ai_socktype = SockStream
    hints.ai_protocol = IpprotoTcp
    # Its return is the WSA error code.
    result.rc = winlean.getaddrinfo(host, service, addr hints, result.list)

proc freeList(list: AddrList) =
  when defined(posix):
    posix.freeAddrInfo(list)
  else:
    winlean.freeAddrInfo(list)

proc lookupError(host: string, found: Lookup): ref PgConnectionError =
  ## ``found``'s failure. An unknown name is transient: it may be a container
  ## not registered yet.
  when defined(posix):
    let reason =
      if found.rc == posix.EAI_SYSTEM:
        $posix.strerror(found.sysErr)
      else:
        $posix.gai_strerror(found.rc)
    let msg = lookupFailed(host, reason)
    if found.rc in [
      posix.EAI_FAIL, posix.EAI_FAMILY, posix.EAI_SOCKTYPE, posix.EAI_SERVICE,
      posix.EAI_BADFLAGS,
    ] or (found.rc == posix.EAI_SYSTEM and not isTransientErrno(found.sysErr)):
      return newException(PgConnectionError, msg)
    newException(PgUnavailableError, msg)
  else:
    const WSANO_RECOVERY = 11003 # as EAI_FAIL
    let msg =
      lookupFailed(host, oneLine(oserrors.osErrorMsg(oserrors.OSErrorCode(found.rc))))
    if found.rc == WSANO_RECOVERY:
      return newException(PgConnectionError, msg)
    newException(PgUnavailableError, msg)

when compileOption("threads"):
  type LookupJob = object
    ## A lookup on a thread of its own. Kept on the loop's thread until that
    ## thread is joined; the thread writes only ``found``.
    host, service: string
    found: Lookup
    thread: Thread[ptr LookupJob]
    when hasChronos:
      signal: ThreadSignalPtr
    else:
      event: AsyncEvent

  var threadGai:
    proc(host, service: cstring, numeric: bool): Lookup {.nimcall, raises: [], gcsafe.} =
    gai ## What a lookup thread runs; tests stall it.

  proc runLookup(job: ptr LookupJob) {.thread, raises: [].} =
    job.found = threadGai(cstring(job.host), cstring(job.service), numeric = false)
    when hasChronos:
      discard job.signal.fireSync()
    else:
      try:
        job.event.trigger()
      except CatchableError:
        discard

  proc reap(job: ref LookupJob) =
    ## Join ``job``'s thread and release its signal.
    joinThread(job.thread)
    when defined(windows):
      # joinThread leaves the handle open.
      discard winlean.closeHandle(job.thread.handle)
    when hasChronos:
      discard job.signal.close()
    else:
      try:
        job.event.close()
      except CatchableError:
        discard

  proc unstarted(host: string, e: ref CatchableError): ref PgConnectionError =
    ## A lookup thread or its signal that could not be made.
    (ref PgUnavailableError)(msg: lookupFailed(host, oneLine(e.msg)), parent: e)

  when hasChronos:
    proc startLookup(job: ref LookupJob, landed: proc() {.gcsafe, raises: [].}) =
      ## Run ``job`` on a thread of its own; once it reports, join it and run
      ## ``landed`` on the loop.
      let signal = ThreadSignalPtr.new()
      if signal.isErr:
        raise newException(PgUnavailableError, lookupFailed(job.host, signal.error))
      job.signal = signal.get
      try:
        createThread(job.thread, runLookup, addr job[])
      except ResourceExhaustedError as e:
        discard job.signal.close()
        raise unstarted(job.host, e)
      job.signal.wait().addCallback(
        proc(udata: pointer) {.gcsafe, raises: [].} =
          # A failed wait leaves reap to join the blocking way.
          reap(job)
          landed()
      )

  else:
    proc startLookup(job: ref LookupJob, landed: proc() {.gcsafe.}) =
      ## Run ``job`` on a thread of its own; once it reports, join it and run
      ## ``landed`` on the loop.
      try:
        job.event = newAsyncEvent()
      except CatchableError as e:
        raise unstarted(job.host, e)
      # Before the thread starts: a failure here leaves no thread to wait out.
      try:
        job.event.addEvent(
          proc(fd: AsyncFD): bool =
            # Once the dispatcher is done with the event, which reap closes.
            callSoon(
              proc() =
                reap(job)
                landed()
            )
            true
        )
      except CatchableError as e:
        when defined(windows):
          # addEvent has closed the handle; only the event's memory is left.
          deallocShared(cast[pointer](job.event))
        else:
          try:
            job.event.close()
          except CatchableError:
            discard
        raise unstarted(job.host, e)
      try:
        createThread(job.thread, runLookup, addr job[])
      except ResourceExhaustedError as e:
        # Still registered, a closed event's number could be reused: a failed
        # unregister leaves it open.
        try:
          job.event.unregister()
          job.event.close()
        except CatchableError:
          discard
        raise unstarted(job.host, e)

when hasChronos:
  type
    DialStream* = StreamTransport
    Dialed* = tuple[stream: DialStream, target: DialTarget]
      ## A connected stream and the address it reached.

  func shown*(t: DialTarget): string =
    ## ``t`` as error messages name it.
    if t.family == AddressFamily.Unix:
      $t
    else:
      t.host

  proc unixTargets(host: string, port: int): seq[DialTarget] =
    ## The Unix socket ``host`` names.
    when defined(posix):
      try:
        @[initTAddress(unixSocketPath(host, port))]
      except TransportAddressError as e:
        raise (ref PgConnectionError)(msg: e.msg, parent: e)
    else:
      raise newException(
        PgConnectionError, "Unix sockets are not supported on this platform"
      )

  proc ipTargets(list: AddrList, port: int): seq[DialTarget] =
    ## ``list``'s IP addresses in order, each once; they carry ``port`` already.
    var it = list
    while it != nil:
      var ta: TransportAddress
      fromSAddr(cast[ptr Sockaddr_storage](it.ai_addr), SockLen(it.ai_addrlen), ta)
      if ta.family in {AddressFamily.IPv4, AddressFamily.IPv6} and ta notin result:
        result.add(ta)
      it = it.ai_next

  proc dialTargets*(
      targets: seq[DialTarget], userTimeout = 0
  ): Future[Dialed] {.async.} =
    ## Connect to the first of ``targets`` that accepts, as libpq does.
    ## ``userTimeout`` (ms, Linux only) bounds each TCP handshake, as
    ## ``TCP_USER_TIMEOUT`` set before ``connect`` does in libpq.
    if targets.len == 0:
      raise newException(ValueError, "dialTargets: no address to dial")
    var failures: seq[DialFailure]
    for t in targets:
      try:
        let dialing = connect(t)
        when defined(linux):
          # chronos opens the socket inside `connect`, out of reach of
          # setsockopt; time the handshake out as the kernel would. It checks
          # only when a SYN retransmit is due, the first after 1s.
          if userTimeout > 0 and t.family != AddressFamily.Unix:
            let bound = milliseconds(max(userTimeout, 1000))
            try:
              return (stream: await dialing.wait(bound), target: t)
            except AsyncTimeoutError:
              let code = OSErrorCode(posix.ETIMEDOUT)
              let e = (ref TransportOsError)(msg: osErrorMsg(code), code: code)
              failures.add((t.shown, (ref CatchableError)(e)))
              continue
        return (stream: await dialing, target: t)
      except TransportError as e:
        failures.add((t.shown, (ref CatchableError)(e)))
    raise dialError(failures)

elif hasAsyncDispatch:
  type
    DialStream* = AsyncSocket
    Dialed* = tuple[stream: DialStream, target: DialTarget]
      ## A connected stream and the address it reached.

  when defined(posix):
    template posixFd*(s: AsyncSocket): posix.SocketHandle =
      ## ``s``'s descriptor as posix's ``SocketHandle``.
      when defined(nimdoc):
        # nim doc takes nativesockets' Windows branch, so getFd is winlean's.
        posix.SocketHandle(s.getFd())
      else:
        s.getFd()

  func shown*(t: DialTarget): string =
    ## ``t`` as error messages name it.
    if t.domain == Domain.AF_INET6:
      "[" & t.address & "]"
    else:
      t.address

  func `==`(a, b: DialTarget): bool =
    # Not `sa`: the text names the address, zone included.
    a.domain == b.domain and a.address == b.address and a.port == b.port

  proc unixTargets(host: string, port: int): seq[DialTarget] =
    ## The Unix socket ``host`` names.
    when defined(posix):
      var t: DialTarget
      t.domain = Domain.AF_UNIX
      t.address = unixSocketPath(host, port)
      t.port = Port(port)
      @[t]
    else:
      raise newException(
        PgConnectionError, "Unix sockets are not supported on this platform"
      )

  proc ipTargets(list: AddrList, port: int): seq[DialTarget] =
    ## ``list``'s IP addresses in order, each once.
    var it = list
    when defined(posix):
      while it != nil:
        var t: DialTarget
        t.port = Port(port)
        if it.ai_family == posix.AF_INET:
          t.domain = Domain.AF_INET
          copyMem(addr t.sa, it.ai_addr, it.ai_addrlen)
          t.saLen = it.ai_addrlen
        elif it.ai_family == posix.AF_INET6:
          let sa6 = cast[ptr Sockaddr_in6](it.ai_addr)
          if posix.IN6_IS_ADDR_V4MAPPED(addr sa6.sin6_addr) != 0:
            # Dial the IPv4 it names: an AF_INET6 socket may be v6-only.
            var sa4: Sockaddr_in
            sa4.sin_family = typeof(sa4.sin_family)(posix.AF_INET)
            sa4.sin_port = sa6.sin6_port
            copyMem(addr sa4.sin_addr, addr sa6.sin6_addr.s6_addr[12], 4)
            t.domain = Domain.AF_INET
            copyMem(addr t.sa, addr sa4, sizeof(sa4))
            t.saLen = SockLen(sizeof(sa4))
          else:
            t.domain = Domain.AF_INET6
            copyMem(addr t.sa, it.ai_addr, it.ai_addrlen)
            t.saLen = it.ai_addrlen
        else:
          it = it.ai_next
          continue
        # nim doc builds nativesockets on winlean: name its types.
        t.address = getAddrString(cast[ptr nativesockets.SockAddr](addr t.sa))
        if t.domain == Domain.AF_INET6:
          # The text form drops a link-local address's zone; keep it.
          let scope = cast[ptr Sockaddr_in6](addr t.sa).sin6_scope_id
          if scope != 0:
            t.address.add("%" & $scope)
        if t notin result:
          result.add(t)
        it = it.ai_next
    else:
      while it != nil:
        let known = toKnownDomain(it.ai_family)
        if known.isSome and known.get in {Domain.AF_INET, Domain.AF_INET6}:
          var domain = known.get
          let ip = getAddrString(it.ai_addr)
          if domain == Domain.AF_INET6 and ':' notin ip:
            # getAddrString unmaps ::ffff:a.b.c.d; dial the IPv4 it names.
            domain = Domain.AF_INET
          let t: DialTarget = (domain: domain, address: ip, port: Port(port))
          if t notin result:
            result.add(t)
        it = it.ai_next

  when defined(posix):
    proc connectResolved(sock: AsyncSocket, t: DialTarget): Future[void] =
      ## Connect ``sock`` to ``t``'s resolved address, with no second lookup.
      let fut = newFuture[void]("connectResolved")
      result = fut

      proc onWritable(fd: AsyncFD): bool =
        let err =
          nativesockets.SocketHandle(fd).getSockOptInt(cint(SOL_SOCKET), cint(SO_ERROR))
        if err == 0:
          fut.complete()
        elif err == EINTR:
          return false
        else:
          fut.fail(newOSError(OSErrorCode(err)))
        true

      var sa = t.sa
      if posix.connect(sock.posixFd, cast[ptr SockAddr](addr sa), t.saLen) == 0:
        fut.complete()
      else:
        let err = osLastError()
        if err.int32 in [EINTR, EINPROGRESS]:
          addWrite(AsyncFD(sock.getFd), onWritable)
        else:
          fut.fail(newOSError(err))

  proc dialTargets*(
      targets: seq[DialTarget], userTimeout = 0
  ): Future[Dialed] {.async.} =
    ## Connect to the first of ``targets`` that accepts, as libpq does.
    ## ``userTimeout`` (ms, Linux only) is set as ``TCP_USER_TIMEOUT`` before
    ## ``connect``, as libpq does, so it bounds the handshake too.
    if targets.len == 0:
      raise newException(ValueError, "dialTargets: no address to dial")
    var failures: seq[DialFailure]
    for t in targets:
      var sock: AsyncSocket
      try:
        if t.domain == Domain.AF_UNIX:
          when defined(posix):
            sock = newAsyncSocket(
              Domain.AF_UNIX,
              SockType.SOCK_STREAM,
              Protocol.IPPROTO_IP,
              buffered = false,
            )
            await sock.connectUnix(t.address)
          else:
            raiseAssert "resolveTargets yields AF_UNIX on POSIX only"
        else:
          sock = newAsyncSocket(
            t.domain, SockType.SOCK_STREAM, Protocol.IPPROTO_TCP, buffered = false
          )
          when defined(linux):
            if userTimeout > 0:
              var v = cint(userTimeout)
              if setsockopt(
                sock.posixFd,
                cint(posix.IPPROTO_TCP),
                TCP_USER_TIMEOUT,
                addr v,
                sizeof(v).SockLen,
              ) < 0:
                # A config fault, not this address's: every one would fail.
                raise newException(
                  PgConnectionError,
                  "Failed to set TCP_USER_TIMEOUT: " & $strerror(errno),
                )
          when defined(posix):
            await sock.connectResolved(t)
          else:
            await sock.connect(t.address, t.port)
        return (stream: sock, target: t)
      except CatchableError as e:
        if sock != nil:
          sock.close()
        if not (e of OSError):
          raise e
        failures.add((t.shown, e))
    raise dialError(failures)

proc targetsOf(found: Lookup, host: string, port: int): seq[DialTarget] =
  ## ``found``'s addresses; the caller frees its list.
  if found.rc != 0:
    raise lookupError(host, found)
  result = ipTargets(found.list, port)
  if result.len == 0:
    raise unresolved(host)

when compileOption("threads"):
  type LookupFlight = ref object ## A name's lookup in flight.
    waiters: seq[Future[seq[DialTarget]]]

  var flights {.threadvar.}: Table[(string, int), LookupFlight]

  proc land(
      found: Lookup, host: string, port: int, waiters: seq[Future[seq[DialTarget]]]
  ) =
    ## Hand ``found`` to each call still waiting, then free its list.
    for w in waiters:
      if not w.finished:
        # Per waiter: a raise rewrites its error's trace, so none is shared.
        try:
          w.complete(targetsOf(found, host, port))
        except CatchableError as e:
          w.fail(e)
    if found.rc == 0:
      freeList(found.list)

  proc lookupShared(host: string, port: int): Future[seq[DialTarget]] =
    ## What the name ``host`` resolves to, from the lookup in flight for it or
    ## a new one: retries and concurrent dials share one thread. A call that
    ## stops waiting leaves the lookup running for the next.
    result = newFuture[seq[DialTarget]]("lookupShared")
    let key = (host, port)
    let flying = flights.getOrDefault(key)
    if flying != nil:
      # Retries against a slow lookup would pile up the calls that gave up.
      flying.waiters.keepItIf(not it.finished)
      flying.waiters.add(result)
      return
    let job = (ref LookupJob)(host: host, service: $port)
    let flight = LookupFlight(waiters: @[result])
    startLookup(
      job,
      proc() =
        flights.del(key)
        land(job.found, host, port, flight.waiters),
    )
    flights[key] = flight

proc resolveTargets*(
    host: string, port: int, timeout = ZeroDuration
): Future[seq[DialTarget]] {.async.} =
  ## What ``host`` names: its Unix socket, or each address it resolves to in
  ## the resolver's order. A lookup past ``timeout`` (zero, negative or
  ## unbounded: none) fails with ``AsyncTimeoutError``; without threads it
  ## blocks, unbounded.
  if isUnixSocket(host):
    return unixTargets(host, port)
  # A literal address is read here; a name is looked up on a thread, as the
  # resolver blocks (without threads, here too). `lookupShared` is a plain
  # future, not an async proc: an extra future layer delays a pump's
  # cancellation by a tick (see `attemptHostTimed`).
  let service = $port
  when compileOption("threads"):
    let found = gai(cstring(host), cstring(service), numeric = true)
    if found.rc != 0:
      let resolving = lookupShared(host, port)
      if timeout <= ZeroDuration or timeout.isUnbounded:
        return await resolving
      try:
        return await resolving.wait(timeout)
      except AsyncTimeoutError as e:
        when not hasChronos:
          # Not cancelled without chronos: finished, its flight drops it.
          if not resolving.finished:
            resolving.fail(newException(AsyncTimeoutError, "Timeout"))
        raise newException(
          AsyncTimeoutError, lookupFailed(host, "no answer within " & $timeout), e
        )
  else:
    let found = gai(cstring(host), cstring(service), numeric = false)
  try:
    result = targetsOf(found, host, port)
  finally:
    if found.rc == 0:
      freeList(found.list)

proc socketError*(e: ref CatchableError): ref PgConnectionError =
  ## A failed connect or send, classified as a dial is.
  dialError([("", e)])

# COPY callback factories (cross-backend)

template makeCopyOutCallback*(body: untyped): CopyOutCallback =
  ## Create a ``CopyOutCallback`` that works with both asyncdispatch and chronos.
  ## Inside ``body``, the current chunk is available as ``data: sink seq[byte]``.
  ##
  ## .. code-block:: nim
  ##   var chunks: seq[seq[byte]]
  ##   let cb = makeCopyOutCallback:
  ##     chunks.add(data)
  makeAsyncSinkByteCallback(CopyOutCallback, body)

template makeCopyInCallback*(body: untyped): CopyInCallback =
  ## Create a ``CopyInCallback`` that works with both asyncdispatch and chronos.
  ## ``body`` must evaluate to ``seq[byte]``. Return an empty seq to signal completion.
  ##
  ## .. code-block:: nim
  ##   var idx = 0
  ##   let rows = @["1\tAlice\n".toBytes(), "2\tBob\n".toBytes()]
  ##   let cb = makeCopyInCallback:
  ##     if idx < rows.len:
  ##       let chunk = rows[idx]
  ##       inc idx
  ##       chunk
  ##     else:
  ##       newSeq[byte]()
  makeAsyncSeqByteCallback(CopyInCallback, body)

# Notification / notice dispatch lives in ``types`` with the queue fields.

# Raw send helpers (asyncdispatch only)

when hasAsyncDispatch:
  proc sendRawData*(socket: AsyncSocket, p: pointer, len: int): Future[void] =
    ## Send raw bytes via asyncdispatch socket. Copies data into a string once.
    if len == 0:
      var fut = newFuture[void]("sendRawData")
      fut.complete()
      return fut
    var s = newString(len)
    copyMem(addr s[0], p, len)
    # No SafeDisconn: it passes EPIPE/ECONNRESET off as a completed send.
    socket.send(move s, {})

  proc sendRawBytes*(socket: AsyncSocket, data: seq[byte]): Future[void] =
    ## Send ``seq[byte]`` via asyncdispatch socket.
    if data.len == 0:
      var fut = newFuture[void]("sendRawBytes")
      fut.complete()
      return fut
    sendRawData(socket, addr data[0], data.len)

# Receive buffer management
#
# ``compactRecvBuf`` / ``fillRecvBuf`` / ``fillRecvBufDetached`` live in
# ``types`` with the private fields they move as a pair.

proc checkPinnedParamStatus(
    conn: PgConnection, name, value: string
) {.raises: [PgProtocolError].} =
  ## Close the connection on a report the decoders cannot follow: a non-UTF8
  ## ``client_encoding``, or a ``DateStyle`` output style other than ISO (a
  ## field order change alone is harmless). Detected after the fact; a change
  ## reverted within one query (a function's ``SET`` clause) is never reported.
  ## Both are sent at startup, so a report there means a server or proxy
  ## ignored them.
  if name == "client_encoding" and not isUtf8EncodingName(value):
    conn.markClosed()
    raise newException(
      PgProtocolError,
      "client_encoding changed to " & value & "; the client requires UTF8",
    )
  if name == "DateStyle" and not reportsIsoDateStyle(value):
    conn.markClosed()
    raise newException(
      PgProtocolError,
      "DateStyle changed to " & value & "; the client requires the ISO output style",
    )

proc nextMessage*(
    conn: PgConnection,
    rowData: RowData = nil,
    rowCount: ptr int32 = nil,
    onRow: RowCallback = nil,
    onRowError: ptr ref CatchableError = nil,
    skipDataRow: bool = false,
): Option[BackendMessage] {.raises: [PgProtocolError].} =
  ## Parse next message from recvBuf (none = incomplete). Dispatches notify/notice,
  ## consumes ParameterStatus/DataRow (streaming via ``onRow``); ``skipDataRow`` avoids decode. Error → ``csClosed``.
  ##
  ## ``onRow`` requires ``onRowError``: callback failures are deferred into that
  ## slot so the pump can drain to ReadyForQuery. Without a slot the first
  ## DataRow would dereference nil, so the missing slot is rejected up front
  ## with ``PgProtocolError`` (the connection is left open — unlike wire
  ## corruption, this is a caller bug, not a broken peer).
  ##
  ## A DataRow with no ``rowData`` to land in is a `PgProtocolError` when the
  ## caller asked for rows (``onRow`` or ``rowCount``), ``skipDataRow`` or not:
  ## a described result always precedes its rows, and a row the caller cannot
  ## read must not be counted as if it had been. With no row sink at all the
  ## decoded message is returned instead; ``skipDataRow`` frames the row without
  ## decoding it.
  if onRow != nil and onRowError == nil:
    raise newException(PgProtocolError, "nextMessage: onRow requires onRowError")
  let maxLen = conn.effectiveMaxMessageSize()
  # An explicit skip with no row sink at all: DataRows are framed and dropped.
  let skipRows = skipDataRow and rowData == nil and onRow == nil and rowCount == nil
  while true:
    var consumed: int
    let res =
      try:
        parseBackendMessage(
          conn.recvBuf.toOpenArray(conn.recvBufStart, conn.recvBuf.len - 1),
          consumed,
          rowData,
          maxLen,
          skipDataRow = skipRows,
        )
      except PgProtocolError as e:
        conn.markClosed()
        raise e
    if res.state == psIncomplete:
      return none(BackendMessage)
    conn.consumeRecv(consumed)
    if res.state == psDataRow:
      if onRow != nil:
        if onRowError[] == nil:
          try:
            onRow(initRow(rowData, 0))
            if rowCount != nil:
              rowCount[] += 1
          except CatchableError as e:
            onRowError[] = e
        rowData.buf.setLen(0)
        rowData.cellIndex.setLen(0)
      elif rowCount != nil:
        rowCount[] += 1
      continue
    if res.message.kind == bmkNotificationResponse:
      conn.dispatchNotification(res.message)
      continue
    if res.message.kind == bmkNoticeResponse:
      conn.dispatchNotice(res.message)
      continue
    if res.message.kind == bmkParameterStatus:
      # Keep serverParams current for the whole session (e.g. in_hot_standby
      # after a standby promotion), like libpq's pqSaveParameterStatus.
      # Distinct-key and total-byte caps reject hostile flooding (fail-closed).
      let m = res.message
      conn.recordParameterStatus(m.paramName, m.paramValue)
      # After the caps, so the value quoted in the error stays bounded.
      conn.checkPinnedParamStatus(m.paramName, m.paramValue)
      continue
    if res.message.kind == bmkNegotiateProtocolVersion and conn.state != csAuthentication:
      # Raised here, not returned: loops that drain to ReadyForQuery would
      # drop it unseen. The server sends it only before authentication.
      conn.markClosed()
      raise newException(
        PgProtocolError, "unexpected NegotiateProtocolVersion after startup"
      )
    if res.message.kind == bmkDataRow:
      # Reached only with no RowData and no skip: a described result is parsed
      # in place above, and a skipped row comes back as `psDataRow`. So a row
      # sink here means the row arrived before the peer described the result —
      # counting it would hand the caller a `rowCount` its nil `data` cannot
      # back (fail closed).
      if onRow != nil or rowCount != nil:
        conn.markClosed()
        raise newException(PgProtocolError, "DataRow received before RowDescription")
      # No sink: the caller reads the wire itself, so hand over the message.
    if res.message.kind == bmkCommandComplete:
      conn.noteCommandTag(res.message.commandTag)
    if res.message.kind == bmkErrorResponse and
        isSessionFatal(errorSeverity(res.message.errorFields)):
      conn.fatalServerError = newPgQueryError(res.message.errorFields)
    if res.message.kind == bmkErrorResponse and conn.txStatus != tsInFailedTransaction:
      # The error that fails a block arrives before the status says so (in the
      # block, or batched with its BEGIN); later ones only report 25P02.
      conn.txAbortFields = res.message.errorFields
    if res.message.kind == bmkReadyForQuery:
      # The session answered after all, so that FATAL did not end it (a
      # proxy's; the server closes after its own).
      conn.fatalServerError = nil
      if conn.txStatus != tsInFailedTransaction and
          res.message.txStatus != tsInFailedTransaction:
        # No failed block on either side: nothing left to name as a cause.
        conn.txAbortFields.setLen(0)
      # `unsyncedWrite` is untouched — this reply belongs to a sync point that
      # preceded those writes, so only a later one (in `noteWrite`) can end them.
      conn.settlePendingSync()
    return some(res.message)

proc recvMessage*(
    conn: PgConnection,
    timeout = ZeroDuration,
    rowData: RowData = nil,
    rowCount: ptr int32 = nil,
): Future[BackendMessage] {.async.} =
  ## Receive one message (``nextMessage`` + ``fillRecvBuf``); timeout → ``csClosed``.
  while true:
    let opt = conn.nextMessage(rowData, rowCount)
    if opt.isSome:
      return opt.get
    try:
      await conn.fillRecvBuf(timeout)
    except AsyncTimeoutError as e:
      # Load-bearing: on asyncdispatch the timed-out read stays orphaned in
      # `recvBuf`, and csClosed is what stops a later read re-extending it.
      conn.markClosed()
      raise e

template pumpUntilReadyFrom(
    conn: PgConnection, next, body, readyBody: untyped
) {.macroSymLocals.} =
  ## `pumpUntilReady` reading each message with ``next``.
  block pumpLoop:
    var queryErrorVar: ref PgQueryError
    var pumpMsgVar: BackendMessage
    # The bodies' names are templates, never closure env fields (see
    # `macroSym`). The block keeps two pumps in one proc scope from colliding
    # on them (e.g. copy.nim's main loop plus its recvLoop2).
    template queryError(): untyped {.inject, used.} =
      queryErrorVar

    template pumpMsg(): untyped {.inject, used.} =
      pumpMsgVar

    while true:
      while (let opt = next; opt.isSome):
        pumpMsgVar = opt.get
        if pumpMsgVar.kind == bmkErrorResponse:
          if queryErrorVar == nil:
            queryErrorVar = newPgQueryError(pumpMsgVar.errorFields)
        elif pumpMsgVar.kind == bmkReadyForQuery:
          conn.txStatus = pumpMsgVar.txStatus
          if conn.state != csClosed:
            conn.markReady()
          readyBody
          if queryErrorVar != nil:
            raise queryErrorVar
          break pumpLoop
        else:
          body
      await conn.fillRecvBuf()

template pumpUntilReady*(
    conn: PgConnection, resultData, rowCountPtr, body, readyBody: untyped
) =
  ## Pump until ``ReadyForQuery``; ``pumpMsg``/``queryError`` injected into ``body``/``readyBody``.
  pumpUntilReadyFrom(conn, conn.nextMessage(resultData, rowCountPtr), body, readyBody)

template pumpUntilReady*(
    conn: PgConnection, resultData, onRow, onRowErr, body, readyBody: untyped
) =
  ## Streaming pump (``onRow`` per row; first error in ``onRowErr``).
  pumpUntilReadyFrom(
    conn, conn.nextMessage(resultData, nil, onRow, onRowErr), body, readyBody
  )

template pumpUntilReady*(conn: PgConnection, body, readyBody: untyped) =
  ## Bare pump (``skipDataRow=true``; for callers that discard rows).
  pumpUntilReadyFrom(conn, conn.nextMessage(skipDataRow = true), body, readyBody)

# Background read watch for COPY IN early-error detection.

proc startRecvWatch*(conn: PgConnection): RecvWatch =
  ## Begin watching for an unsolicited backend message. The bytes are committed
  ## to `recvBuf` when the read completes; poll with `ready`, then `take` +
  ## `await` (immediate once ready) and parse with `nextMessage`.
  RecvWatch(fut: conn.fillRecvBuf(ZeroDuration))

proc pending*(w: RecvWatch): bool =
  ## Whether a background read is currently in flight.
  w.fut != nil

proc ready*(w: RecvWatch): bool =
  ## Whether the in-flight read has settled, so `take` + `await` will not block.
  ## A read that failed also reports ready; awaiting it then re-raises.
  w.fut != nil and w.fut.finished

proc take*(w: RecvWatch): Future[void] =
  ## Surrender the in-flight read for the caller to `await` (immediate when
  ## `ready`). Clears the watch; the caller owns the returned Future.
  result = w.fut
  w.fut = nil

proc rearm*(w: RecvWatch, conn: PgConnection) =
  ## Resume watching with a fresh background read. Only call once the previous
  ## read has been consumed (`take` + `await`), never while one is still in
  ## flight.
  w.fut = conn.fillRecvBuf(ZeroDuration)

proc cancel*(w: RecvWatch) =
  ## Abandon in-flight read (must raise/exit immediately after).
  if w.fut != nil and not w.fut.finished:
    when hasChronos:
      w.fut.cancelSoon()
    elif hasAsyncDispatch:
      w.fut.addCallback(
        proc(f: Future[void]) {.gcsafe.} =
          try:
            f.read()
          except CatchableError:
            discard
      )
  w.fut = nil

# Send helpers

proc sendMsg*(conn: PgConnection, data: seq[byte]): Future[void] {.async.} =
  ## Send raw bytes; failure → ``csClosed``. Books what they leave owed first;
  ## see ``noteWrite``.
  conn.noteWrite(data)
  when hasChronos:
    try:
      await conn.writer.write(data)
    except CancelledError as e:
      conn.markClosed()
      raise e
    except CatchableError as e:
      conn.markClosed()
      conn.raiseTransportFailure("sendMsg", e)
  elif hasAsyncDispatch:
    if data.len > 0:
      try:
        await conn.socket.sendRawBytes(data)
      except CancelledError as e:
        conn.markClosed()
        raise e
      except CatchableError as e:
        conn.markClosed()
        conn.raiseTransportFailure("sendMsg", e)

proc sendBufMsg*(conn: PgConnection): Future[void] {.async.} =
  ## Send ``sendBuf`` (copied; safe to mutate after call); failure → ``csClosed``.
  ## Books what the buffer leaves owed; see ``sendMsg``.
  conn.noteWrite(conn.sendBuf)
  when hasChronos:
    if conn.sendBuf.len > 0:
      try:
        await conn.writer.write(conn.sendBuf)
      except CancelledError as e:
        conn.markClosed()
        raise e
      except CatchableError as e:
        conn.markClosed()
        conn.raiseTransportFailure("sendBufMsg", e)
  elif hasAsyncDispatch:
    if conn.sendBuf.len > 0:
      try:
        await conn.socket.sendRawBytes(conn.sendBuf)
      except CancelledError as e:
        conn.markClosed()
        raise e
      except CatchableError as e:
        conn.markClosed()
        conn.raiseTransportFailure("sendBufMsg", e)

proc sendStagedBufMsg*(conn: PgConnection) {.async.} =
  ## `sendBufMsg` paired with `stagePendingStmtCloses`: drop the staged
  ## statement Closes only once the buffer is on the wire.
  await conn.sendBufMsg()
  conn.dropStagedStmtCloses()

proc sendStagedMsg*(conn: PgConnection, data: seq[byte]) {.async.} =
  ## `sendMsg` counterpart, for builds that assemble their own buffer.
  await conn.sendMsg(data)
  conn.dropStagedStmtCloses()

# Transport teardown

proc closeTransportImpl(conn: PgConnection) {.async.} =
  ## One teardown pass. Entered once per connection at a time; see
  ## `closeTransport`.
  when hasChronos:
    # Every handle is detached before the first suspension: layer-by-layer
    # detaching let a racing teardown close the base transport under this
    # frame's still-running TLS close. `reader`/`writer` go with them, or
    # `isConnected()` reports healthy while `peekSocket` sees no transport.
    let detached = conn.detachTransport()
    let tls = detached.tls
    let baseReader = detached.baseReader
    let baseWriter = detached.baseWriter
    let transport = detached.transport
    if tls != nil:
      try:
        await tls.reader.closeWait()
      except CatchableError as e:
        conn.fireTransportCloseError(tcsTlsReader, e)
      try:
        await tls.writer.closeWait()
      except CatchableError as e:
        conn.fireTransportCloseError(tcsTlsWriter, e)
    if baseReader != nil:
      try:
        await baseReader.closeWait()
      except CatchableError as e:
        conn.fireTransportCloseError(tcsBaseReader, e)
    if baseWriter != nil:
      try:
        await baseWriter.closeWait()
      except CatchableError as e:
        conn.fireTransportCloseError(tcsBaseWriter, e)
    if transport != nil:
      try:
        await transport.closeWait()
      except CatchableError as e:
        conn.fireTransportCloseError(tcsTransport, e)
  elif hasAsyncDispatch:
    let socket = conn.detachTransport()
    if not socket.isNil:
      socket.close()

proc closeTransport*(conn: PgConnection) {.async.} =
  ## Close transport resources without sending Terminate.
  ##
  ## Re-entrant: a racing second teardown awaits the first rather than
  ## returning early on the already-detached handles, so a resolved `close()`
  ## still means the fd and the backend session are released.
  let inFlight = conn.transportCloseFut
  if inFlight != nil and not inFlight.finished:
    # `noCancel` and swallowed: this caller neither started nor cancelled the
    # teardown, so it must not inherit its outcome.
    try:
      await noCancel inFlight
    except CatchableError:
      discard
    return
  let fut = conn.closeTransportImpl()
  conn.transportCloseFut = fut
  # `noCancel` on the owner too: the handles are detached before the first
  # suspension, so a cancelled teardown would strand the only references to
  # them and leak the fd for the process lifetime.
  await noCancel fut
  # Released once finished: the guard above only cares about a running
  # teardown, and a connection that reconnects in place must not carry the
  # finished frame of the transport before last.
  if conn.transportCloseFut == fut:
    conn.transportCloseFut = nil

# Liveness probes

proc peekSocket(conn: PgConnection): SocketPeek =
  ## Single `recv(MSG_PEEK)` byte probe shared by the liveness and
  ## pre-TLS-injection checks (`MSG_DONTWAIT` on POSIX; Windows sockets are
  ## non-blocking in both backends). Classifies the kernel's view of the socket
  ## without consuming data or blocking; retries on `EINTR`. Callers decide
  ## what each outcome means (see `socketHasFin` / `idleProbe` /
  ## `socketHasPendingData`).
  when defined(posix):
    when hasChronos:
      if conn.transport.isNil:
        return spUnavailable
      let fd = posix.SocketHandle(conn.transport.fd)
    elif hasAsyncDispatch:
      if conn.socket.isNil:
        return spUnavailable
      let fd = conn.socket.posixFd
    var buf: byte
    let flags = posix.MSG_PEEK or MSG_DONTWAIT
    while true:
      let n = posix.recv(fd, addr buf, 1, flags)
      if n > 0:
        return spData
      if n == 0:
        return spClosed
      let err = errno
      if err == EINTR:
        continue
      if err == EAGAIN or err == EWOULDBLOCK:
        return spIdle
      if err == ENOMEM or err == ENOBUFS:
        return spTransient
      return spError
  else:
    when hasChronos:
      if conn.transport.isNil:
        return spUnavailable
      # Once chronos starts reading it keeps an overlapped read posted, which
      # takes data and the FIN off the socket; a FIN it took shows here.
      if not conn.transport.running():
        return spClosed
      let fd = winlean.SocketHandle(conn.transport.fd)
    elif hasAsyncDispatch:
      if conn.socket.isNil:
        return spUnavailable
      let fd = conn.socket.getFd()
    var buf: byte
    let n = winlean.recv(fd, addr buf, 1, winlean.MSG_PEEK)
    if n > 0:
      return spData
    if n == 0:
      return spClosed
    let err = winlean.wsaGetLastError()
    if err == winlean.WSAEWOULDBLOCK:
      return spIdle
    if err == WSAENOBUFS:
      return spTransient
    spError

proc socketHasFin*(conn: PgConnection): bool =
  ## Half-open probe (``MSG_PEEK``): true if FIN/RST observed; false otherwise or unavailable.
  case conn.peekSocket()
  of spClosed, spError:
    # FIN/RST observed, or an unclassified error we conservatively read as a
    # peer-side close.
    true
  of spData, spIdle, spTransient, spUnavailable:
    # Data pending (alive), idle, transient resource shortage (says nothing
    # about peer state, so keep the live socket rather than force a reconnect),
    # or no probe available.
    false

proc idleProbe*(conn: PgConnection): IdleProbe =
  ## Non-consuming liveness probe for a connection parked at ReadyForQuery. A
  ## healthy idle session normally receives nothing, so any byte (a NOTIFY, or
  ## the FATAL/WARNING a closing backend sends ahead of its FIN) is activity
  ## that only a round trip can judge; the bytes are not interpreted. Bytes a
  ## lower layer already read off the socket stay out of sight: those the TLS
  ## layer took, and under chronos on Windows all of them, since its posted
  ## read takes them as they arrive.
  case conn.peekSocket()
  of spClosed, spError:
    ipDead
  of spData:
    ipActivity
  of spIdle, spTransient, spUnavailable:
    if conn.recvBufLen() > 0: ipActivity else: ipQuiet

proc socketHasPendingData*(conn: PgConnection): bool =
  ## True if the kernel has readable bytes (pre-TLS injection check; kernel
  ## buffer only). Blind under chronos on Windows once reading has started:
  ## its posted read takes the bytes first.
  conn.peekSocket() == spData

proc isConnected*(conn: PgConnection): bool =
  ## Transport present and no kernel FIN/RST observed (cheap, non-blocking; use ``ping`` for full check).
  when hasChronos:
    if conn.writer.isNil:
      return false
  elif hasAsyncDispatch:
    if conn.socket.isNil:
      return false
  not conn.socketHasFin()

# TCP socket options

when defined(posix):
  proc setSockOptInt(
      fd: posix.SocketHandle, level, optname: cint, value: cint, name: string
  ) =
    var optval = value
    if setsockopt(fd, level, optname, addr optval, sizeof(optval).SockLen) < 0:
      raise newException(
        PgConnectionError, "Failed to set " & name & ": " & $strerror(errno)
      )

  proc configureTcpNoDelay*(fd: posix.SocketHandle) =
    ## Disable Nagle's algorithm for low-latency sends.
    var optval: cint = 1
    discard setsockopt(
      fd, cint(posix.IPPROTO_TCP), TCP_NODELAY, addr optval, sizeof(optval).SockLen
    )

  proc configureKeepalive*(fd: posix.SocketHandle, config: ConnConfig) =
    ## Set TCP keepalive options on the socket.
    if not config.keepAlive:
      return
    setSockOptInt(fd, SOL_SOCKET, SO_KEEPALIVE, 1, "SO_KEEPALIVE")
    when defined(linux):
      if config.tcpUserTimeout > 0:
        setSockOptInt(
          fd,
          cint(posix.IPPROTO_TCP),
          TCP_USER_TIMEOUT,
          cint(config.tcpUserTimeout),
          "TCP_USER_TIMEOUT",
        )
    when defined(linux) or defined(macosx):
      let ipproto = cint(posix.IPPROTO_TCP)
      if config.keepAliveIdle > 0:
        when defined(linux):
          setSockOptInt(
            fd, ipproto, TCP_KEEPIDLE, cint(config.keepAliveIdle), "TCP_KEEPIDLE"
          )
        else:
          setSockOptInt(
            fd, ipproto, TCP_KEEPALIVE, cint(config.keepAliveIdle), "TCP_KEEPALIVE"
          )
      if config.keepAliveInterval > 0:
        setSockOptInt(
          fd, ipproto, TCP_KEEPINTVL, cint(config.keepAliveInterval), "TCP_KEEPINTVL"
        )
      if config.keepAliveCount > 0:
        setSockOptInt(
          fd, ipproto, TCP_KEEPCNT, cint(config.keepAliveCount), "TCP_KEEPCNT"
        )
    else:
      if config.keepAliveIdle > 0 or config.keepAliveInterval > 0 or
          config.keepAliveCount > 0:
        {.
          warning:
            "TCP keepalive timing options (idle/interval/count) are not supported on this platform and will be ignored"
        .}

elif defined(windows):
  proc configureTcpNoDelay*(fd: winlean.SocketHandle) =
    ## Disable Nagle's algorithm for low-latency sends.
    var optval: cint = 1
    discard winlean.setsockopt(
      fd, IpprotoTcp, winlean.TCP_NODELAY, addr optval, winlean.SockLen(sizeof(optval))
    )

proc dialUserTimeout*(config: ConnConfig): int =
  ## ``config``'s ``tcpUserTimeout`` for ``dialTargets``: libpq sets it before
  ## connect, and only with keepalives on.
  if config.keepAlive: config.tcpUserTimeout else: 0

proc configureDialed*(dialed: Dialed, config: ConnConfig) =
  ## ``TCP_NODELAY`` and the keepalive options on a dialed TCP stream; a Unix
  ## socket is left as it is. Keepalive stays POSIX-only (see
  ## ``ConnConfig.keepAlive``).
  when hasChronos:
    if dialed.target.family == AddressFamily.Unix:
      return
    when defined(posix):
      configureTcpNoDelay(posix.SocketHandle(dialed.stream.fd))
      configureKeepalive(posix.SocketHandle(dialed.stream.fd), config)
    elif defined(windows):
      configureTcpNoDelay(winlean.SocketHandle(dialed.stream.fd))
  elif hasAsyncDispatch:
    when defined(posix):
      if dialed.target.domain == Domain.AF_UNIX:
        return
      configureTcpNoDelay(dialed.stream.posixFd)
      configureKeepalive(dialed.stream.posixFd, config)
    elif defined(windows):
      configureTcpNoDelay(dialed.stream.getFd())

when defined(linux):
  type UCred = object
    ## The kernel's ``struct ucred``; glibc hides its own. Not std/posix's
    ## ``Uid`` and ``Gid``: off amd64 those can be 8 bytes.
    pid: cint
    uid: cuint
    gid: cuint

  var SO_PEERCRED {.importc, header: "<sys/socket.h>".}: cint
elif defined(macosx) or defined(bsd):
  proc getpeereid(
    fd: posix.SocketHandle, uid: var Uid, gid: var Gid
  ): cint {.importc, header: "<unistd.h>".}

when defined(posix):
  proc raisePeerCredError() {.noreturn.} =
    raise newException(
      PgSecurityError,
      "requirepeer: could not get peer credentials: " & $strerror(errno),
    )

  proc peerUid(fd: posix.SocketHandle): Uid =
    ## The user on the other end of the Unix socket ``fd``.
    when defined(linux):
      var cred: UCred
      var len = SockLen(sizeof(cred))
      if getsockopt(fd, SOL_SOCKET, SO_PEERCRED, addr cred, addr len) != 0:
        raisePeerCredError()
      if len != SockLen(sizeof(cred)):
        raise newException(
          PgSecurityError,
          "requirepeer: got " & $len & " bytes of peer credentials, expected " &
            $sizeof(cred),
        )
      # A cast: a large ID is out of range where Uid is a 32-bit int.
      result = cast[Uid](cred.uid)
    elif defined(macosx) or defined(bsd):
      var gid: Gid
      if getpeereid(fd, result, gid) != 0:
        raisePeerCredError()
    else:
      raise newException(
        PgSecurityError,
        "requirepeer: peer credentials are not supported on this platform",
      )

proc checkPeer*(dialed: Dialed, config: ConnConfig) =
  ## Refuse a Unix socket whose server does not run as ``requirePeer``. Call it
  ## before anything is sent. TCP has no peer to check, so passes as in libpq.
  if config.requirePeer.len == 0:
    return
  when defined(posix):
    when hasChronos:
      if dialed.target.family != AddressFamily.Unix:
        return
      let uid = peerUid(posix.SocketHandle(dialed.stream.fd))
    elif hasAsyncDispatch:
      if dialed.target.domain != Domain.AF_UNIX:
        return
      let uid = peerUid(dialed.stream.posixFd)
    let (name, _, err) = osUserInfo(uid)
    if err != 0:
      # Not a verdict on the server: EMFILE and the like clear.
      raise newException(
        PgUnavailableError,
        "requirepeer: could not look up the server's user ID " & $uid & ": " &
          $strerror(err),
      )
    if name.len == 0:
      raise newException(
        PgSecurityError, "requirepeer: the server's user ID " & $uid & " has no name"
      )
    if name != config.requirePeer:
      raise newException(
        PgSecurityError,
        "requirepeer specifies \"" & config.requirePeer & "\", but the server runs as \"" &
          name & "\"",
      )
