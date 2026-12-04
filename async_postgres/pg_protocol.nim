import std/[options, tables]

import pg_bytes, pg_errors
# Third re-export path of `pg_errors`; `setPerHost` and `newStartupError` stay
# sibling-only, as in the `pg_connection` / `pg_types/core` hubs.
export pg_errors except setPerHost, newStartupError

type
  FrontendMessageKind* = enum
    ## Message types sent from client to server.
    fmkStartup
    fmkSSLRequest
    fmkPassword
    fmkSASLInitialResponse
    fmkSASLResponse
    fmkQuery
    fmkParse
    fmkBind
    fmkDescribe
    fmkExecute
    fmkClose
    fmkSync
    fmkFlush
    fmkTerminate
    fmkCopyData
    fmkCopyDone
    fmkCopyFail

  BackendMessageKind* = enum
    ## Message types received from server to client.
    bmkAuthenticationOk
    bmkAuthenticationCleartextPassword
    bmkAuthenticationMD5Password
    bmkAuthenticationSASL
    bmkAuthenticationSASLContinue
    bmkAuthenticationSASLFinal
    bmkBackendKeyData
    bmkBindComplete
    bmkCloseComplete
    bmkCommandComplete
    bmkCopyInResponse
    bmkCopyOutResponse
    bmkCopyBothResponse
    bmkCopyData
    bmkCopyDone
    bmkDataRow
    bmkEmptyQueryResponse
    bmkErrorResponse
    bmkNegotiateProtocolVersion
    bmkNoData
    bmkNoticeResponse
    bmkNotificationResponse
    bmkParameterDescription
    bmkParameterStatus
    bmkParseComplete
    bmkPortalSuspended
    bmkReadyForQuery
    bmkRowDescription

  DescribeKind* = enum
    ## Target of a Describe or Close message.
    dkPortal = 'P'
    dkStatement = 'S'

  TransactionStatus* = enum
    ## Server transaction state reported in ReadyForQuery.
    tsInFailedTransaction = 'E'
    tsIdle = 'I'
    tsInTransaction = 'T'

  FieldDescription* = object ## Column metadata from a RowDescription message.
    name*: string
    tableOid*: int32
    columnAttrNum*: int16
    typeOid*: int32
    typeSize*: int16
    typeMod*: int32
    formatCode*: int16

  PgProtocolVersion* = enum
    ## Frontend/backend protocol version. 3.1 was skipped by PostgreSQL;
    ## later versions go at the end so `high` stays "latest".
    pv30 = "3.0"
    pv32 = "3.2" ## PostgreSQL 18+: cancel keys of 4 to 256 bytes.

  CopyFormat* = enum
    ## Wire format for COPY operations.
    cfText = 0
    cfBinary = 1

  BackendMessage* = object
    ## Parsed message from the PostgreSQL backend. Variant type keyed by `kind`.
    case kind*: BackendMessageKind
    of bmkAuthenticationOk, bmkAuthenticationCleartextPassword:
      discard
    of bmkAuthenticationMD5Password:
      md5Salt*: array[4, byte]
    of bmkAuthenticationSASL:
      saslMechanisms*: seq[string]
    of bmkAuthenticationSASLContinue:
      saslData*: seq[byte]
    of bmkAuthenticationSASLFinal:
      saslFinalData*: seq[byte]
    of bmkBackendKeyData:
      backendPid*: int32
      backendSecretKey*: seq[byte] ## 4 bytes under 3.0, up to 256 under 3.2.
    of bmkBindComplete, bmkCloseComplete, bmkNoData, bmkEmptyQueryResponse,
        bmkParseComplete, bmkPortalSuspended, bmkCopyDone:
      discard
    of bmkCommandComplete:
      commandTag*: string
    of bmkCopyInResponse, bmkCopyOutResponse, bmkCopyBothResponse:
      copyFormat*: CopyFormat
      copyColumnFormats*: seq[int16]
    of bmkCopyData:
      copyData*: seq[byte]
    of bmkDataRow:
      columns*: seq[Option[seq[byte]]]
    of bmkErrorResponse:
      errorFields*: seq[ErrorField]
    of bmkNegotiateProtocolVersion:
      negotiatedVersion*: int32
        ## Full version number the server offers, e.g. 196608 for 3.0.
      unrecognizedOptions*: seq[string]
    of bmkNoticeResponse:
      noticeFields*: seq[ErrorField]
    of bmkNotificationResponse:
      notifPid*: int32
      notifChannel*: string
      notifPayload*: string
    of bmkParameterDescription:
      paramTypeOids*: seq[int32]
    of bmkParameterStatus:
      paramName*: string
      paramValue*: string
    of bmkReadyForQuery:
      txStatus*: TransactionStatus
    of bmkRowDescription:
      fields*: seq[FieldDescription]

  ParseState* = enum
    psComplete
    psIncomplete
    psDataRow ## DataRow parsed in-place into RowData; no BackendMessage constructed

  ParseResult* = object ## Result of parsing bytes from the receive buffer.
    state*: ParseState
    message*: BackendMessage

  RowData* = ref object ## Flat buffer holding all row data for a query result.
    buf*: seq[byte] ## All column data concatenated
    cellIndex*: seq[int32] ## [off, len, off, len, ...] per cell; len=-1 = NULL
    numCols*: int16
    colFormats*: seq[int16] ## Per-column format codes (0=text, 1=binary)
    colTypeOids*: seq[int32] ## Per-column type OIDs for binary→text conversion
    fields*: seq[FieldDescription] ## Column metadata for name-based access
    colMap*: Table[string, int] ## Cached name→index mapping (lazily built)

  Row* = object ## Lightweight view into a single row within a `RowData` buffer.
    data: RowData
    rowIdx: int32

const
  syncMsg* = [byte('S'), 0'u8, 0'u8, 0'u8, 4'u8] ## Pre-built Sync message bytes.
  flushMsg* = [byte('H'), 0'u8, 0'u8, 0'u8, 4'u8] ## Pre-built Flush message bytes.
  copyDoneMsg* = [byte('c'), 0'u8, 0'u8, 0'u8, 4'u8] ## Pre-built CopyDone message bytes.

  BinarySafeOids* = [ ## Type OIDs that the statement cache requests in binary format.
    16'i32, # bool
    17, # bytea
    20, # int8 / bigint
    21, # int2 / smallint
    23, # int4 / integer
    25, # text
    114, # json
    142, # xml
    143, # xml[]
    199, # json[]
    600, # point
    601, # lseg
    602, # path
    603, # box
    604, # polygon
    628, # line
    629, # line[]
    650, # cidr
    651, # cidr[]
    700, # float4
    701, # float8
    718, # circle
    719, # circle[]
    774, # macaddr8
    775, # macaddr8[]
    790, # money
    791, # money[]
    829, # macaddr
    869, # inet
    1000, # bool[]
    1001, # bytea[]
    # "char"[] (1002) stays text: charout escapes high-bit bytes and NUL,
    # which charsend sends raw, so the value would depend on the cache.
    1003, # name[]
    1005, # int2[]
    1007, # int4[]
    1009, # text[]
    1014, # bpchar[]
    1015, # varchar[]
    1016, # int8[]
    1017, # point[]
    1018, # lseg[]
    1019, # path[]
    1020, # box[]
    1021, # float4[]
    1022, # float8[]
    1027, # polygon[]
    1040, # macaddr[]
    1041, # inet[]
    1043, # varchar
    1082, # date
    1083, # time
    1114, # timestamp
    1115, # timestamp[]
    1182, # date[]
    1183, # time[]
    1184, # timestamptz
    1185, # timestamptz[]
    1186, # interval
    1187, # interval[]
    1231, # numeric[]
    1266, # timetz
    1270, # timetz[]
    1560, # bit
    1561, # bit[]
    1562, # varbit
    1563, # varbit[]
    1700, # numeric
    2950, # uuid
    2951, # uuid[]
    3614, # tsvector
    3615, # tsquery
    3643, # tsvector[]
    3645, # tsquery[]
    3802, # jsonb
    3807, # jsonb[]
    3904, # int4range
    3905, # int4range[]
    3906, # numrange
    3907, # numrange[]
    3908, # tsrange
    3909, # tsrange[]
    3910, # tstzrange
    3911, # tstzrange[]
    3912, # daterange
    3913, # daterange[]
    3926, # int8range
    3927, # int8range[]
    4451, # int4multirange
    4532, # nummultirange
    4533, # tsmultirange
    4534, # tstzmultirange
    4535, # datemultirange
    4536, # int8multirange
    6150, # int4multirange[]
    6151, # nummultirange[]
    6152, # tsmultirange[]
    6153, # tstzmultirange[]
    6155, # datemultirange[]
    6157, # int8multirange[]
  ]

  BinarySafeMaxOid = 6157

  pgCopyBinaryHeader*: array[19, byte] = [
    ## PGCOPY binary format header (signature + flags + extension length).
    byte('P'),
    byte('G'),
    byte('C'),
    byte('O'),
    byte('P'),
    byte('Y'),
    byte('\n'),
    0xFF'u8,
    byte('\r'),
    byte('\n'),
    0x00'u8,
    # flags (int32 = 0)
    0x00'u8,
    0x00'u8,
    0x00'u8,
    0x00'u8,
    # header extension area length (int32 = 0)
    0x00'u8,
    0x00'u8,
    0x00'u8,
    0x00'u8,
  ]
  pgCopyBinaryTrailer*: array[2, byte] = [0xFF'u8, 0xFF'u8]
    ## PGCOPY binary format trailer (int16(-1) sentinel).

  maxInt16Count* = int(high(int16))
    ## Maximum element count encodable in a wire Int16 count field (32767).
    ## Parameter-type, format-code, and parameter-value counts in Parse/Bind
    ## messages are all Int16, so they cannot represent more elements than this.

  maxInt32Len* = int(high(int32))
    ## Maximum byte length encodable in a wire Int32 length field (2147483647).
    ## Parameter values, SASL data, binary COPY fields, and every message length
    ## are Int32. PostgreSQL further caps a single value at `MaxAllocSize`
    ## (~1 GiB - 1), so legitimate payloads stay well below this.

  DefaultMaxBackendMessageLen* = 1024 * 1024 * 1024
    ## Default upper bound on a single backend message (header + body), 1 GiB.
    ## Prevents a malicious or broken server from causing unbounded recv-buffer
    ## growth (and OOM) by advertising an int32-max length. PostgreSQL itself
    ## bounds individual values by `MaxAllocSize` (~1 GiB - 1), so legitimate
    ## traffic stays well below this cap.

  MinCancelKeyLen* = 4
  MaxCancelKeyLen* = 256
    ## Cancel key bounds from protocol 3.2; 3.0 keys are always 4 bytes.

  MaxNegotiateProtocolOptions* = 1024
    ## Upper bound on the `_pq_.*` option count in `NegotiateProtocolVersion`.
    ## The server only echoes back options the client sent, so real counts are
    ## tiny. Bounding by message length alone still buys a 16-byte `string`
    ## header per wire byte: 1 GiB in, 16 GiB preallocated, OutOfMemDefect.

  MaxErrorOrNoticeFields* = 128
    ## Upper bound on fields in a single ErrorResponse/NoticeResponse. Only
    ## about 20 field codes exist in the protocol; 128 leaves ample room for
    ## future codes while capping worst-case allocation.

  MaxSaslMechanisms* = 64
    ## Upper bound on advertised SASL mechanisms in AuthenticationSASL. Only
    ## SCRAM-SHA-256 and SCRAM-SHA-256-PLUS are standardised; 64 leaves room
    ## for future mechanisms while bounding pre-auth allocation.

  MaxServerParams* = 256
    ## Upper bound on distinct ``ParameterStatus`` keys kept in ``serverParams``.
    ## A real server sends about 50 GUCs; 256 leaves room for custom settings
    ## while capping hostile distinct-key flooding across many small messages
    ## (each already under ``DefaultMaxBackendMessageLen``).

  MaxServerParamsBytes* = 1024 * 1024
    ## Upper bound on the total name+value byte size of ``serverParams`` (1 MiB).
    ## Legitimate GUC values are tiny; this caps amplification when many
    ## medium-sized keys arrive under the per-message length limit.

func makeBinarySafeLookup(): array[BinarySafeMaxOid + 1, bool] {.compileTime.} =
  for oid in BinarySafeOids:
    result[oid] = true

const binarySafeLookup = makeBinarySafeLookup()

func initRow*(data: RowData, rowIdx: int32): Row =
  ## Create a Row view into the given RowData at the specified row index.
  Row(data: data, rowIdx: rowIdx)

func data*(row: Row): RowData = ## The underlying RowData buffer.
  row.data

func rowIdx*(row: Row): int32 = ## The row index within the RowData buffer.
  row.rowIdx

proc cellSpan*(row: Row, col: int): tuple[off: int, len: int] {.inline.} =
  ## Offset and length (-1 = NULL) of one cell in ``row.data.buf``. Shared by
  ## the ``pg_types`` accessors and ``clone`` as the only cell lookup.
  # PgTypeError, not IndexDefect: `raises: []` doesn't suppress Defects, so
  # `except PgError` would miss them and crash the process (UB in -d:release).
  # `initRow` and the RowData fields are public, so every coordinate is checked.
  if row.data == nil:
    raise newException(PgTypeError, "Row has no data")
  if col < 0 or col >= int(row.data.numCols):
    raise newException(
      PgTypeError, "column index " & $col & " out of range 0..<" & $row.data.numCols
    )
  let idx = (int64(row.rowIdx) * int64(row.data.numCols) + int64(col)) * 2
  if row.rowIdx < 0 or idx + 1 >= int64(row.data.cellIndex.len):
    raise newException(PgTypeError, "row index " & $row.rowIdx & " out of range")
  result.off = int(row.data.cellIndex[idx])
  result.len = int(row.data.cellIndex[idx + 1])
  if result.len < -1 or (
    result.len > 0 and (result.off < 0 or result.off > row.data.buf.len - result.len)
  ):
    raise
      newException(PgTypeError, "column " & $col & " cell lies outside the row buffer")

func isBinarySafeOid*(oid: int32): bool =
  ## Check if a type OID can be safely requested in binary format.
  oid >= 0 and oid <= BinarySafeMaxOid and binarySafeLookup[oid]

# Byte-level helpers

proc encodeInt16*(val: int16): array[2, byte] {.inline.} =
  ## Encode a 16-bit integer as big-endian bytes.
  toBE16(val)

proc encodeInt32*(val: int32): array[4, byte] {.inline.} =
  ## Encode a 32-bit integer as big-endian bytes.
  toBE32(val)

proc addInt16*(buf: var seq[byte], val: int16) =
  ## Append a 16-bit integer in big-endian format to the buffer.
  let oldLen = buf.len
  buf.setLen(oldLen + 2)
  buf.writeBE16(oldLen, val)

proc addCount16*(buf: var seq[byte], n: int, what: string) =
  ## Append Int16 count field. Rejects overflow with ``PgTypeError`` — catchable
  ## under ``except PgError``, unlike ``RangeDefect`` from ``int16(n)``.
  if n < 0:
    raise newException(PgTypeError, what & " count " & $n & " is negative")
  if n > maxInt16Count:
    raise newException(
      PgTypeError,
      what & " count " & $n & " exceeds protocol maximum of " & $maxInt16Count,
    )
  buf.addInt16(int16(n))

proc addInt32*(buf: var seq[byte], val: int32) =
  ## Append a 32-bit integer in big-endian format to the buffer.
  let oldLen = buf.len
  buf.setLen(oldLen + 4)
  buf.writeBE32(oldLen, val)

proc addLen32*(buf: var seq[byte], n: int, what: string) =
  ## Append Int32 length field. Rejects overflow with ``PgTypeError``, matching
  ## ``checkPgBinLen`` so a hand-built ``PgParam`` fails like a ``toPgParam`` one.
  if n < 0:
    raise newException(PgTypeError, what & " length " & $n & " is negative")
  if n > maxInt32Len:
    raise newException(
      PgTypeError,
      what & " length " & $n & " exceeds protocol maximum of " & $maxInt32Len,
    )
  buf.addInt32(int32(n))

proc addInt64*(buf: var seq[byte], val: int64) =
  ## Append a 64-bit integer in big-endian format to the buffer.
  let oldLen = buf.len
  buf.setLen(oldLen + 8)
  buf.writeBE64(oldLen, val)

proc patchLen*(buf: var seq[byte], offset: int = 1) =
  ## Patch length at ``offset``. Int32 overflow raises ``PgMessageTooLargeError``
  ## (caller data sized the message); a bad ``offset`` is an encoder bug and
  ## stays a ``PgProtocolError``.
  if offset < 0 or offset + 3 >= buf.len:
    raise newException(
      PgProtocolError,
      "patchLen: offset " & $offset & " out of range for buf.len " & $buf.len,
    )
  if buf.high > maxInt32Len:
    raise newException(
      PgMessageTooLargeError,
      "message length " & $buf.high & " exceeds protocol maximum of " & $maxInt32Len,
    )
  let length = int32(buf.high)
  buf.writeBE32(offset, length)

proc patchMsgLen*(buf: var seq[byte], msgStart: int) =
  ## Patch length for message at ``msgStart``. Same error split as ``patchLen``.
  if msgStart < 0 or msgStart + 4 >= buf.len:
    raise newException(
      PgProtocolError,
      "patchMsgLen: msgStart " & $msgStart & " out of range for buf.len " & $buf.len,
    )
  if buf.len - msgStart - 1 > maxInt32Len:
    raise newException(
      PgMessageTooLargeError,
      "message length " & $(buf.len - msgStart - 1) & " exceeds protocol maximum of " &
        $maxInt32Len,
    )
  let length = int32(buf.len - msgStart - 1)
  buf.writeBE32(msgStart + 1, length)

proc patchMsgLenAtomic*(buf: var seq[byte], msgStart: int) =
  ## ``patchMsgLen``, but truncates ``buf`` back to ``msgStart`` before raising.
  ## For the direct macros: a ``try`` spliced into the caller's ``async`` body
  ## trips ``orc``'s ``injectdestructors``, so they pre-flight instead and this
  ## stays their only raise. A negative ``msgStart`` has no rollback point.
  if msgStart < 0 or msgStart + 4 >= buf.len:
    if msgStart >= 0 and msgStart <= buf.len:
      buf.setLen(msgStart)
    raise newException(
      PgProtocolError,
      "patchMsgLenAtomic: msgStart " & $msgStart & " out of range for buf.len " &
        $buf.len,
    )
  let msgLen = buf.len - msgStart - 1
  if msgLen > maxInt32Len:
    buf.setLen(msgStart)
    raise newException(
      PgMessageTooLargeError,
      "message length " & $msgLen & " exceeds protocol maximum of " & $maxInt32Len,
    )
  buf.patchMsgLen(msgStart)

# Size arithmetic shared by the pre-flights and the encoders below. Public for
# the tests that import this module directly; off the export whitelist.
const
  parseLengthOverhead* = 8
    ## Beyond ``stmtName.len+sql.len+4*n``: length field + 2 terminators + count
  bindLengthOverhead* = 12
    ## Beyond names+payload: length field + 2 terminators + 3 counts
  describeLengthOverhead* = 6
  executeLengthOverhead* = 9
  closeLengthOverhead* = 6

func calcParseMessageLength*(stmtNameLen, sqlLen, nParams: int): int64 =
  ## Length value (wire Int32) of a Parse message, shared by pre-flight and
  ## encoder so the two cannot drift.
  int64(parseLengthOverhead) + int64(stmtNameLen) + int64(sqlLen) + int64(nParams) * 4

func calcBindMessageLength*(
    portalLen, stmtLen, pfLen, nParams: int, payload: int64, rfLen: int
): int64 =
  ## Length value of a Bind message. `payload` is the sum of parameter value bytes.
  int64(bindLengthOverhead) + int64(portalLen) + int64(stmtLen) + int64(pfLen) * 2 +
    int64(nParams) * 4 + payload + int64(rfLen) * 2

when defined(pgTestObservability):
  var checkMsgLenBoundCalls* {.threadvar.}: int
    ## Lets tests prove a builder reaches the bound without a 2 GiB allocation.
    ## Test-only; never branch on it.

template checkMsgLenBound64*(lenVal: int64, what: untyped) =
  ## Bound an assembled message length against the protocol's Int32 field.
  ## Raises what ``patchMsgLen`` does, so both are one contract for the caller.
  # `int64` so a total cannot wrap into an uncatchable `OverflowDefect` first;
  # call sites must widen their own operands, evaluated before this template.
  when defined(pgTestObservability):
    inc checkMsgLenBoundCalls
  if lenVal > int64(maxInt32Len):
    raise newException(
      PgMessageTooLargeError,
      what & " (" & $lenVal & " bytes) exceeds protocol maximum of " & $maxInt32Len,
    )

func checkNoNul*(s: string, what: string) =
  ## Reject embedded NUL in protocol string: it would split fields or allow
  ## startup-parameter injection. Raises ``PgTypeError``.
  for c in s:
    if c == '\0':
      raise newException(PgTypeError, "embedded NUL byte in " & what)

template withAtomicMessage*(buf: var seq[byte], body: untyped) =
  ## Restore `buf.len` on `PgTypeError`, `PgProtocolError` or `Defect`, so a
  ## failed builder leaves no half-written message. Narrow on purpose: any other
  ## `CatchableError` belongs in the pre-flight, not in a rollback here.
  let origLen = buf.len
  try:
    body
  except PgTypeError as e:
    buf.setLen(origLen)
    raise e
  except PgProtocolError as e:
    buf.setLen(origLen)
    raise e
  except Defect as d:
    buf.setLen(origLen)
    raise d

proc addCString*(buf: var seq[byte], s: string, what = "protocol string") =
  ## Append NUL-terminated C string. Raises ``PgTypeError`` on embedded NUL.
  checkNoNul(s, what)
  let oldLen = buf.len
  buf.setLen(oldLen + s.len + 1)
  if s.len > 0:
    buf.writeBytesAt(oldLen, s.toOpenArrayByte(0, s.high))
  buf[oldLen + s.len] = 0'u8

proc decodeInt16*(buf: openArray[byte], offset: int): int16 {.inline.} =
  ## Decode a 16-bit integer from big-endian bytes at the given offset.
  ## Unchecked like ``fromBE16``: the caller keeps ``offset + 2 <= buf.len``.
  fromBE16(buf, offset)

proc decodeInt32*(buf: openArray[byte], offset: int): int32 {.inline.} =
  ## Decode a 32-bit integer from big-endian bytes at the given offset.
  ## Unchecked like ``fromBE32``: the caller keeps ``offset + 4 <= buf.len``.
  fromBE32(buf, offset)

proc decodeInt64*(buf: openArray[byte], offset: int): int64 {.inline.} =
  ## Decode a 64-bit integer from big-endian bytes at the given offset.
  ## Unchecked like ``fromBE64``: the caller keeps ``offset + 8 <= buf.len``.
  fromBE64(buf, offset)

proc decodeCString*(buf: openArray[byte], offset: int): (string, int) =
  ## Decode a null-terminated string at the given offset. Returns (string, bytes consumed).
  if offset >= buf.len:
    raise newException(PgProtocolError, "decodeCString: offset past end of buffer")
  var i = offset
  while i < buf.len and buf[i] != 0:
    inc i
  if i >= buf.len:
    raise newException(PgProtocolError, "decodeCString: missing null terminator")
  let slen = i - offset
  let s = readString(buf, offset, slen)
  inc i # skip null terminator
  result = (s, i - offset)

# Frontend message encoding

# StartupMessage size arithmetic — test-visible internals, as above.
const
  startupFixedBytes* = int64(9)
    ## Outside the key/value pairs: Int32 length + Int32 version + terminator.
  startupUserKey* = "user"
  startupDatabaseKey* = "database"

func startupParamBytes*(keyLen: int, valueLen: int): int64 =
  ## Wire size of one StartupMessage key/value pair (k+NUL + v+NUL).
  int64(keyLen) + int64(valueLen) + 2

proc calcStartupBudget*(userLen: int, databaseLen: int): int64 =
  ## StartupMessage size with only the fixed `user`/`database` pairs.
  ## `encodeStartup` seeds its budget from this so the two cannot drift.
  result = startupFixedBytes + startupParamBytes(startupUserKey.len, userLen)
  if databaseLen > 0:
    result += startupParamBytes(startupDatabaseKey.len, databaseLen)

proc checkStartupBudget*(budget: int64) =
  ## Reject a StartupMessage too large for its Int32 length field. Split out so
  ## tests can reach the raise without a 2 GiB allocation.
  if budget > int64(maxInt32Len):
    raise newException(
      PgMessageTooLargeError,
      "encodeStartup: total payload exceeds protocol maximum of " & $maxInt32Len,
    )

func wireVersion*(v: PgProtocolVersion): int32 =
  ## Protocol version as sent on the wire: major in the high 16 bits.
  case v
  of pv30: 196608'i32
  of pv32: 196610'i32

proc encodeStartup*(
    user: string,
    database: string,
    extraParams: openArray[(string, string)] = [],
    version = pv30,
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode StartupMessage requesting `version`. Raises ``PgTypeError`` for NUL, for an empty
  ## key, and for Int32 overflow.
  ##
  ## The explicit ``raises`` on the ``encode*`` group machine-checks the contract:
  ## ``PgTypeError`` for caller input, ``PgProtocolError`` for an encoder bug.
  # Two passes rather than a temporary: values run up to the Int32 maximum, so
  # a copy would double peak memory for the largest payloads.
  var startupBudget = calcStartupBudget(user.len, database.len)
  # NUL before the reserve, so a rejected value is not copied first.
  checkNoNul(user, "user")
  checkNoNul(database, "database")
  for (k, v) in extraParams:
    # Empty key would be a lone NUL terminator, silently dropping pairs.
    if k.len == 0:
      raise newException(
        PgTypeError, "encodeStartup: empty key in extraParams is not allowed"
      )
    checkNoNul(k, "startup parameter key")
    checkNoNul(v, "extraParams value")
    startupBudget += startupParamBytes(k.len, v.len)
  checkStartupBudget(startupBudget)
  result = newSeqOfCap[byte](int(startupBudget))
  result.addInt32(0) # length placeholder
  result.addInt32(version.wireVersion)
  result.addCString(startupUserKey, "startup parameter key")
  result.addCString(user, "user")
  if database.len > 0:
    result.addCString(startupDatabaseKey, "startup parameter key")
    result.addCString(database, "database")
  for (k, v) in extraParams:
    result.addCString(k, "startup parameter key")
    # Constant `what`: interpolating `k` would allocate per pair on every connect.
    result.addCString(v, "extraParams value")
  result.add(0'u8) # terminator
  let length = int32(result.len)
  let encoded = encodeInt32(length)
  result[0] = encoded[0]
  result[1] = encoded[1]
  result[2] = encoded[2]
  result[3] = encoded[3]

proc encodeSSLRequest*(): seq[byte] {.raises: [].} =
  ## Encode an SSLRequest message (magic number 80877103).
  result = newSeq[byte](8)
  let lenBytes = encodeInt32(8)
  let magicBytes = encodeInt32(80877103)
  for i, lb in lenBytes:
    result[i] = lb
  for i, mb in magicBytes:
    result[i + 4] = mb

proc encodePassword*(
    password: string
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a PasswordMessage for cleartext or MD5 authentication.
  ## Pre-allocates the buffer so internal `add` calls do not realloc and
  ## leave residual copies of the password in freed heap memory.
  result = newSeqOfCap[byte](1 + 4 + password.len + 1)
  result.add(byte('p'))
  result.addInt32(0) # length placeholder
  result.addCString(password)
  result.patchLen()

proc encodeSASLInitialResponse*(
    mechanism: string, data: seq[byte]
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a SASLInitialResponse message with the chosen mechanism and client-first data.
  result.add(byte('p'))
  result.addInt32(0) # length placeholder
  result.addCString(mechanism)
  result.addLen32(data.len, "SASLInitialResponse data")
  result.add(data)
  result.patchLen()

proc encodeSASLResponse*(
    data: seq[byte]
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a SASLResponse message with client-final data.
  result.add(byte('p'))
  result.addInt32(0) # length placeholder
  result.add(data)
  result.patchLen()

proc encodeQuery*(sql: string): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a simple Query message.
  result.add(byte('Q'))
  result.addInt32(0) # length placeholder
  result.addCString(sql)
  result.patchLen()

proc addFixedMsg(buf: var seq[byte], msg: array[5, byte]) =
  let oldLen = buf.len
  buf.setLen(oldLen + 5)
  buf.writeBytesAt(oldLen, msg)

proc addParse*(
    buf: var seq[byte],
    stmtName: string,
    sql: string,
    paramTypeOids: openArray[int32] = [],
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Append a Parse message to the buffer (extended query protocol).
  checkNoNul(stmtName, "statement name")
  checkNoNul(sql, "SQL statement")
  if paramTypeOids.len > maxInt16Count:
    raise newException(
      PgTypeError,
      "Parse parameter-type count " & $paramTypeOids.len &
        " exceeds protocol maximum of " & $maxInt16Count,
    )
  checkMsgLenBound64(
    calcParseMessageLength(stmtName.len, sql.len, paramTypeOids.len), "Parse message"
  )
  withAtomicMessage(buf):
    let msgStart = buf.len
    buf.add(byte('P'))
    buf.addInt32(0) # length placeholder
    buf.addCString(stmtName)
    buf.addCString(sql)
    buf.addCount16(paramTypeOids.len, "Parse parameter-type")
    for oid in paramTypeOids:
      buf.addInt32(oid)
    buf.patchMsgLen(msgStart)

proc preflightParseDirect*(
    stmtName, sql: string, nParams: int
) {.raises: [PgTypeError].} =
  ## Whole pre-flight for ``addParseDirect``, so its write phase cannot raise.
  ## No count guard: the macro already narrows ``nParams`` to ``int16``.
  checkNoNul(stmtName, "statement name")
  checkNoNul(sql, "SQL statement")
  checkMsgLenBound64(
    calcParseMessageLength(stmtName.len, sql.len, nParams), "Parse message"
  )

proc preflightBindCounts*(
    portalName, stmtName: string, pfLen, nParams, rfLen: int
) {.raises: [PgTypeError].} =
  ## NUL and Int16-count pre-flight shared by every Bind builder.
  checkNoNul(portalName, "portal name")
  checkNoNul(stmtName, "statement name")
  if pfLen > maxInt16Count:
    raise newException(
      PgTypeError,
      "Bind parameter-format count " & $pfLen & " exceeds protocol maximum of " &
        $maxInt16Count,
    )
  if nParams > maxInt16Count:
    raise newException(
      PgTypeError,
      "Bind parameter count " & $nParams & " exceeds protocol maximum of " &
        $maxInt16Count,
    )
  if rfLen > maxInt16Count:
    raise newException(
      PgTypeError,
      "Bind result-format count " & $rfLen & " exceeds protocol maximum of " &
        $maxInt16Count,
    )

proc addBindPayload*(payload: var int64, vlen: int) {.raises: [PgTypeError].} =
  ## Fold one parameter value's length into the Bind payload total, bounding
  ## both the element and the running sum (``int64``, so it cannot wrap).
  # Two error kinds on purpose: an oversized value matches `addLen32`, the
  # running sum matches `patchMsgLen`.
  if vlen > maxInt32Len:
    raise newException(
      PgTypeError,
      "Bind parameter value length " & $vlen & " exceeds protocol maximum of " &
        $maxInt32Len,
    )
  payload += int64(vlen)
  checkMsgLenBound64(payload, "Bind parameter data")

proc preflightBindDirect*(
    portalName, stmtName: string, nParams, rfLen: int, payload: int64
) {.raises: [PgTypeError].} =
  ## Whole pre-flight for ``addBindDirect``. ``payload`` is what
  ## ``foldBindParam`` summed; the macro writes one format code per argument.
  preflightBindCounts(portalName, stmtName, nParams, nParams, rfLen)
  checkMsgLenBound64(
    calcBindMessageLength(
      portalName.len, stmtName.len, nParams, nParams, payload, rfLen
    ),
    "Bind message",
  )

proc addBind*(
    buf: var seq[byte],
    portalName: string,
    stmtName: string,
    paramFormats: openArray[int16],
    paramValues: openArray[Option[seq[byte]]],
    resultFormats: openArray[int16] = [],
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Append a Bind message to the buffer (extended query protocol).
  preflightBindCounts(
    portalName, stmtName, paramFormats.len, paramValues.len, resultFormats.len
  )
  var payload: int64 = 0
  for v in paramValues:
    if v.isSome:
      addBindPayload(payload, v.get.len)
  checkMsgLenBound64(
    calcBindMessageLength(
      portalName.len, stmtName.len, paramFormats.len, paramValues.len, payload,
      resultFormats.len,
    ),
    "Bind message",
  )
  withAtomicMessage(buf):
    let msgStart = buf.len
    buf.add(byte('B'))
    buf.addInt32(0) # length placeholder
    buf.addCString(portalName)
    buf.addCString(stmtName)
    # Parameter format codes
    buf.addCount16(paramFormats.len, "Bind parameter-format")
    for f in paramFormats:
      buf.addInt16(f)
    # Parameter values
    buf.addCount16(paramValues.len, "Bind parameter")
    for v in paramValues:
      if v.isNone:
        buf.addInt32(-1) # NULL
      else:
        let data = v.get
        buf.addLen32(data.len, "Bind parameter value")
        buf.appendBytes(data)
    # Result format codes
    buf.addCount16(resultFormats.len, "Bind result-format")
    for f in resultFormats:
      buf.addInt16(f)
    buf.patchMsgLen(msgStart)

proc addBindRaw*(
    buf: var seq[byte],
    portalName: string,
    stmtName: string,
    paramFormats: openArray[int16],
    paramData: openArray[byte],
    paramRanges: openArray[tuple[off: int32, len: int32]],
    resultFormats: openArray[int16] = [],
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Append Bind from raw buffer and ranges. ``len==-1`` is NULL; else
  ## ``paramData[off..<off+len]``. Raises ``PgTypeError`` for invalid ranges.
  preflightBindCounts(
    portalName, stmtName, paramFormats.len, paramRanges.len, resultFormats.len
  )
  var payload: int64 = 0
  for r in paramRanges:
    if r.len < -1:
      raise newException(PgTypeError, "addBindRaw: invalid range len " & $r.len)
    if r.len > 0:
      if r.off < 0:
        raise newException(PgTypeError, "addBindRaw: negative range off " & $r.off)
      if r.off.int64 + r.len.int64 > paramData.len.int64:
        raise newException(
          PgTypeError,
          "addBindRaw: range out of bounds (off=" & $r.off & ", len=" & $r.len &
            ", data.len=" & $paramData.len & ")",
        )
      addBindPayload(payload, r.len)
  checkMsgLenBound64(
    calcBindMessageLength(
      portalName.len, stmtName.len, paramFormats.len, paramRanges.len, payload,
      resultFormats.len,
    ),
    "Bind message",
  )
  withAtomicMessage(buf):
    let msgStart = buf.len
    buf.add(byte('B'))
    buf.addInt32(0) # length placeholder
    buf.addCString(portalName)
    buf.addCString(stmtName)
    buf.addCount16(paramFormats.len, "Bind parameter-format")
    for f in paramFormats:
      buf.addInt16(f)
    buf.addCount16(paramRanges.len, "Bind parameter")
    for r in paramRanges:
      if r.len == -1:
        buf.addInt32(-1)
      else:
        buf.addInt32(r.len)
        if r.len > 0:
          let oldLen = buf.len
          buf.setLen(oldLen + r.len)
          buf.writeBytesAt(oldLen, paramData.toOpenArray(r.off, r.off + r.len - 1))
    buf.addCount16(resultFormats.len, "Bind result-format")
    for f in resultFormats:
      buf.addInt16(f)
    buf.patchMsgLen(msgStart)

proc addDescribe*(
    buf: var seq[byte], kind: DescribeKind, name: string
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Append a Describe message to the buffer (portal or statement).
  checkNoNul(name, "describe name")
  checkMsgLenBound64(
    int64(describeLengthOverhead) + int64(name.len), "Describe message"
  )
  withAtomicMessage(buf):
    let msgStart = buf.len
    buf.add(byte('D'))
    buf.addInt32(0) # length placeholder
    buf.add(byte(kind))
    buf.addCString(name)
    buf.patchMsgLen(msgStart)

proc addExecute*(
    buf: var seq[byte], portalName: string, maxRows: int32 = 0
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Append an Execute message to the buffer. `maxRows` of 0 means unlimited.
  checkNoNul(portalName, "portal name")
  checkMsgLenBound64(
    int64(executeLengthOverhead) + int64(portalName.len), "Execute message"
  )
  withAtomicMessage(buf):
    let msgStart = buf.len
    buf.add(byte('E'))
    buf.addInt32(0) # length placeholder
    buf.addCString(portalName)
    buf.addInt32(maxRows)
    buf.patchMsgLen(msgStart)

proc addClose*(
    buf: var seq[byte], kind: DescribeKind, name: string
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Append a Close message to the buffer (portal or statement).
  checkNoNul(name, "close name")
  checkMsgLenBound64(int64(closeLengthOverhead) + int64(name.len), "Close message")
  withAtomicMessage(buf):
    let msgStart = buf.len
    buf.add(byte('C'))
    buf.addInt32(0) # length placeholder
    buf.add(byte(kind))
    buf.addCString(name)
    buf.patchMsgLen(msgStart)

proc addSync*(buf: var seq[byte]) =
  ## Append a Sync message to the buffer.
  buf.addFixedMsg(syncMsg)

proc addFlush*(buf: var seq[byte]) =
  ## Append a Flush message to the buffer.
  buf.addFixedMsg(flushMsg)

proc addCopyDone*(buf: var seq[byte]) =
  ## Append a CopyDone message to the buffer.
  buf.addFixedMsg(copyDoneMsg)

# Wrapper functions that return seq[byte] (for non-batched sends)

proc encodeParse*(
    stmtName: string, sql: string, paramTypeOids: openArray[int32] = []
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a standalone Parse message.
  result.addParse(stmtName, sql, paramTypeOids)

proc encodeBind*(
    portalName: string,
    stmtName: string,
    paramFormats: openArray[int16],
    paramValues: openArray[Option[seq[byte]]],
    resultFormats: openArray[int16] = [],
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a standalone Bind message.
  result.addBind(portalName, stmtName, paramFormats, paramValues, resultFormats)

proc encodeDescribe*(
    kind: DescribeKind, name: string
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a standalone Describe message.
  result.addDescribe(kind, name)

proc encodeExecute*(
    portalName: string, maxRows: int32 = 0
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a standalone Execute message.
  result.addExecute(portalName, maxRows)

proc encodeClose*(
    kind: DescribeKind, name: string
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a standalone Close message.
  result.addClose(kind, name)

proc encodeSync*(): seq[byte] {.raises: [].} =
  ## Encode a standalone Sync message.
  result = @[byte('S'), 0'u8, 0'u8, 0'u8, 4'u8]

const
  frontendMsgTags =
    {'B', 'C', 'c', 'D', 'd', 'E', 'F', 'f', 'H', 'P', 'p', 'Q', 'S', 'X'}
    ## Every message tag the frontend may write after startup.
  syncPointTags = {'Q', 'S', 'F'}
    ## The ones the backend answers with a `ReadyForQuery`: simple `Query`,
    ## `Sync` for an extended-query round trip, and fast-path `FunctionCall`.
    ## Nothing here writes `FunctionCall`, but the walk accepts the tag, so it
    ## must be classified or a caller writing one would look unsynchronised.
  inFlightExchangeTags = {'p', 'c', 'd', 'f'}
    ## Written inside an exchange the backend is already running: the password
    ## messages of the authentication it asked for, and the payload of a COPY
    ## a `Query` opened. Neither starts anything of its own, so the reply that
    ## ends the exchange ends these too.
  replyElicitingTags = frontendMsgTags - syncPointTags - inFlightExchangeTags - {'X'}
    ## Messages the backend answers without the answer ending anywhere: an
    ## extended-query batch that stops at `Flush` (as a cursor's does) has
    ## replies in flight and no synchronisation point to end them.

func owedForUnreadable(
    data: openArray[byte], i: int, walked: int
): tuple[syncPoints: int, unsynced: bool] {.raises: [].} =
  ## What to charge for the bytes `outstandingReplies` could not walk, from
  ## `i` on, having already counted `walked` sync points.
  ##
  ## Unreadable from the very first byte, `data` is the untagged startup
  ## packet, whose authentication exchange ends in exactly one `ReadyForQuery`
  ## that closes everything sent.
  ##
  ## Stopping part-way, the tail may hold sync points of its own, so it is
  ## charged the most it could hold: a frontend message is at least five bytes,
  ## so `(data.len - i) div 5` bounds them from above. That keeps the count on
  ## the overcounting side, where the cost is only a needless reconnect.
  if i <= 0:
    (1, false)
  else:
    (walked + max((data.len - i) div 5, 1), true)

proc outstandingReplies*(
    data: openArray[byte]
): tuple[syncPoints: int, unsynced: bool] {.raises: [].} =
  ## What `data` leaves the backend owing: `syncPoints` is the number of
  ## `ReadyForQuery` replies it must send, and `unsynced` says whether replies
  ## were asked for past the last of them, with nothing to close the stream.
  ##
  ## Read off the bytes rather than declared by whoever assembled them: no
  ## build site has to remember to say so, and a batch carrying one `Sync` per
  ## operation is counted as the several replies it is actually owed.
  ##
  ## Framing this cannot walk is charged conservatively (`owedForUnreadable`):
  ## overcounting only retires a reusable connection, while undercounting hands
  ## the next borrower a stream with someone else's reply still in it.
  var i = 0
  while i < data.len:
    if i + 5 > data.len or char(data[i]) notin frontendMsgTags:
      return owedForUnreadable(data, i, result.syncPoints)
    let msgLen = int64(decodeInt32(data, i + 1))
    if msgLen < 4 or int64(i) + 1 + msgLen > int64(data.len):
      return owedForUnreadable(data, i, result.syncPoints)
    let tag = char(data[i])
    if tag in syncPointTags:
      inc result.syncPoints
      result.unsynced = false
    elif tag in replyElicitingTags:
      result.unsynced = true
    i += 1 + int(msgLen)

proc encodeFlush*(): seq[byte] {.raises: [].} =
  ## Encode a standalone Flush message.
  result = @[byte('H'), 0'u8, 0'u8, 0'u8, 4'u8]

proc encodeTerminate*(): seq[byte] {.raises: [].} =
  ## Encode a Terminate message to close the connection.
  result = @[byte('X'), 0'u8, 0'u8, 0'u8, 4'u8]

proc encodeCancelRequest*(pid: int32, secretKey: int32): seq[byte] {.raises: [].} =
  ## Encode a CancelRequest message with a 4-byte (protocol 3.0) key.
  result = newSeqOfCap[byte](16)
  result.addInt32(16)
  result.addInt32(80877102)
  result.addInt32(pid)
  result.addInt32(secretKey)

proc encodeCancelRequest*(
    pid: int32, secretKey: openArray[byte]
): seq[byte] {.raises: [PgTypeError].} =
  ## Encode a CancelRequest message with the key from BackendKeyData. Raises
  ## ``PgTypeError`` unless the key is 4 to 256 bytes.
  if secretKey.len < MinCancelKeyLen or secretKey.len > MaxCancelKeyLen:
    raise newException(
      PgTypeError,
      "encodeCancelRequest: cancel key must be " & $MinCancelKeyLen & " to " &
        $MaxCancelKeyLen & " bytes, got " & $secretKey.len,
    )
  let total = 12 + secretKey.len
  result = newSeqOfCap[byte](total)
  result.addInt32(int32(total))
  result.addInt32(80877102)
  result.addInt32(pid)
  result.add(secretKey)

proc checkCopyDataLen*(dataLen: int) {.inline.} =
  ## Guard CopyData Int32 length (payload+4). Exported for testing only.
  if dataLen > maxInt32Len - 4:
    raise newException(
      PgTypeError,
      "CopyData payload length " & $dataLen & " exceeds protocol maximum of " &
        $(maxInt32Len - 4),
    )

proc encodeCopyData*(
    buf: var seq[byte], data: openArray[byte]
) {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode CopyData message. Raises ``PgTypeError`` for oversized payload.
  checkCopyDataLen(data.len)
  let msgLen = int32(4 + data.len)
  let oldLen = buf.len
  buf.setLen(oldLen + 5 + data.len)
  buf[oldLen] = byte('d')
  buf.writeBE32(oldLen + 1, msgLen)
  buf.writeBytesAt(oldLen + 5, data)

proc encodeCopyDone*(): seq[byte] {.raises: [].} =
  ## Encode a standalone CopyDone message.
  result = @[byte('c'), 0'u8, 0'u8, 0'u8, 4'u8]

proc encodeCopyFail*(
    errorMsg: string
): seq[byte] {.raises: [PgTypeError, PgProtocolError].} =
  ## Encode a CopyFail message to abort a COPY operation with an error.
  result.add(byte('f'))
  result.addInt32(0) # length placeholder
  result.addCString(errorMsg)
  result.patchLen()

# Backend message parsing (internal helpers)

proc rejectTrailing(body: openArray[byte], offset: int, label: string) {.inline.} =
  ## Reject trailing bytes past the last consumed field.
  if offset != body.len:
    raise newException(
      PgProtocolError, label & ": trailing data (" & $(body.len - offset) & " bytes)"
    )

proc parseAuthentication(body: openArray[byte]): BackendMessage =
  if body.len < 4:
    raise newException(PgProtocolError, "Authentication message too short")

  let authType = decodeInt32(body, 0)
  case authType
  of 0:
    result = BackendMessage(kind: bmkAuthenticationOk)
    rejectTrailing(body, 4, "AuthenticationOk")
  of 3:
    result = BackendMessage(kind: bmkAuthenticationCleartextPassword)
    rejectTrailing(body, 4, "AuthenticationCleartextPassword")
  of 5:
    if body.len < 8:
      raise newException(PgProtocolError, "MD5 auth message too short")
    result = BackendMessage(kind: bmkAuthenticationMD5Password)
    for i, b in body[4 .. 7]:
      result.md5Salt[i] = b
    rejectTrailing(body, 8, "AuthenticationMD5Password")
  of 10:
    # SASL
    result = BackendMessage(kind: bmkAuthenticationSASL)
    result.saslMechanisms = @[]
    var offset = 4
    var terminated = false
    while offset < body.len:
      let (mechanism, consumed) = decodeCString(body, offset)
      offset += consumed
      if mechanism.len == 0:
        terminated = true
        break
      # Bound advertised list before adding to survive a hostile pre-auth server.
      if result.saslMechanisms.len >= MaxSaslMechanisms:
        raise newException(
          PgProtocolError,
          "AuthenticationSASL: mechanism count exceeds maximum of " & $MaxSaslMechanisms,
        )
      result.saslMechanisms.add(mechanism)
    if not terminated:
      raise newException(
        PgProtocolError, "AuthenticationSASL: missing mechanism list terminator"
      )
    rejectTrailing(body, offset, "AuthenticationSASL")
  of 11:
    # Rest is challenge payload.
    result = BackendMessage(kind: bmkAuthenticationSASLContinue)
    result.saslData = @(body.toOpenArray(4, body.len - 1))
  of 12:
    # Rest is server-final payload.
    result = BackendMessage(kind: bmkAuthenticationSASLFinal)
    result.saslFinalData = @(body.toOpenArray(4, body.len - 1))
  else:
    raise newException(PgProtocolError, "Unknown authentication type: " & $authType)

proc parseBackendKeyData(body: openArray[byte]): BackendMessage =
  if body.len < 4 + MinCancelKeyLen:
    raise newException(PgProtocolError, "BackendKeyData message too short")
  if body.len > 4 + MaxCancelKeyLen:
    raise newException(
      PgProtocolError,
      "BackendKeyData: cancel key of " & $(body.len - 4) & " bytes exceeds maximum of " &
        $MaxCancelKeyLen,
    )
  result = BackendMessage(kind: bmkBackendKeyData)
  result.backendPid = decodeInt32(body, 0)
  result.backendSecretKey = @(body.toOpenArray(4, body.len - 1))

proc parseCommandComplete(body: openArray[byte]): BackendMessage =
  result = BackendMessage(kind: bmkCommandComplete)
  let (tag, consumed) = decodeCString(body, 0)
  result.commandTag = tag
  rejectTrailing(body, consumed, "CommandComplete")

proc parseDataRow(body: openArray[byte]): BackendMessage =
  if body.len < 2:
    raise newException(PgProtocolError, "DataRow message too short")
  result = BackendMessage(kind: bmkDataRow)
  let numCols = decodeInt16(body, 0)
  if numCols < 0:
    raise newException(PgProtocolError, "DataRow: invalid column count " & $numCols)
  result.columns = newSeq[Option[seq[byte]]](numCols)
  var offset = 2
  for i in 0 ..< numCols:
    if offset + 4 > body.len:
      raise newException(PgProtocolError, "DataRow: unexpected end of data")
    let colLen = decodeInt32(body, offset)
    offset += 4
    if colLen < -1:
      raise newException(PgProtocolError, "DataRow: invalid column length " & $colLen)
    elif colLen == -1:
      result.columns[i] = none(seq[byte])
    else:
      if offset + colLen > body.len:
        raise newException(PgProtocolError, "DataRow: column data truncated")
      result.columns[i] = some(@(body.toOpenArray(offset, offset + colLen - 1)))
      offset += colLen
  rejectTrailing(body, offset, "DataRow")

proc parseErrorOrNotice(body: openArray[byte], isError: bool): BackendMessage =
  # Empty body would surface as an empty PgQueryError.
  let name = if isError: "ErrorResponse" else: "NoticeResponse"
  if body.len == 0:
    raise newException(PgProtocolError, name & ": empty body")
  if isError:
    result = BackendMessage(kind: bmkErrorResponse)
    result.errorFields = @[]
  else:
    result = BackendMessage(kind: bmkNoticeResponse)
    result.noticeFields = @[]
  var offset = 0
  var fieldCount = 0
  var terminated = false
  while offset < body.len:
    let fieldType = char(body[offset])
    inc offset
    if fieldType == '\0':
      terminated = true
      rejectTrailing(body, offset, name)
      break
    let (value, consumed) = decodeCString(body, offset)
    offset += consumed
    # Bound field count before allocating: a hostile ~1 GiB body could otherwise
    # produce hundreds of millions of two-byte fields, amplifying allocation.
    if fieldCount >= MaxErrorOrNoticeFields:
      raise newException(
        PgProtocolError,
        name & ": field count exceeds maximum of " & $MaxErrorOrNoticeFields,
      )
    inc fieldCount
    let field = ErrorField(code: fieldType, value: value)
    if isError:
      result.errorFields.add(field)
    else:
      result.noticeFields.add(field)
  if not terminated:
    raise newException(PgProtocolError, name & ": missing field list terminator")
  if fieldCount == 0:
    # A lone terminator would otherwise surface as an empty PgQueryError.
    raise newException(PgProtocolError, name & ": empty field list")

proc parseNotification(body: openArray[byte]): BackendMessage =
  if body.len < 4:
    raise newException(PgProtocolError, "Notification message too short")
  result = BackendMessage(kind: bmkNotificationResponse)
  result.notifPid = decodeInt32(body, 0)
  var offset = 4
  let (channel, consumed1) = decodeCString(body, offset)
  result.notifChannel = channel
  offset += consumed1
  let (payload, consumed2) = decodeCString(body, offset)
  result.notifPayload = payload
  offset += consumed2
  rejectTrailing(body, offset, "NotificationResponse")

proc parseParameterStatus(body: openArray[byte]): BackendMessage =
  result = BackendMessage(kind: bmkParameterStatus)
  let (name, consumed) = decodeCString(body, 0)
  result.paramName = name
  let (value, consumed2) = decodeCString(body, consumed)
  result.paramValue = value
  rejectTrailing(body, consumed + consumed2, "ParameterStatus")

proc parseRowDescription(body: openArray[byte]): BackendMessage =
  if body.len < 2:
    raise newException(PgProtocolError, "RowDescription message too short")
  result = BackendMessage(kind: bmkRowDescription)
  let numFields = decodeInt16(body, 0)
  if numFields < 0:
    raise
      newException(PgProtocolError, "RowDescription: invalid field count " & $numFields)
  result.fields = newSeq[FieldDescription](numFields)
  var offset = 2
  for i in 0 ..< numFields:
    let (name, consumed) = decodeCString(body, offset)
    offset += consumed
    if offset + 18 > body.len:
      raise newException(PgProtocolError, "RowDescription: unexpected end of data")
    result.fields[i] = FieldDescription(
      name: name,
      tableOid: decodeInt32(body, offset),
      columnAttrNum: decodeInt16(body, offset + 4),
      typeOid: decodeInt32(body, offset + 6),
      typeSize: decodeInt16(body, offset + 10),
      typeMod: decodeInt32(body, offset + 12),
      formatCode: decodeInt16(body, offset + 16),
    )
    offset += 18
  rejectTrailing(body, offset, "RowDescription")

proc parseReadyForQuery(body: openArray[byte]): BackendMessage =
  if body.len < 1:
    raise newException(PgProtocolError, "ReadyForQuery message too short")
  result = BackendMessage(kind: bmkReadyForQuery)
  case char(body[0])
  of 'I':
    result.txStatus = tsIdle
  of 'T':
    result.txStatus = tsInTransaction
  of 'E':
    result.txStatus = tsInFailedTransaction
  else:
    raise newException(PgProtocolError, "Unknown transaction status: " & $char(body[0]))
  rejectTrailing(body, 1, "ReadyForQuery")

proc parseParameterDescription(body: openArray[byte]): BackendMessage =
  if body.len < 2:
    raise newException(PgProtocolError, "ParameterDescription too short")
  result = BackendMessage(kind: bmkParameterDescription)
  let numParams = decodeInt16(body, 0)
  if numParams < 0:
    raise newException(
      PgProtocolError, "ParameterDescription: invalid param count " & $numParams
    )
  result.paramTypeOids = newSeq[int32](numParams)
  var offset = 2
  for i in 0 ..< numParams:
    if offset + 4 > body.len:
      raise newException(PgProtocolError, "ParameterDescription truncated")
    result.paramTypeOids[i] = decodeInt32(body, offset)
    offset += 4
  rejectTrailing(body, offset, "ParameterDescription")

proc parseNegotiateProtocolVersion(body: openArray[byte]): BackendMessage =
  if body.len < 8:
    raise newException(PgProtocolError, "NegotiateProtocolVersion message too short")
  result = BackendMessage(kind: bmkNegotiateProtocolVersion)
  result.negotiatedVersion = decodeInt32(body, 0)
  let n = decodeInt32(body, 4)
  if n < 0:
    raise newException(
      PgProtocolError, "NegotiateProtocolVersion: invalid option count " & $n
    )
  # Cap allocation against a hostile `n` before the loop reads any bytes.
  if n > MaxNegotiateProtocolOptions:
    raise newException(
      PgProtocolError,
      "NegotiateProtocolVersion: option count " & $n & " exceeds maximum of " &
        $MaxNegotiateProtocolOptions,
    )
  if int64(n) > int64(body.len - 8):
    raise newException(
      PgProtocolError, "NegotiateProtocolVersion: option count " & $n & " exceeds body"
    )
  result.unrecognizedOptions = newSeq[string](n)
  var offset = 8
  for i in 0 ..< n:
    let (opt, consumed) = decodeCString(body, offset)
    result.unrecognizedOptions[i] = opt
    offset += consumed
  rejectTrailing(body, offset, "NegotiateProtocolVersion")

proc parseCopyResponse(
    body: openArray[byte], kind: BackendMessageKind
): BackendMessage =
  let label = if kind == bmkCopyBothResponse: "CopyBothResponse" else: "CopyResponse"
  if body.len < 3:
    raise newException(PgProtocolError, label & " message too short")
  result = BackendMessage(kind: kind)
  case body[0]
  of 0:
    result.copyFormat = cfText
  of 1:
    result.copyFormat = cfBinary
  else:
    raise newException(PgProtocolError, label & ": unknown overall format " & $body[0])
  let numCols = decodeInt16(body, 1)
  if numCols < 0:
    raise newException(PgProtocolError, label & ": invalid column count " & $numCols)
  result.copyColumnFormats = newSeq[int16](numCols)
  var offset = 3
  for i in 0 ..< numCols:
    if offset + 2 > body.len:
      raise newException(PgProtocolError, label & " truncated")
    let fmt = decodeInt16(body, offset)
    # Column codes are 0/1; text-format copies require all zeros.
    if fmt != 0 and fmt != 1:
      raise newException(
        PgProtocolError, label & ": unknown column format " & $fmt & " at column " & $i
      )
    if result.copyFormat == cfText and fmt != 0:
      raise newException(
        PgProtocolError,
        label & ": column " & $i & " format " & $fmt & " in a text-format copy",
      )
    result.copyColumnFormats[i] = fmt
    offset += 2
  rejectTrailing(body, offset, label)

proc newRowData*(
    numCols: int16, colFormats: seq[int16] = @[], colTypeOids: seq[int32] = @[]
): RowData =
  ## Create a new RowData flat buffer for accumulating DataRow messages.
  RowData(
    buf: @[],
    cellIndex: @[],
    numCols: numCols,
    colFormats: colFormats,
    colTypeOids: colTypeOids,
  )

proc reuseRowData*(
    rd: RowData,
    numCols: int16,
    colFormats: sink seq[int16],
    colTypeOids: sink seq[int32],
): RowData =
  ## Create a new RowData that takes over the old buffer's capacity via move.
  ## `rd` remains a valid ref but its `buf`/`cellIndex` are emptied — callers
  ## still holding `rd` must not read row data through it after this call.
  ## `fields` and the name cache are not carried over: set `fields` again for
  ## name-based access.
  result = RowData(
    buf: move rd.buf,
    cellIndex: move rd.cellIndex,
    numCols: numCols,
    colFormats: colFormats,
    colTypeOids: colTypeOids,
  )
  result.buf.setLen(0)
  result.cellIndex.setLen(0)

proc reuseRowData*(rd: RowData, numCols: int16): RowData =
  ## Create a new RowData that takes over the old buffer's capacity via move,
  ## without format metadata. `rd` remains a valid ref but its
  ## `buf`/`cellIndex`/`colFormats`/`colTypeOids` are emptied — callers still
  ## holding `rd` must not read row data or formats through it after this call.
  ## `fields` and the name cache are not carried over, as in the overload above.
  result = RowData(
    buf: move rd.buf,
    cellIndex: move rd.cellIndex,
    numCols: numCols,
    colFormats: move rd.colFormats,
    colTypeOids: move rd.colTypeOids,
  )
  result.buf.setLen(0)
  result.cellIndex.setLen(0)
  result.colFormats.setLen(0)
  result.colTypeOids.setLen(0)

proc clone*(row: Row): Row =
  ## Return a deep copy of `row` with an independent `RowData` backing buffer
  ## containing only this single row. Use this to retain rows from a
  ## `queryEach` callback beyond the callback's lifetime — the original
  ## buffer is reused for subsequent rows and would otherwise be overwritten.
  ## Raises ``PgTypeError`` if ``row`` does not lie inside its ``RowData``
  ## (see ``cellSpan``; a negative ``numCols`` included) or its cells total
  ## over ``int32.high`` bytes; a Row without data clones to another one.
  if row.data == nil:
    return Row(data: nil, rowIdx: 0)
  let src = row.data
  # A hand-built RowData can carry a negative numCols (the fields are public);
  # no cell in it is addressable then, so reject it the way cellSpan rejects
  # out-of-range coordinates instead of returning a Row whose len is negative.
  if src.numCols < 0:
    raise
      newException(PgTypeError, "RowData has negative numCols (" & $src.numCols & ")")
  let numCols = int(src.numCols)
  # int64: the copy can exceed int32, and where `int` is 32-bit the running sum
  # would wrap before the guard below could fire.
  var total: int64 = 0
  for i in 0 ..< numCols:
    total += int64(max(row.cellSpan(i).len, 0))
    # Hand-built cells may overlap, so the copy can outgrow the int32 offsets.
    if total > int64(int32.high):
      raise newException(PgTypeError, "row too large to clone (" & $total & " bytes)")
  let rd = RowData(
    numCols: src.numCols,
    colFormats: src.colFormats,
    colTypeOids: src.colTypeOids,
    fields: src.fields,
    colMap: src.colMap,
    cellIndex: newSeq[int32](numCols * 2),
    buf: newSeq[byte](int(total)),
  )
  var pos = 0
  for i in 0 ..< numCols:
    let c = row.cellSpan(i)
    if c.len == -1:
      rd.cellIndex[i * 2] = 0'i32
      rd.cellIndex[i * 2 + 1] = -1'i32
    elif c.len == 0:
      rd.cellIndex[i * 2] = 0'i32
      rd.cellIndex[i * 2 + 1] = 0'i32
    else:
      rd.buf.writeBytesAt(pos, src.buf.toOpenArray(c.off, c.off + c.len - 1))
      rd.cellIndex[i * 2] = int32(pos)
      rd.cellIndex[i * 2 + 1] = int32(c.len)
      pos += c.len
  Row(data: rd, rowIdx: 0)

proc buildResultFormats*(fields: openArray[FieldDescription]): seq[int16] =
  ## Build per-column binary format codes: 1 for known safe types, 0 for others.
  result = newSeq[int16](fields.len)
  for i, f in fields:
    result[i] = if isBinarySafeOid(f.typeOid): 1'i16 else: 0'i16

proc parseDataRowInto*(body: openArray[byte], rd: RowData) =
  ## Parse DataRow directly into RowData flat buffer.
  if body.len < 2:
    raise newException(PgProtocolError, "DataRow message too short")

  let numCols = decodeInt16(body, 0)
  if numCols < 0:
    raise newException(PgProtocolError, "DataRow: invalid column count " & $numCols)
  # cellInfo strides cellIndex by rd.numCols; a mismatched row would misalign
  # every subsequent row (wrong-cell reads or IndexDefect).
  if numCols != rd.numCols:
    raise newException(
      PgProtocolError,
      "DataRow: column count " & $numCols & " does not match RowDescription " &
        $rd.numCols,
    )

  # Check cumulative buffer size before any mutation
  let bufBase = rd.buf.len
  let dataLen = body.len - 2
  if bufBase + dataLen > int32.high:
    raise newException(
      PgProtocolError, "DataRow: result set exceeds maximum addressable size (2 GiB)"
    )

  # Pre-extend cellIndex for this row
  let cellBase = rd.cellIndex.len
  rd.cellIndex.setLen(cellBase + int(numCols) * 2)

  # Bulk-copy everything after the 2-byte numCols into rd.buf
  rd.buf.setLen(bufBase + dataLen)
  if dataLen > 0:
    rd.buf.writeBytesAt(bufBase, body.toOpenArray(2, 2 + dataLen - 1))

  # Walk the copied buffer to build cellIndex
  var pos = bufBase # current position in rd.buf
  let bufEnd = bufBase + dataLen
  for i in 0 ..< numCols:
    if pos + 4 > bufEnd:
      rd.cellIndex.setLen(cellBase)
      rd.buf.setLen(bufBase)
      raise newException(PgProtocolError, "DataRow: unexpected end of data")
    # Decode column length from copied buffer (big-endian int32)
    let colLen = fromBE32(rd.buf, pos)
    pos += 4
    let ci = cellBase + int(i) * 2
    if colLen < -1:
      rd.cellIndex.setLen(cellBase)
      rd.buf.setLen(bufBase)
      raise newException(PgProtocolError, "DataRow: invalid column length " & $colLen)
    elif colLen == -1:
      rd.cellIndex[ci] = 0'i32
      rd.cellIndex[ci + 1] = -1'i32
    else:
      if pos + colLen > bufEnd:
        rd.cellIndex.setLen(cellBase)
        rd.buf.setLen(bufBase)
        raise newException(PgProtocolError, "DataRow: column data truncated")
      rd.cellIndex[ci] = int32(pos)
      rd.cellIndex[ci + 1] = colLen
      pos += int(colLen)
  if pos != bufEnd:
    rd.cellIndex.setLen(cellBase)
    rd.buf.setLen(bufBase)
    raise newException(
      PgProtocolError, "DataRow: trailing data (" & $(bufEnd - pos) & " bytes)"
    )

# Streaming backend message parser

proc parseBackendMessage*(
    buf: openArray[byte],
    consumed: var int,
    rowData: RowData = nil,
    maxLen: int = DefaultMaxBackendMessageLen,
    skipDataRow: bool = false,
): ParseResult {.raises: [PgProtocolError].} =
  ## Parse one backend message. Sets ``consumed`` bytes. Rejects messages over
  ## ``maxLen`` (``<= 0`` disables the cap, for tests; production resolves it via
  ## ``effectiveMaxMessageSize``). A non-nil ``rowData`` receives each DataRow;
  ## otherwise, with ``skipDataRow``, DataRow is framed only.
  consumed = 0

  # Need at least 5 bytes: 1 type + 4 length
  if buf.len < 5:
    return ParseResult(state: psIncomplete)

  let msgType = char(buf[0])
  let msgLen = decodeInt32(buf, 1) # includes self but not type byte

  if msgLen < 4:
    raise newException(PgProtocolError, "Invalid message length: " & $msgLen)
  # Compare in int64 to avoid overflow on 32-bit platforms where `int` is
  # 32-bit and `msgLen + 1` would wrap when msgLen approaches int32.high.
  # Total message size is `msgLen + 1` (type byte), so reject when that
  # would exceed maxLen, i.e. when `msgLen >= maxLen`.
  if maxLen > 0 and int64(msgLen) >= int64(maxLen):
    raise newException(
      PgProtocolError,
      "Backend message too large: " & $msgLen & " bytes (max " & $maxLen & ")",
    )

  let totalLen = int(msgLen) + 1 # type byte + length field + body
  if buf.len < totalLen:
    return ParseResult(state: psIncomplete)

  # Body is the region after type byte and 4-byte length
  let bodyStart = 5
  let bodyLen = int(msgLen) - 4 # msgLen includes the 4-byte length field itself
  template body(): untyped =
    buf.toOpenArray(bodyStart, bodyStart + bodyLen - 1)

  var msg: BackendMessage

  case msgType
  of 'R':
    msg = parseAuthentication(body)
  of 'K':
    msg = parseBackendKeyData(body)
  of 'C':
    msg = parseCommandComplete(body)
  of 'D':
    if rowData != nil:
      parseDataRowInto(body, rowData)
      consumed = totalLen
      return ParseResult(state: psDataRow)
    elif skipDataRow:
      # Caller does not want the row — skip decoding entirely to avoid the
      # per-row seq[Option[seq[byte]]] + per-cell seq allocation.
      consumed = totalLen
      return ParseResult(state: psDataRow)
    else:
      msg = parseDataRow(body)
  of 'E':
    msg = parseErrorOrNotice(body, isError = true)
  of 'N':
    msg = parseErrorOrNotice(body, isError = false)
  of 'A':
    msg = parseNotification(body)
  of 'S':
    msg = parseParameterStatus(body)
  of 'T':
    msg = parseRowDescription(body)
  of 'Z':
    msg = parseReadyForQuery(body)
  of 't':
    msg = parseParameterDescription(body)
  of 'v':
    msg = parseNegotiateProtocolVersion(body)
  of '1':
    rejectTrailing(body, 0, "ParseComplete")
    msg = BackendMessage(kind: bmkParseComplete)
  of '2':
    rejectTrailing(body, 0, "BindComplete")
    msg = BackendMessage(kind: bmkBindComplete)
  of '3':
    rejectTrailing(body, 0, "CloseComplete")
    msg = BackendMessage(kind: bmkCloseComplete)
  of 'I':
    rejectTrailing(body, 0, "EmptyQueryResponse")
    msg = BackendMessage(kind: bmkEmptyQueryResponse)
  of 'n':
    rejectTrailing(body, 0, "NoData")
    msg = BackendMessage(kind: bmkNoData)
  of 's':
    rejectTrailing(body, 0, "PortalSuspended")
    msg = BackendMessage(kind: bmkPortalSuspended)
  of 'G':
    msg = parseCopyResponse(body, bmkCopyInResponse)
  of 'H':
    msg = parseCopyResponse(body, bmkCopyOutResponse)
  of 'W':
    msg = parseCopyResponse(body, bmkCopyBothResponse)
  of 'd':
    msg = BackendMessage(kind: bmkCopyData)
    msg.copyData = @(body)
  of 'c':
    rejectTrailing(body, 0, "CopyDone")
    msg = BackendMessage(kind: bmkCopyDone)
  else:
    raise newException(PgProtocolError, "Unknown backend message type: " & msgType)

  consumed = totalLen
  result = ParseResult(state: psComplete, message: msg)

func typeByte*(kind: BackendMessageKind): char =
  ## The protocol type byte of ``kind``, for error messages.
  case kind
  of bmkAuthenticationOk .. bmkAuthenticationSASLFinal: 'R'
  of bmkBackendKeyData: 'K'
  of bmkBindComplete: '2'
  of bmkCloseComplete: '3'
  of bmkCommandComplete: 'C'
  of bmkCopyInResponse: 'G'
  of bmkCopyOutResponse: 'H'
  of bmkCopyBothResponse: 'W'
  of bmkCopyData: 'd'
  of bmkCopyDone: 'c'
  of bmkDataRow: 'D'
  of bmkEmptyQueryResponse: 'I'
  of bmkErrorResponse: 'E'
  of bmkNegotiateProtocolVersion: 'v'
  of bmkNoData: 'n'
  of bmkNoticeResponse: 'N'
  of bmkNotificationResponse: 'A'
  of bmkParameterDescription: 't'
  of bmkParameterStatus: 'S'
  of bmkParseComplete: '1'
  of bmkPortalSuspended: 's'
  of bmkReadyForQuery: 'Z'
  of bmkRowDescription: 'T'

# Utility

proc formatError*(fields: seq[ErrorField]): string =
  ## Format error fields into a human-readable error message with severity, SQLSTATE, detail, and hint.
  let severity = getErrorField(fields, 'S')
  let code = getErrorField(fields, 'C')
  let message = getErrorField(fields, 'M')
  let detail = getErrorField(fields, 'D')
  let hint = getErrorField(fields, 'H')
  result = severity & ": " & message
  if code.len > 0:
    result.add(" (SQLSTATE " & code & ")")
  if detail.len > 0:
    result.add("\nDETAIL: " & detail)
  if hint.len > 0:
    result.add("\nHINT: " & hint)

# Binary COPY format helpers

proc addCopyBinaryHeader*(buf: var seq[byte]) =
  ## Append the PostgreSQL binary COPY header (signature + flags + extension area).
  buf.appendBytes(pgCopyBinaryHeader)

proc addCopyBinaryTrailer*(buf: var seq[byte]) =
  ## Append the binary COPY trailer (int16 = -1).
  let oldLen = buf.len
  buf.setLen(oldLen + 2)
  buf[oldLen] = 0xFF'u8
  buf[oldLen + 1] = 0xFF'u8

proc addCopyTupleStart*(buf: var seq[byte], numCols: int16) =
  ## Start a new tuple in binary COPY format with the given column count.
  buf.addInt16(numCols)

proc addCopyFieldNull*(buf: var seq[byte]) =
  ## Append a NULL field in binary COPY format.
  buf.addInt32(-1'i32)

proc addCopyFieldInt16*(buf: var seq[byte], val: int16) =
  ## Append an int16 field in binary COPY format.
  buf.addInt32(2'i32)
  buf.addInt16(val)

proc addCopyFieldInt32*(buf: var seq[byte], val: int32) =
  ## Append an int32 field in binary COPY format.
  buf.addInt32(4'i32)
  buf.addInt32(val)

proc addCopyFieldInt64*(buf: var seq[byte], val: int64) =
  ## Append an int64 field in binary COPY format.
  buf.addInt32(8'i32)
  buf.addInt64(val)

proc addCopyFieldFloat64*(buf: var seq[byte], val: float64) =
  ## Append a float64 field in binary COPY format.
  buf.addCopyFieldInt64(cast[int64](val))

proc addCopyFieldFloat32*(buf: var seq[byte], val: float32) =
  ## Append a float32 field in binary COPY format.
  buf.addCopyFieldInt32(cast[int32](val))

proc addCopyFieldBool*(buf: var seq[byte], val: bool) =
  ## Append a boolean field in binary COPY format.
  buf.addInt32(1'i32)
  buf.add(if val: 1'u8 else: 0'u8)

proc addCopyFieldText*(buf: var seq[byte], val: openArray[byte]) =
  ## Append a raw byte field in binary COPY format.
  buf.addLen32(val.len, "COPY field")
  buf.appendBytes(val)

proc addCopyFieldString*(buf: var seq[byte], val: string) =
  ## Append a string field in binary COPY format.
  buf.addLen32(val.len, "COPY field")
  if val.len > 0:
    buf.appendBytes(val.toOpenArrayByte(0, val.high))

# Replication protocol helpers

proc encodeStandbyStatusUpdate*(
    receiveLsn, flushLsn, applyLsn, sendTime: int64, reply: byte
): seq[byte] {.raises: [].} =
  ## Encode a Standby Status Update as a CopyData message.
  ## The inner format is: byte 'r' + receiveLsn(8) + flushLsn(8) + applyLsn(8) + sendTime(8) + reply(1) = 34 bytes payload.
  result.add(byte('d')) # CopyData message type
  result.addInt32(int32(4 + 1 + 8 + 8 + 8 + 8 + 1)) # length: self(4) + payload(34)
  result.add(byte('r'))
  result.addInt64(receiveLsn)
  result.addInt64(flushLsn)
  result.addInt64(applyLsn)
  result.addInt64(sendTime)
  result.add(reply)
