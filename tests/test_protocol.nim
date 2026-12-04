import std/[unittest, options, strutils, tables, deques, importutils]

import ../async_postgres/[async_backend, pg_bytes, pg_protocol, pg_errors]
import ../async_postgres/pg_connection/buffer_io
import ../async_postgres/pg_connection/notify
import ../async_postgres/pg_connection/simple_query
import ../async_postgres/pg_connection/types
import ../async_postgres/pg_types/[core, encoding]

privateAccess(PgConnection)

# `calcStartupBudget` / `checkCopyDataLen` come from pg_protocol directly: they
# are off the `async_postgres` whitelist.
proc parseBackendMessage(buf: var seq[byte]): ParseResult =
  ## Test-only wrapper that preserves the old var-buf interface.
  var consumed: int
  result = parseBackendMessage(buf, consumed)
  if consumed > 0:
    buf = buf[consumed .. ^1]

suite "Byte helpers":
  test "encodeInt16 / decodeInt16 roundtrip":
    for val in [0'i16, 1, 255, 256, -1, int16.high, int16.low]:
      let encoded = encodeInt16(val)
      let decoded = decodeInt16(encoded, 0)
      check decoded == val

  test "encodeInt32 / decodeInt32 roundtrip":
    for val in [0'i32, 1, 255, 65536, -1, int32.high, int32.low]:
      let encoded = encodeInt32(val)
      let decoded = decodeInt32(encoded, 0)
      check decoded == val

  test "addInt16 / addInt32":
    var buf: seq[byte] = @[]
    buf.addInt16(0x0102)
    check buf == @[1'u8, 2]
    buf.addInt32(0x03040506)
    check buf == @[1'u8, 2, 3, 4, 5, 6]

  test "addCString":
    var buf: seq[byte] = @[]
    buf.addCString("abc")
    check buf == @[byte('a'), byte('b'), byte('c'), 0'u8]

  test "addCString empty":
    var buf: seq[byte] = @[]
    buf.addCString("")
    check buf == @[0'u8]

  test "addCString rejects embedded NUL":
    var buf: seq[byte] = @[]
    expect(PgTypeError):
      buf.addCString("abc\0def")
    expect(PgTypeError):
      buf.addCString("\0")
    expect(PgTypeError):
      buf.addCString("trailing\0")
    expect(PgTypeError):
      buf.addCString("\0leading")

  test "addCString NUL rejection is catchable as PgError":
    # The direct exec/query path reaches addCString without a pre-flight
    # validateParseMsg, so it has to satisfy the same `except PgError` contract.
    var buf: seq[byte] = @[]
    expect(PgError):
      buf.addCString("a\0b")

  test "addCString leaves buffer unchanged on rejection":
    var buf: seq[byte] = @[byte('x')]
    try:
      buf.addCString("a\0b")
    except PgTypeError:
      discard
    check buf == @[byte('x')]

  test "encodeStartup rejects NUL in user":
    expect(PgTypeError):
      discard encodeStartup("alice\0is_superuser", "db")

  test "encodeStartup rejects NUL in database":
    expect(PgTypeError):
      discard encodeStartup("alice", "db\0options=-c")

  test "encodeStartup rejects NUL in extra params":
    expect(PgTypeError):
      discard encodeStartup(
        "alice", "db", [("application_name", "app\0options=-c log_statement=all")]
      )
    expect(PgTypeError):
      discard encodeStartup("alice", "db", [("app\0name", "value")])

  test "encodeStartup rejects empty key in extra params":
    # Empty key would encode as a lone NUL, matching the parameter-list
    # terminator and silently truncating the remaining parameters.
    expect(PgTypeError):
      discard encodeStartup("alice", "db", [("", "value")])
    expect(PgTypeError):
      discard
        encodeStartup("alice", "db", [("application_name", "app"), ("", "injected")])

  test "encodeStartup rejects oversized total payload up front":
    # Cross-checked against the encoder's own output, so a term missing from
    # the pre-flight shows up as a length mismatch.
    check calcStartupBudget(int(int32.high) - 16, 2) > int64(maxInt32Len)
    check calcStartupBudget(1, 2) < int64(maxInt32Len)
    check calcStartupBudget(1, 2) == int64(encodeStartup("a", "db").len)
    check encodeStartup("a", "db").len < maxInt32Len

  test "encodeStartup rejects oversized database payload up front":
    check calcStartupBudget(1, int(int32.high) - 16) > int64(maxInt32Len)
    check calcStartupBudget(1, 1) < int64(maxInt32Len)
    check encodeStartup("a", "b").len < maxInt32Len

  test "encodeStartup rejects oversized extraParams payload up front":
    check calcStartupBudget(1, 2) + startupParamBytes(1, int(int32.high) - 16) >
      int64(maxInt32Len)
    check calcStartupBudget(1, 2) + startupParamBytes(1, 1) < int64(maxInt32Len)
    check calcStartupBudget(1, 2) + startupParamBytes(1, 1) ==
      int64(encodeStartup("a", "db", [("k", "v")]).len)
    check encodeStartup("a", "db", [("k", "v")]).len < maxInt32Len

  test "checkStartupBudget boundary values run the real raise path":
    # The guard the budget arithmetic feeds, reached without a 2 GiB allocation.
    checkStartupBudget(int64(maxInt32Len))
    var caught = false
    try:
      checkStartupBudget(int64(maxInt32Len) + 1)
    except CatchableError as e:
      check e of PgTypeError
      check e of PgError
      caught = true
    check caught
    expect PgTypeError:
      checkStartupBudget(calcStartupBudget(int(int32.high) - 16, 2))
    expect PgTypeError:
      checkStartupBudget(
        calcStartupBudget(1, 2) + startupParamBytes(1, int(int32.high) - 16)
      )

  test "encodeStartup length matches cumulative calculation (no huge alloc)":
    # The encoded length must equal the sum of every term, computed here
    # independently of the pre-flight's proc.
    let baseLen = encodeStartup("a", "b").len
      # 8 + "user\0" + "a\0" + "database\0" + "b\0" + "\0" = 27
    check baseLen == 27
    check calcStartupBudget(1, 1) == int64(baseLen)
    let oneExtra = encodeStartup("a", "b", [("k", "v")]).len
    check oneExtra == baseLen + 4 # "k\0" + "v\0" = 1+1 +1+1
    check calcStartupBudget(1, 1) + startupParamBytes(1, 1) == int64(oneExtra)
    let twoExtras = encodeStartup("a", "b", [("ab", "cd"), ("e", "f")]).len
    check twoExtras == baseLen + (2 + 1 + 2 + 1) + (1 + 1 + 1 + 1)
      # "ab\0"+"cd\0" (3+3) + "e\0"+"f\0" (2+2)
    check calcStartupBudget(1, 1) + startupParamBytes(2, 2) + startupParamBytes(1, 1) ==
      int64(twoExtras)
    # Multi-entry cumulative: 10 extras of 3+3 each
    var many: seq[(string, string)]
    for i in 0 ..< 10:
      many.add(("k" & $i, "v" & $i))
    let manyLen = encodeStartup("a", "b", many).len
    var expected = baseLen
    for (k, v) in many:
      expected += k.len + 1 + v.len + 1
    check manyLen == expected
    var manyBudget = calcStartupBudget(1, 1)
    for (k, v) in many:
      manyBudget += startupParamBytes(k.len, v.len)
    check manyBudget == int64(manyLen)
    check manyLen < maxInt32Len

  test "encodeStartup pre-flight rejects via budget arithmetic":
    check calcStartupBudget(maxInt32Len, 0) > int64(maxInt32Len)
    check calcStartupBudget(0, maxInt32Len) > int64(maxInt32Len)
    check calcStartupBudget(1, 1) + startupParamBytes(maxInt32Len, 0) >
      int64(maxInt32Len)
    check calcStartupBudget(1, 1) < int64(maxInt32Len)
    check startupParamBytes(1, 1) == 4

  test "encodeQuery rejects NUL in sql":
    expect(PgTypeError):
      discard encodeQuery("SELECT 1\0; DROP TABLE users")

  test "encodePassword rejects NUL":
    expect(PgTypeError):
      discard encodePassword("pass\0word")

  test "encodeParse rejects NUL in stmtName or sql":
    expect(PgTypeError):
      discard encodeParse("stmt\0", "SELECT 1")
    expect(PgTypeError):
      discard encodeParse("stmt", "SELECT \x001")

  test "encodeDescribe / encodeExecute / encodeClose reject NUL in name":
    expect(PgTypeError):
      discard encodeDescribe(dkPortal, "portal\0name")
    expect(PgTypeError):
      discard encodeExecute("portal\0name", 0)
    expect(PgTypeError):
      discard encodeClose(dkStatement, "stmt\0name")

  test "encodeCopyFail rejects NUL in errorMsg":
    expect(PgTypeError):
      discard encodeCopyFail("bad\0msg")

  test "decodeCString":
    let buf = @[byte('h'), byte('i'), 0'u8, byte('x')]
    let (s, consumed) = decodeCString(buf, 0)
    check s == "hi"
    check consumed == 3 # 'h', 'i', '\0'

  test "decodeCString empty":
    let buf = @[0'u8]
    let (s, consumed) = decodeCString(buf, 0)
    check s == ""
    check consumed == 1

  test "decodeCString at end of buffer":
    let buf = @[byte('a'), 0'u8]
    expect(PgProtocolError):
      discard decodeCString(buf, 2)

  test "decodeCString offset past end of buffer":
    let buf = @[byte('a'), 0'u8]
    expect(PgProtocolError):
      discard decodeCString(buf, 3)

  test "decodeCString offset past end of empty buffer":
    let buf: seq[byte] = @[]
    expect(PgProtocolError):
      discard decodeCString(buf, 1)

  test "decodeCString missing null terminator":
    let buf = @[byte('h'), byte('i')]
    expect(PgProtocolError):
      discard decodeCString(buf, 0)

  test "readString/readBytes copy the requested slice":
    let src = @[byte('a'), byte('b'), byte('c'), byte('d')]
    check readString(src, 1, 2) == "bc"
    check readBytes(src, 0, 4) == src
    check readString(src, 4, 0) == ""
    check readBytes(src, 0, 0).len == 0

  test "readString rejects negative len instead of newString(-1) Defect":
    let src = @[byte('a')]
    expect(PgProtocolError):
      discard readString(src, 0, -1)

  test "readBytes rejects negative len instead of newSeq(-1) Defect":
    let src = @[byte('a')]
    expect(PgProtocolError):
      discard readBytes(src, 0, -1)

  test "readString/readBytes reject out-of-range slice":
    let src = @[byte('a'), byte('b'), byte('c')]
    expect(PgProtocolError):
      discard readString(src, 2, 2)
    expect(PgProtocolError):
      discard readBytes(src, 2, 2)
    expect(PgProtocolError):
      discard readString(src, -1, 1)
    expect(PgProtocolError):
      discard readBytes(src, -1, 1)

  test "readString/readBytes handle len=0 with off at buffer end":
    let src = @[byte('a'), byte('b')]
    check readString(src, 2, 0) == ""
    check readBytes(src, 2, 0).len == 0

  test "writeBytesAt copies into dst":
    var dst = newSeq[byte](4)
    let src = @[byte('x'), byte('y')]
    dst.writeBytesAt(1, src)
    check dst == @[0'u8, byte('x'), byte('y'), 0'u8]

  test "writeBytesAt no-op on empty src":
    var dst = newSeq[byte](2)
    let src: seq[byte] = @[]
    dst.writeBytesAt(2, src)
    check dst == @[0'u8, 0'u8]

  test "writeBytesAt rejects out-of-range slice":
    var dst = newSeq[byte](2)
    let src3 = @[byte('x'), byte('y'), byte('z')]
    let src2 = @[byte('x'), byte('y')]
    let src1 = @[byte('x')]
    expect(PgProtocolError):
      dst.writeBytesAt(0, src3)
    expect(PgProtocolError):
      dst.writeBytesAt(1, src2)
    expect(PgProtocolError):
      dst.writeBytesAt(-1, src1)

suite "Frontend encoding":
  test "encodeStartup - no type byte, version 3.0":
    let msg = encodeStartup("testuser", "testdb")
    # No type byte - first 4 bytes are length
    let length = decodeInt32(msg, 0)
    check length == int32(msg.len)
    # Protocol version 3.0 = 196608
    let version = decodeInt32(msg, 4)
    check version == 196608
    # Contains user and database
    let s = cast[string](msg[8 .. ^1])
    check "user" in s
    check "testuser" in s
    check "database" in s
    check "testdb" in s
    # Ends with null terminator
    check msg[^1] == 0'u8

  test "encodeStartup requests protocol 3.2":
    let msg = encodeStartup("u", "d", version = pv32)
    check msg[4 .. 7] == @[0'u8, 3, 0, 2]
    check decodeInt32(encodeStartup("u", "d", [], pv30), 4) == 196608

  test "encodeStartup - extra params":
    let msg = encodeStartup("u", "d", {"application_name": "test"})
    let s = cast[string](msg[8 .. ^1])
    check "application_name" in s
    check "test" in s

  test "encodeSSLRequest - 8 bytes fixed":
    let msg = encodeSSLRequest()
    check msg.len == 8
    check decodeInt32(msg, 0) == 8'i32
    check decodeInt32(msg, 4) == 80877103'i32

  test "encodePassword":
    let msg = encodePassword("secret")
    check msg[0] == byte('p')
    let length = decodeInt32(msg, 1)
    check length == int32(msg.len - 1)

  test "encodeSASLInitialResponse":
    let data = cast[seq[byte]]("n,,n=user,r=nonce")
    let msg = encodeSASLInitialResponse("SCRAM-SHA-256", data)
    check msg[0] == byte('p')
    let length = decodeInt32(msg, 1)
    check length == int32(msg.len - 1)

  test "encodeSASLResponse":
    let data = @[1'u8, 2, 3]
    let msg = encodeSASLResponse(data)
    check msg[0] == byte('p')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  test "encodeQuery":
    let msg = encodeQuery("SELECT 1")
    check msg[0] == byte('Q')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  test "encodeParse":
    let msg = encodeParse("stmt1", "SELECT $1::int", @[23'i32])
    check msg[0] == byte('P')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  test "encodeBind":
    let paramValues = @[some(cast[seq[byte]]("42")), none(seq[byte])]
    let msg = encodeBind("", "stmt1", @[0'i16, 0'i16], paramValues)
    check msg[0] == byte('B')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  const maxCount = int(high(int16)) # 32767: wire Int16 count-field maximum

  test "encodeParse rejects param-type count over the Int16 maximum":
    # int16(n) would raise an uncatchable RangeDefect (or wrap under -d:danger);
    # the explicit guard turns it into a PgTypeError before encoding.
    expect(PgTypeError):
      discard encodeParse("s", "SELECT 1", newSeq[int32](maxCount + 1))

  test "encodeBind rejects counts over the Int16 maximum":
    expect( # parameter-value count
      PgTypeError
    ):
      discard encodeBind("", "s", @[], newSeq[Option[seq[byte]]](maxCount + 1))
    expect( # parameter-format count
      PgTypeError
    ):
      discard encodeBind("", "s", newSeq[int16](maxCount + 1), @[])
    expect( # result-format count
      PgTypeError
    ):
      discard encodeBind("", "s", @[], @[], newSeq[int16](maxCount + 1))

  test "addBindRaw rejects param-range count over the Int16 maximum":
    var buf: seq[byte] = @[]
    expect(PgTypeError):
      buf.addBindRaw("", "s", @[], @[], newSeq[tuple[off, len: int32]](maxCount + 1))

  test "encodeBind accepts exactly the Int16 maximum count":
    # Boundary: maxCount elements must encode cleanly (no off-by-one rejection).
    let msg = encodeBind("", "", @[], newSeq[Option[seq[byte]]](maxCount))
    check msg[0] == byte('B')
    check decodeInt32(msg, 1) == int32(msg.len - 1)
    # Parameter-value count field follows portal+stmt names (both empty: 2 NULs)
    # and the 2-byte parameter-format count (0). Offset = 1+4+1+1+2 = 9.
    check decodeInt16(msg, 9) == int16(maxCount)

  const maxLen = int(high(int32)) # 2147483647: wire Int32 length-field maximum

  test "addLen32 accepts and encodes the exact Int32 maximum length":
    # Boundary: maxLen must encode cleanly. addLen32 writes only the 4-byte
    # length (callers append the payload separately), so no large allocation is
    # needed to exercise the guard at its limit. Length-prefixed value fields in
    # encodeBind/encodeSASLInitialResponse/addCopyField* all route through it.
    var buf: seq[byte] = @[]
    buf.addLen32(maxLen, "test")
    check buf.len == 4
    check decodeInt32(buf, 0) == int32(maxLen)

  test "addLen32 rejects a length over the Int32 maximum":
    # int32(n) would raise an uncatchable RangeDefect (or wrap under -d:danger);
    # the guard turns it into a PgTypeError before any payload is appended, so
    # `except PgError` covers it. Exceeding the limit requires a 64-bit `int`.
    when sizeof(int) > 4:
      var buf: seq[byte] = @[]
      expect(PgTypeError):
        buf.addLen32(maxLen + 1, "test")
      check buf.len == 0 # nothing written on rejection

  test "wire-length and count guards are catchable as PgError":
    # Hand-built params reach these guards directly, bypassing toPgParam.
    var buf: seq[byte] = @[]
    expect(PgError):
      buf.addCount16(maxCount + 1, "test")
    when sizeof(int) > 4:
      expect(PgError):
        buf.addLen32(maxLen + 1, "test")
    expect(PgError):
      buf.addBindRaw("", "", [int16(1)], @[], @[(off: int32(0), len: int32(-2))], [])

  test "addCount16 rejects negative count":
    var buf: seq[byte] = @[]
    expect(PgTypeError):
      buf.addCount16(-1, "test")
    check buf.len == 0 # nothing written on rejection

  test "addLen32 rejects negative length":
    var buf: seq[byte] = @[]
    expect(PgTypeError):
      buf.addLen32(-1, "test")
    check buf.len == 0 # nothing written on rejection

  test "writeParamValue encodes string and seq[byte] lengths":
    var buf: seq[byte] = @[]
    buf.writeParamValue("abc")
    check decodeInt32(buf, 0) == 3'i32
    check buf.len == 4 + 3

    buf.setLen(0)
    buf.writeParamValue(@[1'u8, 2, 3, 4])
    check decodeInt32(buf, 0) == 4'i32
    check buf.len == 4 + 4

  test "encoding addParse rejects param count over Int16 maximum":
    # The PgParam overload in pg_types/encoding is the path used by the real
    # client; it must guard the Int16 parameter-type count just like the
    # low-level encodeParse overload in pg_protocol.
    var buf: seq[byte] = @[]
    expect(PgTypeError):
      buf.addParse("s", "SELECT 1", newSeq[PgParam](maxCount + 1))
    check buf.len == 0

  test "encoding addBind rejects param count over Int16 maximum":
    var buf: seq[byte] = @[]
    expect(PgTypeError):
      buf.addBind("", "s", newSeq[PgParam](maxCount + 1))
    check buf.len == 0

  test "encoding addParse emits what the int32 overload emits":
    # The PgParam overload writes the message itself rather than re-shaping the
    # OIDs into a `seq[int32]`; the two layouts must stay byte-identical.
    let params = [PgParam(oid: OidInt4, format: 1), PgParam(oid: OidText, format: 0)]
    var fromParams: seq[byte] = @[0xAA'u8]
    var fromOids: seq[byte] = @[0xAA'u8]
    fromParams.addParse("s", "SELECT $1, $2", params)
    fromOids.addParse("s", "SELECT $1, $2", [OidInt4, OidText])
    check fromParams == fromOids

  test "encoding addParse leaves an earlier message untouched on rejection":
    # The whole pre-flight runs before the first byte is written, so a rejected
    # Parse cannot truncate or corrupt what the send buffer already holds.
    var orig: seq[byte] = @[]
    orig.addParse("prev", "SELECT 1", [PgParam(oid: OidInt4, format: 1)])
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addParse("s\0x", "SELECT 1", newSeq[PgParam](0))
      check buf == orig
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addParse("s", "SELECT\0 1", newSeq[PgParam](0))
      check buf == orig
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addParse("s", "SELECT 1", newSeq[PgParam](maxCount + 1))
      check buf == orig

  test "encoding addBind leaves an earlier message untouched on rejection":
    var orig: seq[byte] = @[]
    orig.addBind("", "prev", [PgParam(oid: OidInt4, format: 1)])
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addBind("p\0x", "s", newSeq[PgParam](0))
      check buf == orig
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addBind("", "s\0x", newSeq[PgParam](0))
      check buf == orig
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addBind("", "s", newSeq[PgParam](maxCount + 1))
      check buf == orig
    block:
      var buf = orig
      expect(PgTypeError):
        buf.addBind("", "s", newSeq[PgParam](0), newSeq[int16](maxCount + 1))
      check buf == orig

  test "encoding addBind accepts exactly the Int16 maximum count":
    # Boundary: maxCount PgParam elements must encode cleanly.
    var buf: seq[byte] = @[]
    buf.addBind("", "", newSeq[PgParam](maxCount))
    check buf[0] == byte('B')
    check decodeInt32(buf, 1) == int32(buf.len - 1)
    # Layout: 'B'(1) + len(4) + portal NUL + stmt NUL + format count(2) +
    #         maxCount * format(2) + value count(2) + ...
    check decodeInt16(buf, 7) == int16(maxCount) # format count
    check decodeInt16(buf, 9 + 2 * maxCount) == int16(maxCount) # value count

  test "encodeDescribe":
    let msg = encodeDescribe(dkStatement, "stmt1")
    check msg[0] == byte('D')
    check msg[5] == byte('S')

  test "encodeExecute":
    let msg = encodeExecute("", 0)
    check msg[0] == byte('E')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  test "encodeClose":
    let msg = encodeClose(dkPortal, "p1")
    check msg[0] == byte('C')
    check msg[5] == byte('P')

  test "encodeSync - 5 bytes fixed":
    let msg = encodeSync()
    check msg.len == 5
    check msg[0] == byte('S')
    check decodeInt32(msg, 1) == 4'i32

  test "encodeFlush - 5 bytes fixed":
    let msg = encodeFlush()
    check msg.len == 5
    check msg[0] == byte('H')
    check decodeInt32(msg, 1) == 4'i32

  test "encodeTerminate - 5 bytes fixed":
    let msg = encodeTerminate()
    check msg.len == 5
    check msg[0] == byte('X')
    check decodeInt32(msg, 1) == 4'i32

  test "encodeCancelRequest - 16 bytes fixed":
    let msg = encodeCancelRequest(1234, 5678)
    check msg.len == 16
    check decodeInt32(msg, 0) == 16'i32
    check decodeInt32(msg, 4) == 80877102'i32
    check decodeInt32(msg, 8) == 1234'i32
    check decodeInt32(msg, 12) == 5678'i32

  test "encodeCancelRequest with a byte key matches the int32 form at 4 bytes":
    check encodeCancelRequest(1234, encodeInt32(5678)) == encodeCancelRequest(
      1234, 5678
    )

  test "encodeCancelRequest with a 32-byte key":
    var key = newSeq[byte](32)
    for i in 0 ..< key.len:
      key[i] = byte(i + 1)
    let msg = encodeCancelRequest(1234, key)
    check msg.len == 44
    check decodeInt32(msg, 0) == 44'i32
    check decodeInt32(msg, 4) == 80877102'i32
    check decodeInt32(msg, 8) == 1234'i32
    check msg[12 .. ^1] == key

  test "encodeCancelRequest accepts 256 bytes and rejects 3 or 257":
    check encodeCancelRequest(1, newSeq[byte](256)).len == 268
    for n in [0, 3, 257]:
      expect PgTypeError:
        discard encodeCancelRequest(1, newSeq[byte](n))

  test "encodeCopyData":
    var msg: seq[byte]
    encodeCopyData(msg, @[1'u8, 2, 3])
    check msg[0] == byte('d')
    check decodeInt32(msg, 1) == 7'i32 # 4 + 3

  test "encodeCopyData accepts a payload inside the Int32 budget":
    # The oversized path is pinned by the "CopyData oversized chunk guard"
    # suite below, without a 2 GiB allocation.
    var sm: seq[byte]
    encodeCopyData(sm, @[1'u8, 2, 3])
    check sm.len == 8
    check int64(int32.high) > int64(maxInt32Len - 4)

  test "encodeCopyDone":
    let msg = encodeCopyDone()
    check msg.len == 5
    check msg[0] == byte('c')

  test "encodeCopyFail":
    let msg = encodeCopyFail("error")
    check msg[0] == byte('f')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

suite "Binary COPY builders":
  test "header: signature, zero flags, empty extension area":
    var buf: seq[byte] = @[]
    buf.addCopyBinaryHeader()
    check buf ==
      @[
        byte('P'),
        byte('G'),
        byte('C'),
        byte('O'),
        byte('P'),
        byte('Y'),
        0x0A,
        0xFF,
        0x0D,
        0x0A,
        0x00, # signature
        0x00,
        0x00,
        0x00,
        0x00, # flags
        0x00,
        0x00,
        0x00,
        0x00, # extension area length
      ]

  test "trailer is an int16 -1":
    var buf: seq[byte] = @[]
    buf.addCopyBinaryTrailer()
    check buf == @[0xFF'u8, 0xFF]

  test "tuple start is the int16 field count":
    var buf: seq[byte] = @[]
    buf.addCopyTupleStart(3)
    buf.addCopyTupleStart(int16.high)
    check buf == @[0x00'u8, 0x03, 0x7F, 0xFF]

  test "NULL field is a length of -1 and no data":
    var buf: seq[byte] = @[]
    buf.addCopyFieldNull()
    check buf == @[0xFF'u8, 0xFF, 0xFF, 0xFF]

  test "integer fields: int32 length, then the big-endian value":
    var buf: seq[byte] = @[]
    buf.addCopyFieldInt16(-2)
    check buf == @[0x00'u8, 0x00, 0x00, 0x02, 0xFF, 0xFE]
    buf.setLen(0)
    buf.addCopyFieldInt32(0x01020304)
    check buf == @[0x00'u8, 0x00, 0x00, 0x04, 0x01, 0x02, 0x03, 0x04]
    buf.setLen(0)
    buf.addCopyFieldInt64(0x0102030405060708)
    check buf ==
      @[0x00'u8, 0x00, 0x00, 0x08, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]

  test "float fields carry the IEEE 754 bits":
    var buf: seq[byte] = @[]
    buf.addCopyFieldFloat32(1.5'f32) # 0x3FC00000
    check buf == @[0x00'u8, 0x00, 0x00, 0x04, 0x3F, 0xC0, 0x00, 0x00]
    buf.setLen(0)
    buf.addCopyFieldFloat64(-2.0) # 0xC000000000000000
    check buf ==
      @[0x00'u8, 0x00, 0x00, 0x08, 0xC0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]

  test "bool field is one byte, 1 or 0":
    var buf: seq[byte] = @[]
    buf.addCopyFieldBool(true)
    buf.addCopyFieldBool(false)
    check buf == @[0x00'u8, 0x00, 0x00, 0x01, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00]

  test "byte and string fields: int32 length, then the raw bytes":
    var buf: seq[byte] = @[]
    buf.addCopyFieldText([0x00'u8, 0xFF])
    check buf == @[0x00'u8, 0x00, 0x00, 0x02, 0x00, 0xFF]
    buf.setLen(0)
    buf.addCopyFieldString("hé") # UTF-8, so 3 bytes
    check buf == @[0x00'u8, 0x00, 0x00, 0x03, 0x68, 0xC3, 0xA9]

  test "empty byte and string fields are a zero length, not NULL":
    var buf: seq[byte] = @[]
    buf.addCopyFieldText(newSeq[byte]())
    buf.addCopyFieldString("")
    check buf == @[0x00'u8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]

  test "builders append, so a whole stream composes in one buffer":
    var buf = @[0xAA'u8] # pre-existing content must survive
    buf.addCopyBinaryHeader()
    buf.addCopyTupleStart(2)
    buf.addCopyFieldInt32(7)
    buf.addCopyFieldNull()
    buf.addCopyBinaryTrailer()
    check buf.len == 1 + 19 + 2 + 8 + 4 + 2
    check buf[0] == 0xAA'u8
    check buf[1 .. 19] == @pgCopyBinaryHeader
    check buf[20 .. ^1] ==
      @[
        0x00'u8,
        0x02, # field count
        0x00,
        0x00,
        0x00,
        0x04,
        0x00,
        0x00,
        0x00,
        0x07, # int32 7
        0xFF,
        0xFF,
        0xFF,
        0xFF, # NULL
        0xFF,
        0xFF, # trailer
      ]

suite "Direct parameter encoding agrees with toPgParam":
  # queryDirect/execDirect bypass toPgParam and write each argument through
  # these overloads, so the two paths must agree on OID, format and bytes.
  template checkAgrees(v: typed, wantOid: int32, wantFormat: int16) =
    let p = toPgParam(v)
    check p.oid == wantOid
    check p.format == wantFormat
    check paramOidOf(v) == wantOid
    var oidBuf: seq[byte] = @[]
    oidBuf.writeParamOid(v)
    check oidBuf == @(toBE32(wantOid))
    var fmtBuf: seq[byte] = @[]
    fmtBuf.writeParamFormat(v)
    check fmtBuf == @(toBE16(wantFormat))
    check paramValueLen(v) == p.value.get.len
    var valBuf: seq[byte] = @[]
    valBuf.writeParamValue(v)
    check valBuf.len == 4 + paramValueLen(v)
    check decodeInt32(valBuf, 0) == int32(paramValueLen(v))
    check valBuf[4 .. ^1] == p.value.get

  test "integers are binary":
    for v in [0'i16, -2, int16.high, int16.low]:
      checkAgrees(v, OidInt2, 1)
    for v in [0'i32, 0x01020304, -1, int32.low]:
      checkAgrees(v, OidInt4, 1)
    for v in [0'i64, int64.high, int64.low]:
      checkAgrees(v, OidInt8, 1)
    # `int` is sent as int8 whatever the platform width.
    for v in [0, -1, int.high, int.low]:
      checkAgrees(v, OidInt8, 1)

  test "floats are binary":
    for v in [0'f32, 1.5'f32, -0.0'f32, float32(Inf), float32(NaN)]:
      checkAgrees(v, OidFloat4, 1)
    for v in [0.0, -2.0, 1e300, NegInf, NaN]:
      checkAgrees(v, OidFloat8, 1)

  test "bool is binary":
    checkAgrees(true, OidBool, 1)
    checkAgrees(false, OidBool, 1)

  test "string is text":
    for v in ["", "abc", "héllo"]:
      checkAgrees(v, OidText, 0)

  test "seq[byte] is binary bytea, not text-format bytea":
    for v in [newSeq[byte](), @[0x00'u8, 0xFF, 0x5C]]:
      checkAgrees(v, OidBytea, 1)

  test "PgNumeric is text":
    for s in ["0", "-123.4500", "NaN", "0.00001", "12345678901234567890.000000001"]:
      checkAgrees(parsePgNumeric(s), OidNumeric, 0)

  test "foldBindParam charges what writeBindParam writes":
    # PgNumeric renders once during the fold and writes that scratch; other
    # types leave it untouched and write the value itself.
    let n = parsePgNumeric("-123.4500")
    var payload = 10'i64
    var rendered = ""
    foldBindParam(payload, n, rendered)
    check rendered == $n
    check payload == 10 + int64(paramValueLen(n))
    var viaFold, direct: seq[byte] = @[]
    viaFold.writeBindParam(n, rendered)
    direct.writeParamValue(n)
    check viaFold == direct
    # The scratch is what reaches the wire: a re-rendering implementation fails.
    var viaScratch: seq[byte] = @[]
    viaScratch.writeBindParam(n, "SENTINEL")
    check decodeInt32(viaScratch, 0) == 8'i32
    check viaScratch[4 .. ^1] == toBytes("SENTINEL")
    # The charge is the bytes written, not paramValueLen restated.
    check payload - 10 == int64(viaFold.len - 4)

    payload = 0
    rendered = ""
    foldBindParam(payload, 0x01020304'i32, rendered)
    check rendered == ""
    check payload == 4
    viaFold.setLen(0)
    direct.setLen(0)
    viaFold.writeBindParam(0x01020304'i32, rendered)
    direct.writeParamValue(0x01020304'i32)
    check viaFold == direct
    # Non-numeric types ignore the scratch and write the value itself.
    var genericScratch: seq[byte] = @[]
    genericScratch.writeBindParam(0x01020304'i32, "SENTINEL")
    check genericScratch == direct

suite "CopyData oversized chunk guard":
  test "checkCopyDataLen boundary values run the real raise path":
    # pg_protocol's own guard, called by encodeCopyData, so the boundary is
    # exercised without a huge allocation. copyInStreamImpl catches
    # `CatchableError` to take the CopyFail path (csReady) rather than the
    # transport-failure path, so the guard must raise one — a regression to a
    # plain ValueError also escapes `except PgError` (pg_errors.nim conventions).
    checkCopyDataLen(0)
    checkCopyDataLen(maxInt32Len - 4) # Int32 length field covers itself + payload
    var caught = false
    try:
      checkCopyDataLen(maxInt32Len - 3)
    except CatchableError as e:
      check e of PgTypeError
      check e of PgError
      caught = true
    check caught

  test "encodeCopyData delegates to checkCopyDataLen":
    # Length-only view: the guard rejects before a byte is read, so the real
    # encoder is reached without allocating ~2 GiB. The base is nil on purpose
    # — a regression that drops the guard faults on the first byte instead of
    # copying ~2 GiB out of whatever follows a live buffer.
    var msg: seq[byte]
    expect PgTypeError:
      encodeCopyData(
        msg, toOpenArray(cast[ptr UncheckedArray[byte]](nil), 0, maxInt32Len - 3)
      )
    check msg.len == 0
    # Legal payload still encodes.
    encodeCopyData(msg, @[1'u8])
    check msg.len == 6

suite "Backend decoding":
  # Helper to build a backend message byte buffer
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  test "AuthenticationOk":
    var buf = buildMsg('R', @[0'u8, 0, 0, 0])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkAuthenticationOk
    check buf.len == 0

  test "AuthenticationCleartextPassword":
    var buf = buildMsg('R', @[0'u8, 0, 0, 3])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkAuthenticationCleartextPassword

  test "AuthenticationMD5Password":
    var body: seq[byte] = @[]
    body.addInt32(5)
    body.add(@[0xDE'u8, 0xAD, 0xBE, 0xEF])
    var buf = buildMsg('R', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkAuthenticationMD5Password
    check res.message.md5Salt == [0xDE'u8, 0xAD, 0xBE, 0xEF]

  test "AuthenticationSASL":
    var body: seq[byte] = @[]
    body.addInt32(10)
    body.addCString("SCRAM-SHA-256")
    body.add(0'u8) # terminator
    var buf = buildMsg('R', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkAuthenticationSASL
    check res.message.saslMechanisms == @["SCRAM-SHA-256"]

  test "AuthenticationSASLContinue":
    var body: seq[byte] = @[]
    body.addInt32(11)
    body.add(cast[seq[byte]]("r=nonce,s=salt,i=4096"))
    var buf = buildMsg('R', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkAuthenticationSASLContinue
    check cast[string](res.message.saslData) == "r=nonce,s=salt,i=4096"

  test "AuthenticationSASLFinal":
    var body: seq[byte] = @[]
    body.addInt32(12)
    body.add(cast[seq[byte]]("v=signature"))
    var buf = buildMsg('R', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkAuthenticationSASLFinal

  test "BackendKeyData":
    var body: seq[byte] = @[]
    body.addInt32(42)
    body.addInt32(12345)
    var buf = buildMsg('K', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkBackendKeyData
    check res.message.backendPid == 42
    check res.message.backendSecretKey == @(encodeInt32(12345))

  test "BackendKeyData accepts keys of 4 to 256 bytes":
    for n in [4, 5, 32, 256]:
      var body: seq[byte] = @[]
      body.addInt32(7)
      for i in 0 ..< n:
        body.add(byte(i and 0xFF))
      var buf = buildMsg('K', body)
      let res = parseBackendMessage(buf)
      check res.message.backendPid == 7
      check res.message.backendSecretKey == body[4 .. ^1]

  test "BackendKeyData rejects a key over 256 bytes":
    var body: seq[byte] = @[]
    body.addInt32(7)
    body.add(newSeq[byte](257))
    var buf = buildMsg('K', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "ReadyForQuery - idle":
    var buf = buildMsg('Z', @[byte('I')])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkReadyForQuery
    check res.message.txStatus == tsIdle

  test "ReadyForQuery - in transaction":
    var buf = buildMsg('Z', @[byte('T')])
    let res = parseBackendMessage(buf)
    check res.message.txStatus == tsInTransaction

  test "ReadyForQuery - failed transaction":
    var buf = buildMsg('Z', @[byte('E')])
    let res = parseBackendMessage(buf)
    check res.message.txStatus == tsInFailedTransaction

  test "ParameterStatus":
    var body: seq[byte] = @[]
    body.addCString("server_version")
    body.addCString("15.2")
    var buf = buildMsg('S', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkParameterStatus
    check res.message.paramName == "server_version"
    check res.message.paramValue == "15.2"

  test "RowDescription":
    var body: seq[byte] = @[]
    body.addInt16(1) # 1 field
    body.addCString("id")
    body.addInt32(0) # tableOid
    body.addInt16(0) # columnAttrNum
    body.addInt32(23) # typeOid (int4)
    body.addInt16(4) # typeSize
    body.addInt32(-1) # typeMod
    body.addInt16(0) # formatCode (text)
    var buf = buildMsg('T', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkRowDescription
    check res.message.fields.len == 1
    check res.message.fields[0].name == "id"
    check res.message.fields[0].typeOid == 23
    check res.message.fields[0].typeSize == 4

  test "DataRow":
    var body: seq[byte] = @[]
    body.addInt16(2) # 2 columns
    body.addInt32(3) # first column: 3 bytes
    body.add(cast[seq[byte]]("123"))
    body.addInt32(-1) # second column: NULL
    var buf = buildMsg('D', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkDataRow
    check res.message.columns.len == 2
    check res.message.columns[0].isSome
    check cast[string](res.message.columns[0].get) == "123"
    check res.message.columns[1].isNone

  test "ErrorResponse":
    var body: seq[byte] = @[]
    body.add(byte('S'))
    body.addCString("ERROR")
    body.add(byte('C'))
    body.addCString("42P01")
    body.add(byte('M'))
    body.addCString("relation does not exist")
    body.add(0'u8) # terminator
    var buf = buildMsg('E', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkErrorResponse
    check res.message.errorFields.len == 3
    check getErrorField(res.message.errorFields, 'S') == "ERROR"
    check getErrorField(res.message.errorFields, 'C') == "42P01"
    check getErrorField(res.message.errorFields, 'M') == "relation does not exist"

  test "CommandComplete":
    var body: seq[byte] = @[]
    body.addCString("INSERT 0 1")
    var buf = buildMsg('C', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkCommandComplete
    check res.message.commandTag == "INSERT 0 1"

  test "ParseComplete":
    var buf = buildMsg('1', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkParseComplete

  test "BindComplete":
    var buf = buildMsg('2', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkBindComplete

  test "CloseComplete":
    var buf = buildMsg('3', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkCloseComplete

  test "EmptyQueryResponse":
    var buf = buildMsg('I', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkEmptyQueryResponse

  test "NoData":
    var buf = buildMsg('n', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkNoData

  test "PortalSuspended":
    var buf = buildMsg('s', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkPortalSuspended

  test "NoticeResponse":
    var body: seq[byte] = @[]
    body.add(byte('S'))
    body.addCString("NOTICE")
    body.add(byte('M'))
    body.addCString("test notice")
    body.add(0'u8)
    var buf = buildMsg('N', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkNoticeResponse
    check res.message.noticeFields.len == 2

  test "NotificationResponse":
    var body: seq[byte] = @[]
    body.addInt32(100) # pid
    body.addCString("my_channel")
    body.addCString("payload data")
    var buf = buildMsg('A', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkNotificationResponse
    check res.message.notifPid == 100
    check res.message.notifChannel == "my_channel"
    check res.message.notifPayload == "payload data"

  test "ParameterDescription":
    var body: seq[byte] = @[]
    body.addInt16(2)
    body.addInt32(23) # int4
    body.addInt32(25) # text
    var buf = buildMsg('t', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkParameterDescription
    check res.message.paramTypeOids == @[23'i32, 25'i32]

  test "CopyInResponse":
    var body: seq[byte] = @[]
    body.add(0'u8) # text format
    body.addInt16(2)
    body.addInt16(0)
    body.addInt16(0)
    var buf = buildMsg('G', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkCopyInResponse
    check res.message.copyFormat == cfText
    check res.message.copyColumnFormats.len == 2

  test "CopyOutResponse":
    var body: seq[byte] = @[]
    body.add(1'u8) # binary format
    body.addInt16(1)
    body.addInt16(1)
    var buf = buildMsg('H', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkCopyOutResponse
    check res.message.copyFormat == cfBinary

  test "CopyInResponse rejects unknown overall format":
    var body: seq[byte] = @[]
    body.add(2'u8) # neither text(0) nor binary(1)
    body.addInt16(1)
    body.addInt16(0)
    var buf = buildMsg('G', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "CopyInResponse rejects an unknown per-column format":
    var body: seq[byte] = @[]
    body.add(1'u8) # binary
    body.addInt16(1)
    body.addInt16(2) # neither text(0) nor binary(1)
    var buf = buildMsg('G', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "CopyInResponse rejects a binary column inside a text-format copy":
    var body: seq[byte] = @[]
    body.add(0'u8) # text
    body.addInt16(2)
    body.addInt16(0)
    body.addInt16(1)
    var buf = buildMsg('G', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "CopyOutResponse rejects trailing bytes after the format array":
    var body: seq[byte] = @[]
    body.add(1'u8) # binary
    body.addInt16(1)
    body.addInt16(1)
    body.add(0'u8) # one byte past the declared column count
    var buf = buildMsg('H', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "zero-payload responses reject trailing bytes":
    for (msgType, _) in [
      ('1', "ParseComplete"),
      ('2', "BindComplete"),
      ('3', "CloseComplete"),
      ('I', "EmptyQueryResponse"),
      ('n', "NoData"),
      ('s', "PortalSuspended"),
      ('c', "CopyDone"),
    ]:
      var buf = buildMsg(msgType, @[0x99'u8])
      expect PgProtocolError:
        discard parseBackendMessage(buf)

  test "shaped parsers reject trailing bytes":
    # AuthenticationOk (int32 0) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(0)
      body.add(0x99'u8)
      var buf = buildMsg('R', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # AuthenticationCleartextPassword (int32 3) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(3)
      body.add(0x99'u8)
      var buf = buildMsg('R', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # AuthenticationMD5Password (int32 5 + 4-byte salt) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(5)
      body.add(@[0xDE'u8, 0xAD, 0xBE, 0xEF])
      body.add(0x99'u8)
      var buf = buildMsg('R', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # AuthenticationSASL (single mechanism) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(10)
      body.addCString("SCRAM-SHA-256")
      body.add(0'u8) # terminator
      body.add(0x99'u8)
      var buf = buildMsg('R', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # AuthenticationSASL (multiple mechanisms) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(10)
      body.addCString("SCRAM-SHA-256")
      body.addCString("SCRAM-SHA-512")
      body.add(0'u8) # terminator
      body.add(0x99'u8)
      var buf = buildMsg('R', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # BackendKeyData has no trailer: past the pid, every byte is key (3.2).
    # CommandComplete + junk after the tag NUL
    block:
      var body: seq[byte] = @[]
      body.addCString("SELECT 1")
      body.add(0x99'u8)
      var buf = buildMsg('C', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # ReadyForQuery + junk
    block:
      var buf = buildMsg('Z', @[byte('I'), 0x99'u8])
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # ParameterStatus + junk
    block:
      var body: seq[byte] = @[]
      body.addCString("client_encoding")
      body.addCString("UTF8")
      body.add(0x99'u8)
      var buf = buildMsg('S', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # RowDescription (0 fields) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt16(0)
      body.add(0x99'u8)
      var buf = buildMsg('T', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # DataRow (0 cols) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt16(0)
      body.add(0x99'u8)
      var buf = buildMsg('D', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # ParameterDescription (0 params) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt16(0)
      body.add(0x99'u8)
      var buf = buildMsg('t', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # ErrorResponse after terminator + junk
    block:
      var body: seq[byte] = @[]
      body.add(byte('S'))
      body.addCString("ERROR")
      body.add(byte('C'))
      body.addCString("XX000")
      body.add(byte('M'))
      body.addCString("boom")
      body.add(0'u8) # field terminator
      body.add(0x99'u8)
      var buf = buildMsg('E', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # NotificationResponse + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(42)
      body.addCString("chan")
      body.addCString("payload")
      body.add(0x99'u8)
      var buf = buildMsg('A', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)
    # NegotiateProtocolVersion (0 options) + junk
    block:
      var body: seq[byte] = @[]
      body.addInt32(0)
      body.addInt32(0)
      body.add(0x99'u8)
      var buf = buildMsg('v', body)
      expect PgProtocolError:
        discard parseBackendMessage(buf)

  test "CopyData":
    var buf = buildMsg('d', @[1'u8, 2, 3])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkCopyData
    check res.message.copyData == @[1'u8, 2, 3]

  test "CopyDone":
    var buf = buildMsg('c', @[])
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkCopyDone

  test "NegotiateProtocolVersion: no unrecognised options":
    var body: seq[byte] = @[]
    body.addInt32(196608) # full version number, as the server sends it
    body.addInt32(0) # zero unrecognised options
    var buf = buildMsg('v', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkNegotiateProtocolVersion
    check res.message.negotiatedVersion == 196608
    check res.message.unrecognizedOptions.len == 0

  test "NegotiateProtocolVersion: two unrecognised _pq_.* options":
    var body: seq[byte] = @[]
    body.addInt32(196610)
    body.addInt32(2)
    body.addCString("_pq_.foo")
    body.addCString("_pq_.bar")
    var buf = buildMsg('v', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkNegotiateProtocolVersion
    check res.message.negotiatedVersion == 196610
    check res.message.unrecognizedOptions == @["_pq_.foo", "_pq_.bar"]

  test "NegotiateProtocolVersion: body too short raises":
    var body: seq[byte] = @[]
    body.addInt32(0) # only 4 of the required 8 header bytes
    var buf = buildMsg('v', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "NegotiateProtocolVersion: negative option count raises":
    var body: seq[byte] = @[]
    body.addInt32(0)
    body.addInt32(-1)
    var buf = buildMsg('v', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "NegotiateProtocolVersion: option count exceeds body raises":
    var body: seq[byte] = @[]
    body.addInt32(0)
    body.addInt32(int32.high) # would need billions of trailing CStrings
    var buf = buildMsg('v', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "NegotiateProtocolVersion: option count over the cap raises before allocating":
    # Bare NULs make the count match the body exactly, so only the cap rejects it.
    let n = MaxNegotiateProtocolOptions + 1
    var body: seq[byte] = @[]
    body.addInt32(0)
    body.addInt32(int32(n))
    for _ in 0 ..< n:
      body.add(0'u8)
    var buf = buildMsg('v', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "NegotiateProtocolVersion: option count at the cap is accepted":
    let n = MaxNegotiateProtocolOptions
    var body: seq[byte] = @[]
    body.addInt32(0)
    body.addInt32(int32(n))
    for _ in 0 ..< n:
      body.add(0'u8)
    var buf = buildMsg('v', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.unrecognizedOptions.len == n

  test "NegotiateProtocolVersion: truncated CString raises":
    var body: seq[byte] = @[]
    body.addInt32(0)
    body.addInt32(1)
    body.add(cast[seq[byte]]("_pq_.foo")) # missing NUL terminator
    var buf = buildMsg('v', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

suite "Incomplete data handling":
  test "empty buffer returns psIncomplete":
    var buf: seq[byte] = @[]
    let res = parseBackendMessage(buf)
    check res.state == psIncomplete

  test "partial header returns psIncomplete":
    var buf = @[byte('R'), 0'u8, 0]
    let res = parseBackendMessage(buf)
    check res.state == psIncomplete

  test "header present but body incomplete returns psIncomplete":
    # Type + length says 9 bytes body, but only 2 provided
    var buf = @[byte('R'), 0'u8, 0, 0, 13, 0, 0]
    let res = parseBackendMessage(buf)
    check res.state == psIncomplete
    check buf.len == 7 # buffer unchanged

suite "Consecutive messages":
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  test "parse multiple messages from single buffer":
    var buf: seq[byte] = @[]
    # First: ParseComplete ('1')
    buf.add(buildMsg('1', @[]))
    # Second: BindComplete ('2')
    buf.add(buildMsg('2', @[]))
    # Third: ReadyForQuery
    buf.add(buildMsg('Z', @[byte('I')]))

    let r1 = parseBackendMessage(buf)
    check r1.state == psComplete
    check r1.message.kind == bmkParseComplete

    let r2 = parseBackendMessage(buf)
    check r2.state == psComplete
    check r2.message.kind == bmkBindComplete

    let r3 = parseBackendMessage(buf)
    check r3.state == psComplete
    check r3.message.kind == bmkReadyForQuery
    check r3.message.txStatus == tsIdle

    # Buffer should be empty now
    check buf.len == 0

    # Next parse should return incomplete
    let r4 = parseBackendMessage(buf)
    check r4.state == psIncomplete

suite "newPgQueryError":
  test "all fields populated":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'C', value: "42P01"),
      ErrorField(code: 'M', value: "relation \"foo\" does not exist"),
      ErrorField(code: 'D', value: "some detail"),
      ErrorField(code: 'H', value: "create the table first"),
    ]
    let err = newPgQueryError(fields)
    check err.sqlState == "42P01"
    check err.severity == "ERROR"
    check err.detail == "some detail"
    check err.hint == "create the table first"
    check "42P01" in err.msg
    check "relation \"foo\" does not exist" in err.msg

  test "missing optional fields default to empty":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'M', value: "something failed"),
    ]
    let err = newPgQueryError(fields)
    check err.sqlState == ""
    check err.severity == "ERROR"
    check err.detail == ""
    check err.hint == ""
    check "something failed" in err.msg

  test "inherits from PgError":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'C', value: "23505"),
      ErrorField(code: 'M', value: "duplicate key"),
    ]
    let err = newPgQueryError(fields)
    # Can be caught as PgError
    var caughtAsPgError = false
    try:
      raise err
    except PgError:
      caughtAsPgError = true
    check caughtAsPgError

  test "raw fields are preserved and accessible":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'C', value: "23505"),
      ErrorField(
        code: 'M',
        value: "duplicate key value violates unique constraint \"users_email_key\"",
      ),
      ErrorField(code: 's', value: "public"),
      ErrorField(code: 't', value: "users"),
      ErrorField(code: 'n', value: "users_email_key"),
      ErrorField(code: 'R', value: "_bt_check_unique"),
    ]
    let err = newPgQueryError(fields)
    check err.fields == fields
    check err.schemaName == "public"
    check err.tableName == "users"
    check err.constraintName == "users_email_key"
    check err.columnName == ""
    check err.dataTypeName == ""
    check err.where == ""
    check err.errorField('R') == "_bt_check_unique"
    check err.errorField('X') == ""

  test "position accessors":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'C', value: "42601"),
      ErrorField(code: 'M', value: "syntax error at or near \"FORM\""),
      ErrorField(code: 'P', value: "15"),
    ]
    let err = newPgQueryError(fields)
    check err.position == 15
    check err.internalPosition == 0
    check err.internalQuery == ""

  test "position defaults to 0 when absent or malformed":
    let absent = newPgQueryError(@[ErrorField(code: 'C', value: "42601")])
    check absent.position == 0
    let malformed = newPgQueryError(
      @[ErrorField(code: 'C', value: "42601"), ErrorField(code: 'P', value: "abc")]
    )
    check malformed.position == 0

  test "position rejects values that would overflow int (no OverflowDefect)":
    # A hostile/buggy server sending a huge decimal must not crash the caller
    # with the uncatchable OverflowDefect from `result * 10 + d`.
    let huge = newPgQueryError(
      @[
        ErrorField(code: 'C', value: "42601"),
        ErrorField(code: 'P', value: "99999999999999999999"),
        ErrorField(code: 'p', value: "1" & repeat('0', 40)),
      ]
    )
    check huge.position == 0
    check huge.internalPosition == 0
    # Boundary: a value that fits must still parse.
    let ok = newPgQueryError(
      @[
        ErrorField(code: 'C', value: "42601"), ErrorField(code: 'P', value: "123456789")
      ]
    )
    check ok.position == 123456789

  test "SQLSTATE predicates":
    proc errWithState(state: string): ref PgQueryError =
      newPgQueryError(
        @[ErrorField(code: 'S', value: "ERROR"), ErrorField(code: 'C', value: state)]
      )

    check errWithState(SqlStateUniqueViolation).isUniqueViolation
    check errWithState("23505").isIntegrityConstraintViolation
    check errWithState(SqlStateForeignKeyViolation).isForeignKeyViolation
    check errWithState(SqlStateNotNullViolation).isNotNullViolation
    check errWithState(SqlStateCheckViolation).isCheckViolation
    check errWithState(SqlStateExclusionViolation).isExclusionViolation
    check errWithState(SqlStateExclusionViolation).isIntegrityConstraintViolation
    check errWithState(SqlStateSerializationFailure).isSerializationFailure
    check errWithState(SqlStateDeadlockDetected).isDeadlockDetected
    check errWithState(SqlStateQueryCanceled).isQueryCanceled
    check errWithState(SqlStateDuplicateObject).isDuplicateObject
    check not errWithState("42P01").isUniqueViolation
    check not errWithState("42P01").isIntegrityConstraintViolation
    check not errWithState("").isIntegrityConstraintViolation

suite "Utility":
  test "formatError":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'C', value: "42P01"),
      ErrorField(code: 'M', value: "table not found"),
      ErrorField(code: 'D', value: "some detail"),
    ]
    let s = formatError(fields)
    check "ERROR" in s
    check "table not found" in s
    check "42P01" in s
    check "some detail" in s

  test "getErrorField - missing returns empty":
    let fields = @[ErrorField(code: 'S', value: "ERROR")]
    check getErrorField(fields, 'M') == ""
    check getErrorField(fields, 'S') == "ERROR"

  test "formatError with hint":
    let fields = @[
      ErrorField(code: 'S', value: "ERROR"),
      ErrorField(code: 'M', value: "permission denied"),
      ErrorField(code: 'H', value: "Grant access first"),
    ]
    let s = formatError(fields)
    check "HINT: Grant access first" in s

  test "formatError minimal - only message":
    let fields = @[ErrorField(code: 'M', value: "something failed")]
    let s = formatError(fields)
    check "something failed" in s

  test "getErrorField - empty list":
    let fields: seq[ErrorField] = @[]
    check getErrorField(fields, 'S') == ""

  test "typeByte matches the protocol's type byte for every kind":
    # An enum-indexed literal: a new kind fails to compile until listed here.
    const wire: array[BackendMessageKind, char] = [
      bmkAuthenticationOk: 'R',
      bmkAuthenticationCleartextPassword: 'R',
      bmkAuthenticationMD5Password: 'R',
      bmkAuthenticationSASL: 'R',
      bmkAuthenticationSASLContinue: 'R',
      bmkAuthenticationSASLFinal: 'R',
      bmkBackendKeyData: 'K',
      bmkBindComplete: '2',
      bmkCloseComplete: '3',
      bmkCommandComplete: 'C',
      bmkCopyInResponse: 'G',
      bmkCopyOutResponse: 'H',
      bmkCopyBothResponse: 'W',
      bmkCopyData: 'd',
      bmkCopyDone: 'c',
      bmkDataRow: 'D',
      bmkEmptyQueryResponse: 'I',
      bmkErrorResponse: 'E',
      bmkNegotiateProtocolVersion: 'v',
      bmkNoData: 'n',
      bmkNoticeResponse: 'N',
      bmkNotificationResponse: 'A',
      bmkParameterDescription: 't',
      bmkParameterStatus: 'S',
      bmkParseComplete: '1',
      bmkPortalSuspended: 's',
      bmkReadyForQuery: 'Z',
      bmkRowDescription: 'T',
    ]
    for kind in BackendMessageKind:
      checkpoint($kind)
      check typeByte(kind) == wire[kind]

suite "Backend decoding - edge cases":
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  test "RowDescription with 0 fields":
    var body: seq[byte] = @[]
    body.addInt16(0)
    var buf = buildMsg('T', body)
    let res = parseBackendMessage(buf)
    check res.state == psComplete
    check res.message.kind == bmkRowDescription
    check res.message.fields.len == 0

  test "RowDescription with multiple fields":
    var body: seq[byte] = @[]
    body.addInt16(2)
    # field 1
    body.addCString("col_a")
    body.addInt32(1000) # tableOid
    body.addInt16(1) # columnAttrNum
    body.addInt32(23) # typeOid int4
    body.addInt16(4) # typeSize
    body.addInt32(-1) # typeMod
    body.addInt16(0) # formatCode
    # field 2
    body.addCString("col_b")
    body.addInt32(1000)
    body.addInt16(2)
    body.addInt32(25) # typeOid text
    body.addInt16(-1) # typeSize (variable)
    body.addInt32(-1) # typeMod
    body.addInt16(0) # formatCode
    var buf = buildMsg('T', body)
    let res = parseBackendMessage(buf)
    check res.message.fields.len == 2
    check res.message.fields[0].name == "col_a"
    check res.message.fields[0].typeOid == 23
    check res.message.fields[0].columnAttrNum == 1
    check res.message.fields[1].name == "col_b"
    check res.message.fields[1].typeOid == 25
    check res.message.fields[1].typeSize == -1

  test "DataRow with 0 columns":
    var body: seq[byte] = @[]
    body.addInt16(0)
    var buf = buildMsg('D', body)
    let res = parseBackendMessage(buf)
    check res.message.kind == bmkDataRow
    check res.message.columns.len == 0

  test "DataRow with empty data (len=0 vs NULL)":
    var body: seq[byte] = @[]
    body.addInt16(2)
    body.addInt32(0) # empty string (NOT NULL)
    body.addInt32(-1) # NULL
    var buf = buildMsg('D', body)
    let res = parseBackendMessage(buf)
    check res.message.columns[0].isSome
    check res.message.columns[0].get.len == 0
    check res.message.columns[1].isNone

  test "DataRow with large column":
    var body: seq[byte] = @[]
    body.addInt16(1)
    let largeData = newSeq[byte](1000)
    body.addInt32(int32(largeData.len))
    body.add(largeData)
    var buf = buildMsg('D', body)
    let res = parseBackendMessage(buf)
    check res.message.columns[0].get.len == 1000

  test "DataRow with negative column length raises PgProtocolError":
    var body: seq[byte] = @[]
    body.addInt16(1)
    body.addInt32(-2) # invalid: only -1 (NULL) is valid
    var buf = buildMsg('D', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "DataRow with skipDataRow=true consumes without decoding columns":
    var body: seq[byte] = @[]
    body.addInt16(2)
    body.addInt32(3)
    body.add(cast[seq[byte]]("abc"))
    body.addInt32(-1)
    let buf = buildMsg('D', body)
    var consumed: int
    let res = parseBackendMessage(buf, consumed, skipDataRow = true)
    check res.state == psDataRow
    check consumed == buf.len

  test "skipDataRow ignored when rowData is provided":
    var body: seq[byte] = @[]
    body.addInt16(1)
    body.addInt32(2)
    body.add(cast[seq[byte]]("hi"))
    let buf = buildMsg('D', body)
    var consumed: int
    let rd = newRowData(1'i16)
    let res = parseBackendMessage(buf, consumed, rd, skipDataRow = true)
    check res.state == psDataRow
    check consumed == buf.len
    # Column decoded into RowData
    check rd.cellIndex.len == 2
    check rd.cellIndex[1] == 2'i32 # column length

  test "skipDataRow=false preserves legacy full-decode behaviour":
    var body: seq[byte] = @[]
    body.addInt16(1)
    body.addInt32(2)
    body.add(cast[seq[byte]]("hi"))
    let buf = buildMsg('D', body)
    var consumed: int
    let res = parseBackendMessage(buf, consumed) # default skipDataRow = false
    check res.state == psComplete
    check res.message.kind == bmkDataRow
    check res.message.columns.len == 1
    check cast[string](res.message.columns[0].get) == "hi"

  test "unknown message type raises PgProtocolError":
    var buf = buildMsg('?', @[0'u8])
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "unknown authentication type raises PgProtocolError":
    var body: seq[byte] = @[]
    body.addInt32(99) # unknown auth type
    var buf = buildMsg('R', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "invalid message length raises PgProtocolError":
    # length < 4 is invalid
    var buf = @[byte('Z'), 0'u8, 0, 0, 3, byte('I')]
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "oversized message length raises PgProtocolError before allocation":
    # Header advertises a near-int32-max body; without a cap this would
    # cause the recv loop to grow recvBuf until OOM. The parser must
    # reject such headers before any further read.
    var buf = @[byte('D'), 0x7F'u8, 0xFF'u8, 0xFF'u8, 0xFF'u8] # msgLen = int32.high
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "configurable maxLen rejects header above caller's threshold":
    # 100-byte body declared, but caller permits only 32 bytes total.
    var buf = @[byte('C'), 0'u8, 0, 0, 100'u8]
    var consumed: int
    expect PgProtocolError:
      discard parseBackendMessage(buf, consumed, nil, 32)

  test "maxLen permits message exactly at the limit":
    # Build a CommandComplete ("C") of total size = 1 + 4 + 4 = 9 bytes.
    var body: seq[byte] = @[]
    body.addCString("OK")
    var buf = buildMsg('C', body)
    var consumed: int
    let res = parseBackendMessage(buf, consumed, nil, buf.len)
    check res.state == psComplete
    check consumed == buf.len

  test "SASL with multiple mechanisms":
    var body: seq[byte] = @[]
    body.addInt32(10)
    body.addCString("SCRAM-SHA-256")
    body.addCString("SCRAM-SHA-512")
    body.add(0'u8)
    var buf = buildMsg('R', body)
    let res = parseBackendMessage(buf)
    check res.message.saslMechanisms == @["SCRAM-SHA-256", "SCRAM-SHA-512"]

  test "NotificationResponse with empty payload":
    var body: seq[byte] = @[]
    body.addInt32(55)
    body.addCString("channel")
    body.addCString("")
    var buf = buildMsg('A', body)
    let res = parseBackendMessage(buf)
    check res.message.notifChannel == "channel"
    check res.message.notifPayload == ""

  test "ErrorResponse with all standard fields":
    var body: seq[byte] = @[]
    body.add(byte('S'))
    body.addCString("ERROR")
    body.add(byte('V'))
    body.addCString("ERROR")
    body.add(byte('C'))
    body.addCString("23505")
    body.add(byte('M'))
    body.addCString("duplicate key")
    body.add(byte('D'))
    body.addCString("Key (id)=(1) already exists")
    body.add(byte('H'))
    body.addCString("Delete the existing row first")
    body.add(byte('W'))
    body.addCString("somewhere")
    body.add(byte('F'))
    body.addCString("nbtinsert.c")
    body.add(byte('L'))
    body.addCString("666")
    body.add(byte('R'))
    body.addCString("_bt_check_unique")
    body.add(0'u8)
    var buf = buildMsg('E', body)
    let res = parseBackendMessage(buf)
    check res.message.errorFields.len == 10
    check getErrorField(res.message.errorFields, 'C') == "23505"
    check getErrorField(res.message.errorFields, 'D') == "Key (id)=(1) already exists"
    check getErrorField(res.message.errorFields, 'F') == "nbtinsert.c"

  test "CommandComplete various tags":
    for tag in ["SELECT 100", "INSERT 0 5", "UPDATE 3", "DELETE 1", "CREATE TABLE"]:
      var body: seq[byte] = @[]
      body.addCString(tag)
      var buf = buildMsg('C', body)
      let res = parseBackendMessage(buf)
      check res.message.commandTag == tag

  test "CopyInResponse binary with multiple columns":
    var body: seq[byte] = @[]
    body.add(1'u8) # binary
    body.addInt16(3)
    body.addInt16(1)
    body.addInt16(0)
    body.addInt16(1)
    var buf = buildMsg('G', body)
    let res = parseBackendMessage(buf)
    check res.message.copyFormat == cfBinary
    check res.message.copyColumnFormats == @[1'i16, 0, 1]

  test "buffer preserved on incomplete parse":
    var buf = @[byte('Z'), 0'u8, 0, 0, 5]
    # Need 6 total bytes (1 type + 4 len + 1 body), only have 5
    let original = buf
    let res = parseBackendMessage(buf)
    check res.state == psIncomplete
    check buf == original

  test "ErrorResponse rejects excessive field count":
    var body: seq[byte] = @[]
    for _ in 0 .. MaxErrorOrNoticeFields:
      body.add(byte('S'))
      body.addCString("x")
    body.add(0'u8)
    var buf = buildMsg('E', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "NoticeResponse rejects excessive field count":
    var body: seq[byte] = @[]
    for _ in 0 .. MaxErrorOrNoticeFields:
      body.add(byte('S'))
      body.addCString("x")
    body.add(0'u8)
    var buf = buildMsg('N', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

  test "AuthenticationSASL rejects excessive mechanism count":
    var body: seq[byte] = @[]
    body.addInt32(10)
    for i in 0 .. MaxSaslMechanisms:
      body.addCString("MECH-" & $i)
    body.add(0'u8)
    var buf = buildMsg('R', body)
    expect PgProtocolError:
      discard parseBackendMessage(buf)

suite "Frontend encoding - edge cases":
  test "encodeBind with result formats":
    let msg = encodeBind("", "", @[0'i16], @[some(@[byte('1')])], @[1'i16])
    check msg[0] == byte('B')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  test "encodeParse with no param types":
    let msg = encodeParse("", "SELECT 1")
    check msg[0] == byte('P')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

  test "encodeStartup with empty database":
    let msg = encodeStartup("user", "")
    let s = cast[string](msg[8 .. ^1])
    check "user" in s
    check "database" notin s

  test "encodeDescribe portal vs statement":
    let stmtMsg = encodeDescribe(dkStatement, "s1")
    let portalMsg = encodeDescribe(dkPortal, "p1")
    check stmtMsg[5] == byte('S')
    check portalMsg[5] == byte('P')

  test "encodeCopyFail with empty message":
    let msg = encodeCopyFail("")
    check msg[0] == byte('f')
    check decodeInt32(msg, 1) == int32(msg.len - 1)

suite "receive buffer accessors":
  test "consumeRecv advances the read pointer by exactly its count":
    let conn = PgConnection(recvBuf: @[1'u8, 2, 3, 4], recvBufStart: 1)
    check conn.recvBufLen() == 3
    conn.consumeRecv(2)
    check conn.recvBufStart == 3
    check conn.recvBufLen() == 1
    conn.consumeRecv(1)
    check conn.recvBufLen() == 0

suite "nextMessage recvBufStart update":
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  proc buildDataRowMsg(values: openArray[string]): seq[byte] =
    var body: seq[byte] = @[]
    body.addInt16(int16(values.len))
    for v in values:
      body.addInt32(int32(v.len))
      for c in v:
        body.add(byte(c))
    buildMsg('D', body)

  proc mockConn(): PgConnection =
    PgConnection(
      recvBuf: @[],
      recvBufStart: 0,
      state: csReady,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
    )

  test "recvBufStart advances past DataRows on exception":
    var conn = mockConn()
    let validRow = buildDataRowMsg(["hello"])
    # Build a malformed DataRow: claims 1 column but body is truncated
    var badBody: seq[byte] = @[]
    badBody.addInt16(1)
    badBody.addInt32(-2) # invalid column length
    let badRow = buildMsg('D', badBody)

    conn.recvBuf = validRow & badRow
    conn.recvBufStart = 0

    var rd = newRowData(1)
    var count: int32 = 0
    expect PgProtocolError:
      discard conn.nextMessage(rd, addr count)

    # recvBufStart should have advanced past the valid DataRow
    check conn.recvBufStart == validRow.len

  test "recvBufStart advances past multiple DataRows before non-DataRow":
    var conn = mockConn()
    let row1 = buildDataRowMsg(["a"])
    let row2 = buildDataRowMsg(["bb"])
    # CommandComplete: 'C' with tag "SELECT 2\0"
    var ccBody: seq[byte] = @[]
    for c in "SELECT 2":
      ccBody.add(byte(c))
    ccBody.add(0'u8)
    let cc = buildMsg('C', ccBody)

    conn.recvBuf = row1 & row2 & cc
    conn.recvBufStart = 0

    var rd = newRowData(1)
    var count: int32 = 0
    let opt = conn.nextMessage(rd, addr count)

    check opt.isSome
    check opt.get.kind == bmkCommandComplete
    check count == 2
    check conn.recvBufStart == row1.len + row2.len + cc.len

suite "nextMessage skipDataRow":
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  proc buildDataRowMsg(values: openArray[string]): seq[byte] =
    var body: seq[byte] = @[]
    body.addInt16(int16(values.len))
    for v in values:
      body.addInt32(int32(v.len))
      for c in v:
        body.add(byte(c))
    buildMsg('D', body)

  proc buildCommandComplete(tag: string): seq[byte] =
    var body: seq[byte] = @[]
    for c in tag:
      body.add(byte(c))
    body.add(0'u8)
    buildMsg('C', body)

  proc mockConn(): PgConnection =
    PgConnection(
      recvBuf: @[],
      recvBufStart: 0,
      state: csReady,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
    )

  test "skipDataRow=true skips a DataRow and surfaces the next non-DataRow":
    var conn = mockConn()
    let row = buildDataRowMsg(["hello"])
    let cc = buildCommandComplete("SELECT 1")
    conn.recvBuf = row & cc
    conn.recvBufStart = 0

    let opt = conn.nextMessage(skipDataRow = true)
    check opt.isSome
    check opt.get.kind == bmkCommandComplete
    check conn.recvBufStart == row.len + cc.len

  test "skipDataRow=true skips multiple DataRows before CommandComplete":
    var conn = mockConn()
    let row1 = buildDataRowMsg(["a"])
    let row2 = buildDataRowMsg(["bb"])
    let cc = buildCommandComplete("SELECT 2")
    conn.recvBuf = row1 & row2 & cc
    conn.recvBufStart = 0

    let opt = conn.nextMessage(skipDataRow = true)
    check opt.isSome
    check opt.get.kind == bmkCommandComplete
    check conn.recvBufStart == row1.len + row2.len + cc.len

  test "skipDataRow=true with a rowCount sink fails closed":
    var conn = mockConn()
    let row1 = buildDataRowMsg(["a"])
    let row2 = buildDataRowMsg(["bb"])
    let cc = buildCommandComplete("SELECT 2")
    conn.recvBuf = row1 & row2 & cc
    conn.recvBufStart = 0

    var count: int32 = 0
    # A skip frames the row without decoding it, so the count would have no
    # `data` behind it: rejected like any other row sink without a RowData.
    expect PgProtocolError:
      discard conn.nextMessage(rowCount = addr count, skipDataRow = true)
    check count == 0
    check conn.state == csClosed

  test "skipDataRow gated when rowData is provided — row is decoded":
    var conn = mockConn()
    let row = buildDataRowMsg(["hi"])
    conn.recvBuf = row
    conn.recvBufStart = 0

    var rd = newRowData(1)
    var count: int32 = 0
    # rowData != nil overrides skipDataRow: the row is decoded into rd,
    # then the loop hits psIncomplete and returns none.
    let opt = conn.nextMessage(rd, addr count, skipDataRow = true)
    check opt.isNone
    check count == 1
    check rd.cellIndex.len == 2 # 1 column * (offset, length)
    check rd.cellIndex[1] == 2'i32 # "hi" length
    check conn.recvBufStart == row.len

  test "rowCount sink with no RowData fails closed instead of counting":
    var conn = mockConn()
    let row = buildDataRowMsg(["hello"])
    let cc = buildCommandComplete("SELECT 1")
    conn.recvBuf = row & cc
    conn.recvBufStart = 0

    var count: int32 = 0
    expect PgProtocolError:
      discard conn.nextMessage(rowCount = addr count)
    check count == 0
    check conn.state == csClosed

  test "onRow sink with no RowData fails closed instead of dropping the row":
    var conn = mockConn()
    conn.recvBuf = buildDataRowMsg(["hello"])
    conn.recvBufStart = 0

    var rows = 0
    var callbackError: ref CatchableError = nil
    let onRow: RowCallback = proc(row: Row) {.gcsafe.} =
      inc rows
    expect PgProtocolError:
      discard conn.nextMessage(onRow = onRow, onRowError = addr callbackError)
    check rows == 0
    check callbackError == nil
    check conn.state == csClosed

  test "without a row sink the DataRow is still returned as a message":
    var conn = mockConn()
    let row = buildDataRowMsg(["hello"])
    conn.recvBuf = row
    conn.recvBufStart = 0

    let opt = conn.nextMessage()
    check opt.isSome
    check opt.get.kind == bmkDataRow
    check opt.get.columns.len == 1
    check conn.state == csReady
    check conn.recvBufStart == row.len

suite "nextMessage onRow requires onRowError":
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  proc buildDataRowMsg(values: openArray[string]): seq[byte] =
    var body: seq[byte] = @[]
    body.addInt16(int16(values.len))
    for v in values:
      body.addInt32(int32(v.len))
      for c in v:
        body.add(byte(c))
    buildMsg('D', body)

  proc mockConn(): PgConnection =
    PgConnection(
      recvBuf: @[],
      recvBufStart: 0,
      state: csReady,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
    )

  test "onRow without onRowError raises PgProtocolError, connection stays open":
    var conn = mockConn()
    conn.recvBuf = buildDataRowMsg(["hello"])
    conn.recvBufStart = 0
    var rd = newRowData(1)
    let cb: RowCallback = proc(row: Row) {.gcsafe, raises: [].} =
      discard
    expect PgProtocolError:
      discard conn.nextMessage(rd, onRow = cb)
    # Caller bug, not a broken peer: the guard must not close the connection.
    check conn.state == csReady

  test "onRow with onRowError defers the first callback failure":
    var conn = mockConn()
    conn.recvBuf = buildDataRowMsg(["hello"])
    conn.recvBufStart = 0
    var rd = newRowData(1)
    let cb: RowCallback = proc(row: Row) {.gcsafe, raises: [CatchableError].} =
      raise newException(CatchableError, "boom")
    var slot: ref CatchableError = nil
    let opt = conn.nextMessage(rd, onRow = cb, onRowError = addr slot)
    check opt.isNone # row consumed, then psIncomplete on the empty tail
    check slot != nil
    check slot.msg == "boom"

suite "nextMessage ParameterStatus bounds":
  ## hostile distinct-key / byte flooding of ParameterStatus must fail-closed
  ## under MaxServerParams / MaxServerParamsBytes (updates to existing keys stay OK).
  proc buildMsg(msgType: char, body: seq[byte]): seq[byte] =
    result = @[byte(msgType)]
    result.addInt32(int32(4 + body.len))
    result.add(body)

  proc buildParameterStatusMsg(name, value: string): seq[byte] =
    var body: seq[byte] = @[]
    body.addCString(name)
    body.addCString(value)
    buildMsg('S', body)

  proc buildReadyForQuery(): seq[byte] =
    buildMsg('Z', @[byte('I')])

  proc mockConn(): PgConnection =
    PgConnection(
      recvBuf: @[],
      recvBufStart: 0,
      state: csReady,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      serverParamsBytes: 0,
      createdAt: Moment.now(),
    )

  test "records ParameterStatus under the caps":
    var conn = mockConn()
    conn.recvBuf =
      buildParameterStatusMsg("server_version", "15.2") & buildReadyForQuery()
    let opt = conn.nextMessage()
    check opt.isSome
    check opt.get.kind == bmkReadyForQuery
    check conn.serverParams["server_version"] == "15.2"
    check conn.serverParamsBytes == "server_version".len + "15.2".len
    check conn.state == csReady

  test "updates an existing key without counting a new entry":
    var conn = mockConn()
    # Fill to the key cap, then rewrite one existing key — must not raise.
    var buf: seq[byte] = @[]
    var expectedBytes = 0
    for i in 0 ..< MaxServerParams:
      let name = "k" & $i
      buf.add(buildParameterStatusMsg(name, "v"))
      expectedBytes += name.len + "v".len
    buf.add(buildParameterStatusMsg("k0", "vv")) # overwrite: +1 byte delta
    buf.add(buildReadyForQuery())
    conn.recvBuf = buf
    let opt = conn.nextMessage()
    check opt.isSome
    check opt.get.kind == bmkReadyForQuery
    check conn.serverParams.len == MaxServerParams
    check conn.serverParams["k0"] == "vv"
    check conn.serverParamsBytes == expectedBytes + 1
    check conn.state == csReady

  test "value updates account for the delta (grow and shrink)":
    var conn = mockConn()
    # Insert "k" -> "vvvv": name 1 + value 4 = 5 bytes.
    conn.recvBuf = buildParameterStatusMsg("k", "vvvv") & buildReadyForQuery()
    let first = conn.nextMessage()
    check first.isSome
    check conn.serverParamsBytes == "k".len + "vvvv".len

    # Shrink "vvvv" -> "v": delta -3 must decrement the running total.
    conn.recvBufStart = 0
    conn.recvBuf = buildParameterStatusMsg("k", "v") & buildReadyForQuery()
    let second = conn.nextMessage()
    check second.isSome
    check conn.serverParams["k"] == "v"
    check conn.serverParamsBytes == "k".len + "v".len

    # Grow "v" -> "vvvvvv": delta +5 must increment it.
    conn.recvBufStart = 0
    conn.recvBuf = buildParameterStatusMsg("k", "vvvvvv") & buildReadyForQuery()
    let third = conn.nextMessage()
    check third.isSome
    check conn.serverParams["k"] == "vvvvvv"
    check conn.serverParamsBytes == "k".len + "vvvvvv".len

  test "new key past MaxServerParams closes the connection":
    var conn = mockConn()
    var buf: seq[byte] = @[]
    for i in 0 ..< MaxServerParams:
      buf.add(buildParameterStatusMsg("k" & $i, "v"))
    buf.add(buildParameterStatusMsg("overflow", "x"))
    conn.recvBuf = buf
    expect PgProtocolError:
      discard conn.nextMessage()
    check conn.state == csClosed
    check conn.serverParams.len == MaxServerParams
    check not conn.serverParams.hasKey("overflow")

  test "byte total past MaxServerParamsBytes closes the connection":
    var conn = mockConn()
    # Seed just under the cap via private fields, then one more distinct key.
    conn.serverParams["seed"] = "x"
    conn.serverParamsBytes = MaxServerParamsBytes - 1
    conn.recvBuf = buildParameterStatusMsg("n", "yy") # +3 bytes → over
    expect PgProtocolError:
      discard conn.nextMessage()
    check conn.state == csClosed
    check not conn.serverParams.hasKey("n")
    check conn.serverParamsBytes == MaxServerParamsBytes - 1

  test "client_encoding other than UTF8 closes the connection":
    var conn = mockConn()
    conn.recvBuf =
      buildParameterStatusMsg("client_encoding", "UTF8") & buildReadyForQuery()
    check conn.nextMessage().isSome
    check conn.state == csReady
    conn.recvBufStart = 0
    conn.recvBuf = buildParameterStatusMsg("client_encoding", "SJIS")
    expect PgProtocolError:
      discard conn.nextMessage()
    check conn.state == csClosed
    check conn.serverParams["client_encoding"] == "SJIS"

  test "oversized client_encoding hits the byte cap before being quoted":
    var conn = mockConn()
    conn.recvBuf =
      buildParameterStatusMsg("client_encoding", 'x'.repeat(MaxServerParamsBytes))
    try:
      discard conn.nextMessage()
      fail()
    except PgProtocolError as e:
      check "byte total" in e.msg
    check conn.state == csClosed

  test "client_encoding accepts other UTF8 spellings":
    var conn = mockConn()
    conn.recvBuf =
      buildParameterStatusMsg("client_encoding", "UNICODE") & buildReadyForQuery()
    check conn.nextMessage().isSome
    check conn.state == csReady
    check conn.serverParams["client_encoding"] == "UNICODE"

  test "DateStyle output style other than ISO closes the connection":
    for style in ["SQL, DMY", "Postgres, MDY", "German, DMY"]:
      checkpoint style
      var conn = mockConn()
      conn.recvBuf = buildParameterStatusMsg("DateStyle", style)
      expect PgProtocolError:
        discard conn.nextMessage()
      check conn.state == csClosed
      check conn.serverParams["DateStyle"] == style

  test "DateStyle field order change keeps the connection":
    # The ISO output the decoders read does not depend on the order.
    var conn = mockConn()
    conn.recvBuf =
      buildParameterStatusMsg("DateStyle", "ISO, MDY") &
      buildParameterStatusMsg("DateStyle", "ISO, DMY") & buildReadyForQuery()
    check conn.nextMessage().isSome
    check conn.state == csReady
    check conn.serverParams["DateStyle"] == "ISO, DMY"

  test "non-ISO DateStyle during startup closes the connection":
    # ISO is sent at startup; this means a server or proxy ignored it.
    var conn = mockConn()
    conn.state = csAuthentication
    conn.recvBuf =
      buildParameterStatusMsg("DateStyle", "SQL, DMY") & buildReadyForQuery()
    expect PgProtocolError:
      discard conn.nextMessage()
    check conn.state == csClosed

  test "value at the byte cap is accepted":
    var conn = mockConn()
    # Leave exactly 3 bytes of room, then store name "ab" + value "c".
    conn.serverParamsBytes = MaxServerParamsBytes - 3
    conn.recvBuf = buildParameterStatusMsg("ab", "c") & buildReadyForQuery()
    let opt = conn.nextMessage()
    check opt.isSome
    check conn.serverParamsBytes == MaxServerParamsBytes
    check conn.serverParams["ab"] == "c"
    check conn.state == csReady

  test "value growth past the byte cap closes the connection":
    var conn = mockConn()
    conn.serverParams["k"] = "v"
    conn.serverParamsBytes = MaxServerParamsBytes - 5
    # Grow "v"(1) → 8-byte value: delta +7 pushes past the remaining 5.
    conn.recvBuf = buildParameterStatusMsg("k", "12345678")
    expect PgProtocolError:
      discard conn.nextMessage()
    check conn.state == csClosed
    check conn.serverParams["k"] == "v"
    check conn.serverParamsBytes == MaxServerParamsBytes - 5

suite "enqueueNotification with an outstanding handoff":
  ## Regression: the handoff was charged against `notifyMaxQueue`, shrinking the
  ## configured depth by one — a cap of 1 dropped every arrival while the queue
  ## sat empty. The cap counts queued notifications only; the handoff belongs to
  ## a waiter that is about to consume it.
  proc handoffConn(queued: int, maxQueue: int): PgConnection =
    result = PgConnection(
      recvBuf: @[],
      state: csListening,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
      notifyQueue: initDeque[Notification](),
      config: ConnConfig(),
    )
    for i in 1 .. queued:
      result.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: $i))
    # The state between completing a waiter and that waiter resuming.
    result.hasNotifyHandoff = true
    result.notifyMaxQueue = maxQueue

  test "a cap of one still admits an arrival while a handoff is outstanding":
    let conn = handoffConn(queued = 0, maxQueue = 1)
    conn.enqueueNotification(Notification(pid: 1, channel: "ch", payload: "new"))
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "new"
    check conn.notifyDropped == 0

  test "a backlog above a lowered cap is trimmed down to it in one report":
    # `notifyMaxQueue` lowered while entries admitted under the old cap are
    # still queued: they all go, in one overflow report, not one per arrival.
    let conn = handoffConn(queued = 2, maxQueue = 1)
    var reported = -1
    conn.onNotifyOverflow proc(dropped: int) {.gcsafe, raises: [].} =
      reported = dropped
    conn.enqueueNotification(Notification(pid: 1, channel: "ch", payload: "new"))
    check reported == 2
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "new"

  test "requeueHandoff drops nothing and the next arrival trims the overshoot":
    # The handoff predates the queue, so it goes back to the front intact; the
    # cap is restored by the next arrival, still drop-oldest.
    let conn = handoffConn(queued = 2, maxQueue = 2)
    conn.requeueHandoff(Notification(pid: 1, channel: "ch", payload: "handoff"))
    check conn.notifyQueue.len == 3
    check conn.notifyQueue[0].payload == "handoff"
    check conn.notifyDropped == 0
    conn.enqueueNotification(Notification(pid: 1, channel: "ch", payload: "new"))
    check conn.notifyQueue.len == 2
    check conn.notifyQueue[0].payload == "2"
    check conn.notifyQueue[1].payload == "new"
    check conn.notifyDropped == 2

  test "drop-oldest applies at the cap regardless of the handoff":
    let conn = handoffConn(queued = 2, maxQueue = 2)
    conn.enqueueNotification(Notification(pid: 1, channel: "ch", payload: "new"))
    check conn.notifyQueue.len == 2
    check conn.notifyQueue[0].payload == "2" # oldest went, arrival stayed
    check conn.notifyQueue[1].payload == "new"
    check conn.notifyDropped == 1

suite "enqueueNotification byte cap":
  ## Dual of the count cap: drop-oldest on ``channel.len + payload.len``;
  ## oversize is refused rather than wiping the backlog.
  proc byteConn(maxBytes: int, maxQueue = 1024): PgConnection =
    PgConnection(
      recvBuf: @[],
      state: csListening,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
      notifyQueue: initDeque[Notification](),
      notifyMaxQueue: maxQueue,
      notifyMaxQueueBytes: maxBytes,
      config: ConnConfig(),
    )

  proc n(payload: string, channel = "ch"): Notification =
    Notification(pid: 1, channel: channel, payload: payload)

  test "drop-oldest when queued channel+payload exceeds the byte cap":
    let conn = byteConn(maxBytes = 10, maxQueue = 100)
    conn.enqueueNotification(n("12345")) # "ch"+5 = 7
    conn.enqueueNotification(n("67890")) # 7+7 > 10, drop first
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "67890"
    check conn.notifyDropped == 1

  test "a single notification larger than the byte cap is not queued":
    let conn = byteConn(maxBytes = 10)
    conn.enqueueNotification(n("tiny")) # 2+4 = 6, kept
    var reported = -1
    conn.onNotifyOverflow proc(dropped: int) {.gcsafe, raises: [].} =
      reported = dropped
    conn.enqueueNotification(n("1234567890")) # 2+10 = 12 > 10, drop incoming
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "tiny"
    check conn.notifyDropped == 1
    check reported == 1

  test "an oversized requeue is trimmed on the next arrival":
    let conn = byteConn(maxBytes = 10)
    conn.enqueueNotification(n("ok")) # 2+2 = 4
    conn.requeueHandoff(n("1234567890")) # 12, no trim
    check conn.notifyQueue.len == 2
    check conn.notifyDropped == 0
    conn.enqueueNotification(n("x")) # 3; overshoot 12 is dropped first
    check conn.notifyQueue.len == 2
    check conn.notifyQueue[0].payload == "ok"
    check conn.notifyQueue[1].payload == "x"
    check conn.notifyDropped == 1

  test "an oversized arrival still trims an overshot backlog and reports both":
    let conn = byteConn(maxBytes = 10)
    conn.enqueueNotification(n("tiny")) # 2+4 = 6
    conn.requeueHandoff(n("1234567890")) # 2+10 = 12, no trim; at the front
    check conn.notifyQueue.len == 2
    var reported = -1
    conn.onNotifyOverflow proc(dropped: int) {.gcsafe, raises: [].} =
      reported = dropped
    conn.enqueueNotification(n("1234567890")) # 12 > 10, refused; overshoot trimmed first
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "tiny"
    check conn.notifyDropped == 2
    check reported == 2

  test "byte cap <= 0 is unbounded while the count cap still binds":
    let conn = byteConn(maxBytes = 0, maxQueue = 2)
    conn.enqueueNotification(n("1"))
    conn.enqueueNotification(n("2"))
    conn.enqueueNotification(n("3"))
    check conn.notifyQueue.len == 2
    check conn.notifyQueue[0].payload == "2"
    check conn.notifyQueue[1].payload == "3"
    check conn.notifyDropped == 1

  test "count cap <= 0 is unbounded while the byte cap still binds":
    let conn = byteConn(maxBytes = 10, maxQueue = 0)
    conn.enqueueNotification(n("12345"))
    conn.enqueueNotification(n("67890"))
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "67890"
    check conn.notifyDropped == 1

  test "a lowered byte cap is trimmed down on the next arrival":
    let conn = byteConn(maxBytes = 100, maxQueue = 100)
    conn.enqueueNotification(n("12345"))
    conn.enqueueNotification(n("67890"))
    check conn.notifyQueue.len == 2
    conn.notifyMaxQueueBytes = 10
    var reported = -1
    conn.onNotifyOverflow proc(dropped: int) {.gcsafe, raises: [].} =
      reported = dropped
    conn.enqueueNotification(n("12345")) # 7; both 7-byte entries must go
    check reported == 2
    check conn.notifyQueue.len == 1
    check conn.notifyQueue[0].payload == "12345"
    check conn.notifyDropped == 2

  test "an outstanding handoff is not charged against the byte cap":
    let conn = byteConn(maxBytes = 7, maxQueue = 100)
    conn.hasNotifyHandoff = true
    conn.notifyHandoff = n("ABCDE") # 2+5 = 7 outstanding, must not count
    conn.enqueueNotification(n("12345")) # 7, fills the cap by itself
    check conn.notifyQueue.len == 1
    check conn.notifyDropped == 0

suite "waitNotification defensive branch":
  proc mockNotifyConn(): PgConnection =
    PgConnection(
      recvBuf: @[],
      recvBufStart: 0,
      state: csReady,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
      notifyQueue: initDeque[Notification](),
      notifyDropped: 0,
      listenError: nil,
      listenTask: newFuture[void]("listenTask"),
      notifyWaiter: nil,
      config: ConnConfig(),
    )

  proc notifyMsg(pid: int32, channel, payload: string): BackendMessage =
    BackendMessage(
      kind: bmkNotificationResponse,
      notifPid: pid,
      notifChannel: channel,
      notifPayload: payload,
    )

  test "waitNotification raises PgStateError when waiter completes with empty queue":
    proc t() {.async.} =
      var conn = mockNotifyConn()
      doAssert not conn.listenTask.finished
      let fut = conn.waitNotification()
      doAssert not fut.finished
      doAssert conn.notifyWaiter != nil
      doAssert not conn.notifyWaiter.finished
      # Simulate pump completing waiter without enqueueing (defensive branch)
      conn.notifyWaiter.complete()
      var raised = false
      try:
        discard await fut
      except PgStateError as e:
        doAssert "No notification available" in e.msg
        raised = true
      except CatchableError as e:
        echo "unexpected error: ", e.msg, " type:", e.name
        doAssert false
      doAssert raised

    waitFor t()

  test "waitNotification early return when queue already has notification":
    proc t() {.async.} =
      var conn = mockNotifyConn()
      conn.notifyQueue.addLast(Notification(pid: 42, channel: "ch", payload: "p"))
      doAssert conn.notifyQueue.len == 1
      let n = await conn.waitNotification()
      doAssert n.channel == "ch"
      doAssert n.payload == "p"
      doAssert conn.notifyQueue.len == 0
      # Subsequent wait with empty queue and no pump should still park;
      # verify the defensive branch via empty complete still works
      let fut1 = conn.waitNotification()
      doAssert not fut1.finished
      let waiter = conn.notifyWaiter
      doAssert waiter != nil
      waiter.complete()
      var raised = false
      try:
        discard await fut1
      except PgStateError as e:
        doAssert "No notification available" in e.msg
        raised = true
      doAssert raised

    waitFor t()

  test "waitNotification concurrent guard rejects a second caller":
    proc t() {.async.} =
      var conn = mockNotifyConn()
      let fut1 = conn.waitNotification()
      doAssert not fut1.finished
      doAssert conn.notifyWaiter != nil
      var raised = false
      try:
        discard await conn.waitNotification()
      except PgStateError as e:
        doAssert "Another waitNotification is already active" in e.msg
        raised = true
      doAssert raised
      # The parked waiter is served through the handoff, so nothing it owns is
      # ever in the queue for a second caller to steal.
      conn.dispatchNotification(notifyMsg(1, "ch", "p"))
      doAssert conn.notifyQueue.len == 0
      let n = await fut1
      doAssert n.payload == "p"
      doAssert conn.notifyQueue.len == 0
      doAssert not conn.hasNotifyHandoff
      doAssert conn.notifyWaiter == nil

    waitFor t()

  test "registerNotifyWaiter rejects a second waiter and keeps the first":
    var conn = mockNotifyConn()
    let first = newFuture[void]("first")
    let second = newFuture[void]("second")
    conn.registerNotifyWaiter(first)
    expect PgStateError:
      conn.registerNotifyWaiter(second)
    check conn.notifyWaiter == first
    check not conn.unregisterNotifyWaiter(second)
    check conn.unregisterNotifyWaiter(first)
    check conn.notifyWaiter == nil

  test "a waiter's notification survives a queue overflow":
    # Regression: parking the waiter's notification at the head of the shared
    # queue made it the first thing the overflow drop discarded.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      conn.notifyMaxQueue = 2
      let fut1 = conn.waitNotification()
      doAssert not fut1.finished
      let waiter = conn.notifyWaiter
      conn.dispatchNotification(notifyMsg(1, "ch", "mine"))
      doAssert waiter.finished
      # Overflow the queue several times over. Whether the waiter resumed by now is
      # backend-dependent; either way its notification was never a queue slot.
      var maxPending = 0
      for i in 1 .. 5:
        conn.dispatchNotification(notifyMsg(2, "ch", "later" & $i))
        maxPending = max(maxPending, conn.notifyQueue.len + ord(conn.hasNotifyHandoff))
      var first: string
      try:
        first = (await fut1).payload
      except PgNotifyOverflowError:
        # Overflow is reported ahead of the notification, which stays queued.
        first = (await conn.waitNotification()).payload
      doAssert first == "mine", "the waiter's notification was dropped, got " & first
      # The cap bounds arrivals into the queue; the handoff is the waiter's, and
      # requeuing it may leave the queue one over until the next arrival trims.
      doAssert maxPending <= 3, "cap exceeded, pending peaked at " & $maxPending
      doAssert conn.notifyQueue.len <= 3

    waitFor t()

  when hasChronos:
    test "an abandoned waiter's handoff is reclaimed, not delivered twice":
      # The waiter is completed with its notification reserved and its frame never
      # resumes, since nothing yields between the dispatch and the next call. The
      # reserved notification must stay reachable to exactly one caller. Only
      # chronos defers the continuation; asyncdispatch has no such window.
      proc t() {.async.} =
        var conn = mockNotifyConn()
        let abandoned = conn.waitNotification()
        conn.dispatchNotification(notifyMsg(1, "ch", "reserved"))
        doAssert conn.hasNotifyHandoff
        doAssert conn.notifyQueue.len == 0

        doAssert (await conn.waitNotification()).payload == "reserved"
        doAssert not conn.hasNotifyHandoff
        doAssert conn.notifyQueue.len == 0
        # The abandoned frame resumes to find the registration gone and must
        # not hand out the same notification a second time.
        var secondDelivery = ""
        try:
          secondDelivery = (await abandoned).payload
        except PgStateError:
          discard
        doAssert secondDelivery == "", "delivered twice, got " & secondDelivery

      waitFor t()

  test "reclaiming a handoff keeps one drop-oldest policy at the cap":
    # `requeueHandoff` deliberately does not trim, so a reclaim inherits the
    # documented `notifyMaxQueue + 1` ceiling; the next arrival trims, oldest first.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      conn.notifyMaxQueue = 1
      let waiter = newFuture[void]("parkedWaiter")
      waiter.complete()
      conn.notifyWaiter = waiter
      conn.notifyHandoff = Notification(pid: 1, channel: "ch", payload: "reserved")
      conn.hasNotifyHandoff = true
      conn.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: "queued"))

      doAssert (await conn.waitNotification()).payload == "reserved"
      doAssert conn.notifyQueue.len == 1
      conn.dispatchNotification(notifyMsg(1, "ch", "next"))
      doAssert conn.notifyQueue.len == 1
      doAssert conn.notifyQueue[0].payload == "next"
      doAssert conn.notifyDropped == 1

    waitFor t()

  test "a finished waiter's handoff is served in order, not stranded":
    # Two regressions in one state: serving the queue before the concurrency guard
    # returned a later notification first, and guarding on the finished waiter
    # alone refused every later caller once its frame was abandoned.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      # The state `dispatchNotification` leaves behind between completing a
      # waiter and that waiter's frame resuming — or never resuming.
      let waiter = newFuture[void]("parkedWaiter")
      waiter.complete()
      conn.notifyWaiter = waiter
      conn.notifyHandoff = Notification(pid: 1, channel: "ch", payload: "first")
      conn.hasNotifyHandoff = true
      conn.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: "second"))

      # Reclaimed to the front of the queue, so delivery order is preserved.
      doAssert (await conn.waitNotification()).payload == "first"
      doAssert not conn.hasNotifyHandoff
      doAssert conn.notifyWaiter == nil
      doAssert (await conn.waitNotification()).payload == "second"
      doAssert conn.notifyQueue.len == 0

    waitFor t()

  test "a handed notification the waiter never consumed goes back to the queue":
    # The waiter is completed but unwinds on the overflow check, so its
    # notification must be queued for the next caller instead of dropped.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      let fut1 = conn.waitNotification()
      doAssert not fut1.finished
      conn.notifyDropped = 1 # makes the post-resume overflow check raise
      conn.dispatchNotification(notifyMsg(1, "ch", "p"))
      var raised = false
      try:
        discard await fut1
      except PgNotifyOverflowError:
        raised = true
      doAssert raised
      doAssert not conn.hasNotifyHandoff
      doAssert conn.notifyQueue.len == 1
      doAssert (await conn.waitNotification()).payload == "p"

    waitFor t()

  test "listen/unlisten failing on a live pump does not fail the parked waiter":
    # reconnectInPlace parks the pump in csConnecting, so listen() skips
    # stopListening and checkReady() raises — but the pump's waiter must survive.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      let fut = conn.waitNotification()
      doAssert not fut.finished
      conn.state = csConnecting # pump is mid-reconnectInPlace
      for call in ["listen", "unlisten"]:
        var raised = false
        try:
          if call == "listen":
            await conn.listen("ch2")
          else:
            await conn.unlisten("ch2")
        except PgStateError:
          raised = true
        doAssert raised, call & " must still reject a non-ready connection"
        doAssert not fut.finished,
          call & "() failing must not fail a waiter owned by a live pump"
      # The pump comes back and the waiter is still serviceable.
      conn.state = csListening
      conn.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: "p"))
      conn.notifyWaiter.complete()
      doAssert (await fut).payload == "p"

    waitFor t()

  test "stale waiter after clean stop reports Listener stopped":
    # A cleanly released waiter keeps notifyWaiter non-nil until its own task
    # resumes, and a caller in that window must not see a phantom concurrent use.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      let staleFut = newFuture[void]("stale")
      staleFut.fail(newException(PgStateError, "Listener stopped"))
      conn.notifyWaiter = staleFut
      conn.listenTask = nil # pump already gone after stopListening/close
      var raised = false
      try:
        discard await conn.waitNotification()
      except PgStateError as e:
        doAssert "Listener stopped" in e.msg
        raised = true
      doAssert raised

    waitFor t()

  test "stale waiter does not reject a re-listening connection":
    # If listen() restarts the pump while a failed waiter is still registered, the
    # connection is healthy, so a new caller must park rather than be turned away.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      let staleFut = newFuture[void]("stale")
      staleFut.fail(newException(PgStateError, "Listener stopped"))
      conn.notifyWaiter = staleFut
      # Fresh pump from a re-listen; mockNotifyConn's listenTask is unfinished.
      let fut = conn.waitNotification()
      doAssert not fut.finished
      doAssert conn.notifyWaiter != staleFut
      conn.notifyQueue.addLast(Notification(pid: 7, channel: "ch", payload: "p"))
      conn.notifyWaiter.complete()
      doAssert (await fut).payload == "p"
      doAssert conn.notifyWaiter == nil

    waitFor t()

  test "backlog stays drainable after a clean stop releases the waiter":
    # A failed waiter leaves notifyQueue unowned, so a caller draining in that
    # window must still get the buffered notifications.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      let staleFut = newFuture[void]("stale")
      staleFut.fail(newException(PgStateError, "Listener stopped"))
      conn.notifyWaiter = staleFut
      conn.listenTask = nil
      conn.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: "p1"))
      conn.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: "p2"))
      doAssert (await conn.waitNotification()).payload == "p1"
      doAssert (await conn.waitNotification()).payload == "p2"
      var raised = false
      try:
        discard await conn.waitNotification()
      except PgStateError as e:
        doAssert "Listener stopped" in e.msg
        raised = true
      doAssert raised

    waitFor t()

  test "stale waiter after transport closed reports Connection is closed":
    # Counterpart to the PgStateError stale case: with the transport gone, a fresh
    # wait must report PgConnectionError too so reconnect loops fire.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      conn.state = csClosed
      let staleFut = newFuture[void]("stale")
      staleFut.fail(newException(PgConnectionError, "Connection is closed"))
      conn.notifyWaiter = staleFut
      conn.listenTask = newFuture[void]("listenTask")
      var raised = false
      try:
        discard await conn.waitNotification()
      except PgConnectionError as e:
        doAssert "Connection is closed" in e.msg
        raised = true
      except CatchableError as e:
        echo "unexpected ", e.msg, " ", e.name
        doAssert false
      doAssert raised

    waitFor t()

  test "backlog not drainable after transport closed":
    # With the transport gone, checkListenAlive fires before the queue fast path,
    # so nothing is drained — the counterpart to the clean-stop case above.
    proc t() {.async.} =
      var conn = mockNotifyConn()
      conn.state = csClosed
      let staleFut = newFuture[void]("stale")
      staleFut.fail(newException(PgConnectionError, "Connection is closed"))
      conn.notifyWaiter = staleFut
      conn.listenTask = newFuture[void]("listenTask")
      conn.notifyQueue.addLast(Notification(pid: 1, channel: "ch", payload: "p1"))
      var raised = false
      try:
        discard await conn.waitNotification()
      except PgConnectionError as e:
        doAssert "Connection is closed" in e.msg
        raised = true
      doAssert raised
      doAssert conn.notifyQueue.len == 1
      doAssert conn.notifyQueue.peekFirst.payload == "p1"

    waitFor t()

suite "failNotifyWaiter state branching":
  test "csClosed fails waiter with PgConnectionError":
    var conn = PgConnection(
      state: csClosed,
      notifyQueue: initDeque[Notification](),
      notifyWaiter: newFuture[void]("w"),
      listenError: nil,
    )
    let w = conn.notifyWaiter
    conn.failNotifyWaiter()
    check w.failed
    var msg = ""
    var isConnErr = false
    try:
      waitFor w
    except PgConnectionError as e:
      isConnErr = true
      msg = e.msg
    except CatchableError:
      discard
    check isConnErr
    check "Connection is closed" in msg
    # second call is idempotent (already failed)
    conn.failNotifyWaiter()
    check w.failed

  test "non-closed fails waiter with PgStateError":
    var conn = PgConnection(
      state: csReady,
      notifyQueue: initDeque[Notification](),
      notifyWaiter: newFuture[void]("w"),
      listenError: nil,
    )
    let w = conn.notifyWaiter
    conn.failNotifyWaiter()
    check w.failed
    var isStateErr = false
    try:
      waitFor w
    except PgStateError as e:
      isStateErr = true
      check "Listener stopped" in e.msg
    except CatchableError:
      discard
    check isStateErr
    # csListening also yields PgStateError (clean stop)
    var conn2 = PgConnection(
      state: csListening,
      notifyQueue: initDeque[Notification](),
      notifyWaiter: newFuture[void]("w2"),
      listenError: nil,
    )
    let w2 = conn2.notifyWaiter
    conn2.failNotifyWaiter()
    check w2.failed
    var isStateErr2 = false
    try:
      waitFor w2
    except PgStateError:
      isStateErr2 = true
    except CatchableError:
      discard
    check isStateErr2

  test "closedByUser fails waiter with PgStateError, not PgConnectionError":
    # A deliberate close() must stay out of `except PgConnectionError` reconnect
    # loops even though the connection is already csClosed.
    var conn = PgConnection(
      state: csClosed,
      closedByUser: true,
      notifyQueue: initDeque[Notification](),
      notifyWaiter: newFuture[void]("w"),
      listenError: nil,
    )
    let w = conn.notifyWaiter
    conn.failNotifyWaiter()
    check w.failed
    var isStateErr = false
    var isConnErr = false
    try:
      waitFor w
    except PgStateError as e:
      isStateErr = true
      check "Connection closed by the application" in e.msg
    except PgConnectionError:
      isConnErr = true
    except CatchableError:
      discard
    check isStateErr
    check not isConnErr

  test "closedByUser outranks an explicit error passed to failNotifyWaiter":
    # `notifyListenDeath` always passes a fresh `PgListenError`; honouring it when
    # the pump dies during `close()` would revive the reconnect loops.
    var conn = PgConnection(
      state: csClosed,
      closedByUser: true,
      notifyQueue: initDeque[Notification](),
      notifyWaiter: newFuture[void]("w"),
      listenError: nil,
    )
    let w = conn.notifyWaiter
    conn.failNotifyWaiter(
      (ref PgListenError)(msg: "listen pump died", reconnectionAttempted: true)
    )
    check w.failed
    var isStateErr = false
    var isConnErr = false
    try:
      waitFor w
    except PgStateError as e:
      isStateErr = true
      check "Connection closed by the application" in e.msg
    except PgConnectionError:
      isConnErr = true
    except CatchableError:
      discard
    check isStateErr
    check not isConnErr

  test "waitNotification after close keeps reporting PgStateError":
    # The parked-waiter relabel alone is not enough: a caller that was between
    # iterations when close() ran asks again, and must not be told to reconnect.
    proc t() {.async.} =
      var conn = PgConnection(
        state: csClosed,
        closedByUser: true,
        notifyQueue: initDeque[Notification](),
        notifyDropped: 0,
        notifyWaiter: nil,
        listenError: nil,
      )
      var isStateErr = false
      var isConnErr = false
      try:
        discard await conn.waitNotification()
      except PgStateError as e:
        isStateErr = true
        doAssert "Connection closed by the application" in e.msg
      except PgConnectionError:
        isConnErr = true
      except CatchableError:
        discard
      doAssert isStateErr
      doAssert not isConnErr

    waitFor t()

  test "explicit err overrides the state mapping":
    # `notifyListenDeath` hands the waiter a fresh PgListenError this way.
    var conn = PgConnection(
      state: csClosed,
      notifyQueue: initDeque[Notification](),
      notifyWaiter: newFuture[void]("w"),
      listenError: nil,
    )
    let w = conn.notifyWaiter
    conn.failNotifyWaiter(
      (ref PgListenError)(msg: "pump died", reconnectionAttempted: true)
    )
    check w.failed
    var isListenErr = false
    try:
      waitFor w
    except PgListenError as e:
      isListenErr = true
      check e.reconnectionAttempted
      check "pump died" in e.msg
    except CatchableError:
      discard
    check isListenErr

  test "nil waiter does not raise":
    var conn = PgConnection(state: csClosed, notifyWaiter: nil)
    conn.failNotifyWaiter()
    check conn.notifyWaiter == nil

  test "already completed waiter is not failed":
    var conn = PgConnection(state: csClosed, notifyWaiter: newFuture[void]("w"))
    let w = conn.notifyWaiter
    w.complete()
    check w.finished and not w.failed
    conn.failNotifyWaiter()
    check w.finished and not w.failed
    check not w.failed

  test "already failed waiter is not failed again":
    var conn = PgConnection(state: csReady, notifyWaiter: newFuture[void]("w"))
    let w = conn.notifyWaiter
    w.fail(newException(PgStateError, "already"))
    check w.failed
    conn.state = csClosed
    conn.failNotifyWaiter()
    var msg = ""
    try:
      waitFor w
    except PgStateError as e:
      msg = e.msg
    except CatchableError:
      discard
    # original failure must survive, not overwritten with PgConnectionError
    check "already" in msg

suite "checkReady during the close window":
  ## Regression: `checkReady` returned early on `csReady` and so never reached
  ## `checkNotClosed`. `close()` sets `closedByUser` before its first suspension
  ## while the state is still `csReady`, so for the whole close window a query
  ## was admitted, interleaved with Terminate on the wire and failed as a raw
  ## transport error — feeding the very reconnect loop the flag keeps it out of.

  test "closedByUser is rejected while the state is still csReady":
    var conn = PgConnection(state: csReady, closedByUser: true)
    var isStateErr = false
    var msg = ""
    try:
      conn.checkReady()
    except PgStateError as e:
      isStateErr = true
      msg = e.msg
    except CatchableError:
      discard
    check isStateErr
    check msg == closedByUserMsg

  test "a connection the application did not close still passes":
    var conn = PgConnection(state: csReady)
    var passed = false
    try:
      conn.checkReady()
      passed = true
    except CatchableError:
      discard
    check passed

suite "transport failures fold into the PgError contract":
  ## Backend transport exceptions (chronos `AsyncStreamError`, asyncdispatch
  ## `OSError`/`SslError`) are not under `PgError`, so every read/write path
  ## routes its failure through `raiseTransportFailure`.
  proc foldingConn(closedByUser: bool): PgConnection =
    result = PgConnection(state: csClosed, config: ConnConfig())
    result.closedByUser = closedByUser

  test "a raw backend error becomes PgConnectionError with the original parent":
    let conn = foldingConn(false)
    let raw = newException(OSError, "connection reset by peer")
    var caught: ref PgConnectionError
    try:
      conn.raiseTransportFailure("fillRecvBuf", raw)
    except PgConnectionError as e:
      caught = e
    check caught != nil
    check "fillRecvBuf" in caught.msg
    check "connection reset by peer" in caught.msg
    check caught.parent == raw

  test "an error already on contract is re-raised unchanged":
    let conn = foldingConn(false)
    let onContract = newException(PgProtocolError, "desynchronised")
    var caught: ref CatchableError
    try:
      conn.raiseTransportFailure("nextMessage", onContract)
    except CatchableError as e:
      caught = e
    check caught == onContract

  test "closedByUser reports PgStateError, not a connection failure":
    let conn = foldingConn(true)
    let raw = newException(OSError, "broken pipe")
    var isState = false
    var isConnFailure = true
    try:
      conn.raiseTransportFailure("sendMsg", raw)
    except CatchableError as e:
      isState = e of PgStateError
      isConnFailure = e of PgConnectionError
    check isState
    check not isConnFailure

suite "What a send leaves the backend owing":
  test "one sync point per simple Query and per Sync, none for the rest":
    check outstandingReplies(encodeQuery("SELECT 1")) == (1, false)
    check outstandingReplies(encodeSync()) == (1, false)
    check outstandingReplies(encodeTerminate()) == (0, false)
    check outstandingReplies(@[]) == (0, false)

  test "a per-op Sync batch owes one reply per op":
    ## The reason this is a count and not a flag: the first `ReadyForQuery`
    ## coming back leaves the other two ops' replies still on the wire.
    var buf: seq[byte]
    for i in 0 .. 2:
      buf.addParse("", "SELECT " & $i)
      buf.addBind("", "", [], [])
      buf.addExecute("")
      buf.addSync()
    check outstandingReplies(buf) == (3, false)

  test "a single-Sync batch owes one":
    var buf: seq[byte]
    buf.addClose(dkStatement, "_sc_1")
    buf.addParse("_sc_2", "SELECT 1")
    buf.addBind("", "_sc_2", [], [])
    buf.addExecute("")
    buf.addSync()
    check outstandingReplies(buf) == (1, false)

  test "a batch that stops at Flush owes replies with nothing to end them":
    ## The shape every cursor round trip writes: the server answers, but no
    ## `ReadyForQuery` follows, so the stream stays off a boundary until a
    ## later Sync.
    var buf: seq[byte]
    buf.addParse("", "SELECT 1")
    buf.addBind("_cursor_1", "", [], [])
    buf.addDescribe(dkPortal, "_cursor_1")
    buf.addExecute("_cursor_1", 5)
    buf.addFlush()
    check outstandingReplies(buf) == (0, true)

  test "requests written past the last Sync stay unsynchronised":
    var buf: seq[byte]
    buf.addParse("", "SELECT 1")
    buf.addSync()
    buf.addExecute("_cursor_1", 5)
    buf.addFlush()
    check outstandingReplies(buf) == (1, true)

  test "a fast-path FunctionCall is a sync point of its own":
    ## Nothing here writes one, but the walk accepts the tag, and the backend
    ## answers it with a `ReadyForQuery` like any other round trip.
    check outstandingReplies(@[byte('F'), 0, 0, 0, 4]) == (1, false)

  test "an authentication reply and a COPY payload end with their exchange":
    ## Neither opens a round trip of its own: the password messages answer an
    ## authentication the backend asked for, and CopyData/CopyDone are the
    ## payload of a COPY the preceding `Query` opened. Counting them as
    ## unsynchronised would leave every COPY and every replication stream
    ## looking desynchronised for the rest of the connection's life.
    var buf = encodeQuery("COPY t FROM STDIN")
    encodeCopyData(buf, [byte('x')])
    buf.add(@[byte('c'), 0, 0, 0, 4])
    check outstandingReplies(buf) == (1, false)

  test "framing it cannot walk counts as one reply":
    ## The startup packet is untagged and its authentication exchange ends in
    ## exactly one `ReadyForQuery`, which closes everything it sent; a build
    ## truncated from the first byte is counted the same way.
    check outstandingReplies(encodeStartup("u", "d", @[])) == (1, false)
    check outstandingReplies(@[byte('S'), 0, 0]) == (1, false)
    var truncated = encodeQuery("SELECT 1")
    truncated.setLen(truncated.len - 1)
    check outstandingReplies(truncated) == (1, false)

  test "framing that stops part-way is charged the most its tail could owe":
    ## What could not be read follows a sync point that has been read, so no
    ## reply already owed ends it — and it may hold sync points of its own, so
    ## it is charged the most it could: one per five bytes, the smallest a
    ## frontend message can be. Overcounting only retires a connection, while
    ## undercounting leaves a reply on the wire for the next borrower.
    var buf = encodeSync()
    buf.add(@[byte('P'), 0, 0])
    check outstandingReplies(buf) == (2, true)

    ## A longer tail could hide more sync points, and is charged for them.
    var wide = encodeSync()
    wide.add(@[byte('P')])
    wide.add(newSeq[byte](19))
    check outstandingReplies(wide) == (5, true)

suite "Connection-level send-buffer builders equal the buffer-level builders":
  ## The `conn.addX` overloads must forward every argument to the buffer-level
  ## builders: a dropped default or a swapped overload would only surface on a
  ## live connection. Each test builds the same bytes both ways and compares.
  proc mockConn(): PgConnection =
    PgConnection(
      recvBuf: @[],
      recvBufStart: 0,
      state: csReady,
      txStatus: tsIdle,
      serverParams: initTable[string, string](),
      createdAt: Moment.now(),
    )

  test "addParse/addBind/addDescribe/addExecute/addClose/addSync/addFlush forward":
    var buf: seq[byte]
    buf.addParse("s1", "SELECT $1, $2", [OidInt4, OidText])
    buf.addBind("", "s1", [1'i16, 0'i16], [some(@[1'u8]), none(seq[byte])], [1'i16])
    buf.addDescribe(dkStatement, "s1")
    buf.addExecute("", 5)
    buf.addClose(dkPortal, "")
    buf.addSync()
    buf.addFlush()

    var conn = mockConn()
    conn.addParse("s1", "SELECT $1, $2", [OidInt4, OidText])
    conn.addBind("", "s1", [1'i16, 0'i16], [some(@[1'u8]), none(seq[byte])], [1'i16])
    conn.addDescribe(dkStatement, "s1")
    conn.addExecute("", 5)
    conn.addClose(dkPortal, "")
    conn.addSync()
    conn.addFlush()
    check conn.sendBuf == buf

  test "the PgParam overloads forward OIDs, formats, and values":
    let params = [
      PgParam(oid: OidInt4, format: 1, value: some(@[0'u8, 0, 0, 7])),
      PgParam(oid: OidText, format: 0, value: none(seq[byte])),
    ]
    var buf: seq[byte]
    buf.addParse("s2", "SELECT $1, $2", params)
    buf.addBind("", "s2", params, [1'i16])

    var conn = mockConn()
    conn.addParse("s2", "SELECT $1, $2", params)
    conn.addBind("", "s2", params, [1'i16])
    check conn.sendBuf == buf

  test "addBindRaw forwards bytes, ranges, and formats":
    let data = @[1'u8, 2, 3, 4]
    let ranges = @[(off: int32(0), len: int32(2)), (off: int32(2), len: int32(2))]
    var buf: seq[byte]
    buf.addBindRaw("", "s3", [1'i16, 1'i16], data, ranges, [])

    var conn = mockConn()
    conn.addBindRaw("", "s3", [1'i16, 1'i16], data, ranges, [])
    check conn.sendBuf == buf

  test "addParseDirect/addBindDirect forward the argument list":
    var buf: seq[byte]
    buf.addParseDirect("myStmt", "SELECT $1, $2", 1'i32, "x")
    buf.addBindDirect("p", "myStmt", @[0'i16], 1'i32, "abc")

    var conn = mockConn()
    conn.addParseDirect("myStmt", "SELECT $1, $2", 1'i32, "x")
    conn.addBindDirect("p", "myStmt", @[0'i16], 1'i32, "abc")
    check conn.sendBuf == buf

suite "Retiring a connection on the replies it still owes":
  proc pipelinedConn(pending: int, unsynced = false): PgConnection =
    PgConnection(
      state: csBusy,
      pendingSyncs: pending,
      unsyncedWrite: unsynced,
      notifyQueue: initDeque[Notification](),
      config: ConnConfig(),
    )

  const readyForQuery = @[byte('Z'), 0, 0, 0, 5, byte('I')]

  test "the first ReadyForQuery of a batch does not release the rest":
    ## A per-op Sync pipeline is `csBusy` for the whole run, so the reply that
    ## comes back for op #1 must not make abandoning op #2 look safe: its
    ## Parse/Bind replies are still on the wire for the next borrower to read
    ## as its own.
    let conn = pipelinedConn(2)
    conn.recvBuf = readyForQuery
    let msg = conn.nextMessage()
    check msg.isSome
    check msg.get.kind == bmkReadyForQuery
    check conn.pendingSyncs == 1
    check not conn.wireSettled
    conn.invalidateOnCancel(releaseTransport = false)
    check conn.state == csClosed

  test "the last ReadyForQuery hands the connection back":
    let conn = pipelinedConn(1)
    conn.recvBuf = readyForQuery
    discard conn.nextMessage()
    check conn.wireSettled
    conn.invalidateOnCancel(releaseTransport = false)
    check conn.state == csReady

  test "a settled wire only goes back when the timeout unwound its operation":
    ## `wait` on asyncdispatch leaves the timed-out operation running against
    ## the socket, still reading into the shared buffer, so the wire being
    ## parked on a boundary says nothing about what the next borrower would
    ## read. Chronos unwinds the operation, so there the settled wire holds.
    let conn = pipelinedConn(1)
    conn.recvBuf = readyForQuery
    discard conn.nextMessage()
    check conn.wireSettled
    expect PgTimeoutError:
      conn.invalidateOnTimeout("timed out")
    when hasAsyncDispatch:
      check conn.state == csClosed
    else:
      check conn.state == csReady

  test "a Flush-terminated round trip is not settled by its replies":
    ## An open cursor has no ReadyForQuery coming; only the Sync its `close`
    ## sends puts the stream back on a boundary.
    let conn = pipelinedConn(0, unsynced = true)
    check not conn.wireSettled
    conn.invalidateOnCancel(releaseTransport = false)
    check conn.state == csClosed

  test "a Sync's reply does not settle a batch written after it":
    ## The reply comes back for the sync point that preceded the cursor's
    ## Flush batch, so it cannot have ended that batch's replies. Clearing the
    ## flag here would hand the next borrower a `csReady` connection with
    ## someone else's DataRows still in the stream.
    let conn = pipelinedConn(1, unsynced = true)
    conn.recvBuf = readyForQuery
    discard conn.nextMessage()
    check conn.pendingSyncs == 0
    check not conn.wireSettled
    conn.invalidateOnCancel(releaseTransport = false)
    check conn.state == csClosed

  test "a reset forgets what the previous backend owed":
    ## A round trip that dies after its write leaves replies booked against a
    ## backend that is about to be replaced. Carried onto the new one they
    ## would dial a CancelRequest at an unrelated PID and retire a healthy
    ## connection.
    let conn = pipelinedConn(2, unsynced = true)
    conn.recvBuf = readyForQuery
    conn.addSync()
    conn.resetWireState()
    check conn.wireSettled
    check conn.recvBuf.len == 0
    check conn.recvBufStart == 0
    check conn.sendBuf.len == 0

when defined(pgStateChecks):
  suite "What a connection promises the borrower that finds it csReady":
    proc readyConn(): PgConnection =
      PgConnection(
        state: csReady, notifyQueue: initDeque[Notification](), config: ConnConfig()
      )

    test "a reply still owed cannot be handed to the next borrower":
      ## `csReady` is the one state that says nobody owns the wire, so the next
      ## borrower writes to it without asking. Starting an operation with a
      ## reply outstanding is what leaves that borrower reading someone else's
      ## rows.
      let conn = readyConn()
      conn.pendingSyncs = 1
      expect AssertionDefect:
        conn.checkReady()

    test "replies written past the last sync point are not settled either":
      ## A `Flush`-terminated batch has replies in flight with nothing on the
      ## wire to end them, so the count reaching zero is only half the question.
      let conn = readyConn()
      conn.unsyncedWrite = true
      expect AssertionDefect:
        conn.checkReady()

    test "a settled wire starts an operation":
      let conn = readyConn()
      conn.checkReady()
      check conn.wireSettled

    test "handing the connection back is not itself the promise":
      ## The check belongs to the borrower, not to the frame that let go: a
      ## frame may leave the wire in a shape it is about to clean up itself,
      ## and only what survives to the next borrower promises anyone anything.
      let conn = readyConn()
      conn.state = csBusy
      conn.unsyncedWrite = true
      conn.markReady()
      check conn.state == csReady

    test "a state with an owner still in scope promises nothing":
      ## Only `csReady` is checked, and a non-ready connection is rejected for
      ## being in use before the wire is ever asked about.
      let conn = readyConn()
      conn.state = csBusy
      conn.pendingSyncs = 1
      expect PgStateError:
        conn.checkReady()

    test "an aborted build's staged Closes do not stop the next operation":
      ## A build that stages its queued `Close` messages and then fails leaves
      ## them staged. They are still owed, and the next build stages them again,
      ## so this is not something the next borrower has to find cleaned up.
      let conn = readyConn()
      conn.stagedStmtCloses = @["_sc_1"]
      conn.checkReady()
      check conn.stagedStmtCloses == @["_sc_1"]

suite "buildResultFormats":
  test "marks binary-safe OIDs as format 1 and others as 0":
    let fields = @[
      FieldDescription(name: "i", typeOid: OidInt4, formatCode: 0),
      FieldDescription(name: "t", typeOid: OidText, formatCode: 0),
      FieldDescription(name: "b", typeOid: OidBool, formatCode: 0),
      FieldDescription(name: "u", typeOid: 999999'i32, formatCode: 0),
    ]
    let fmts = buildResultFormats(fields)
    check fmts == @[1'i16, 1'i16, 1'i16, 0'i16]
    check isBinarySafeOid(OidInt4)
    check isBinarySafeOid(OidText)
    check isBinarySafeOid(OidBool)
    check not isBinarySafeOid(-1)
    check not isBinarySafeOid(999999'i32)

  test "empty fields yields empty formats":
    check buildResultFormats(@[]).len == 0

suite "patchMsgLenAtomic":
  test "patches length and leaves a valid frontend frame":
    var buf: seq[byte]
    let start = buf.len
    buf.add(byte('Q'))
    buf.addInt32(0) # placeholder length
    buf.add(@[byte('S'), byte('E'), byte('L'), 0'u8])
    buf.patchMsgLenAtomic(start)
    check buf[0] == byte('Q')
    check fromBE32(buf, 1) == int32(buf.len - 1)

  test "out-of-range msgStart truncates back to msgStart before raising":
    var buf = @[1'u8, 2, 3, 4, 5]
    expect PgProtocolError:
      buf.patchMsgLenAtomic(3) # 3+4 >= 5
    check buf == @[1'u8, 2, 3]

  test "negative msgStart raises without truncating":
    var buf = @[1'u8, 2, 3, 4, 5]
    expect PgProtocolError:
      buf.patchMsgLenAtomic(-1)
    check buf == @[1'u8, 2, 3, 4, 5]
