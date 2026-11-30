## Unit tests for `pg_types/copy_out_rows`: splitting a binary COPY stream into
## rows behind `copyOutRows`. PG-less.

import std/[unittest, options, strutils, times]

import ../async_postgres/[pg_errors, pg_protocol, pg_types]
import ../async_postgres/pg_types/copy_out_rows

type Item = object
  id: int32
  name: Option[string]

type Picky = distinct string

proc get(row: Row, col: int, T: typedesc[Picky]): Picky =
  raise newException(ValueError, "picky")

proc fields(): seq[FieldDescription] =
  @[
    FieldDescription(name: "id", typeOid: OidInt4, formatCode: 1),
    FieldDescription(name: "name", typeOid: OidText, formatCode: 1),
  ]

proc header(): seq[byte] =
  @pgCopyBinaryHeader

proc row(id: int32, name: Option[string]): seq[byte] =
  result.addInt16(2)
  result.addInt32(4)
  result.addInt32(id)
  if name.isSome:
    result.addInt32(int32(name.get.len))
    result.add(name.get.toBytes())
  else:
    result.addInt32(-1)

proc trailer(): seq[byte] =
  @pgCopyBinaryTrailer

proc readAll(r: CopyOutRowsReader, chunks: seq[seq[byte]]): seq[Item] =
  var cols: seq[int]
  r.resolveCopyColumns(Item, cols)
  for c in chunks:
    r.feed(c)
    while r.next():
      result.add(r.decodeCopyRow(Item, cols))

suite "copy_out_rows: reader":
  test "a header, rows and the trailer, one per chunk":
    let r = newCopyOutRowsReader(fields())
    let got =
      r.readAll(@[header() & row(1, some("a")), row(2, none(string)), trailer()])
    check got == @[Item(id: 1, name: some("a")), Item(id: 2, name: none(string))]
    check r.finished
    check r.rows == 2

  test "chunks split anywhere, one byte at a time":
    let stream =
      header() & row(1, some("abc")) & row(2, some("")) & row(3, none(string)) &
      trailer()
    var chunks: seq[seq[byte]]
    for b in stream:
      chunks.add(@[b])
    let r = newCopyOutRowsReader(fields())
    let got = r.readAll(chunks)
    check got.len == 3
    check got[1].name == some("")
    check got[2].name.isNone
    check r.finished

  test "a header extension is skipped":
    var h = header()
    h[^1] = 3
    h.add([1'u8, 2, 3])
    let r = newCopyOutRowsReader(fields())
    check r.readAll(@[h, row(7, some("x")), trailer()]) ==
      @[Item(id: 7, name: some("x"))]

  test "no rows is the header and the trailer":
    let r = newCopyOutRowsReader(fields())
    check r.readAll(@[header() & trailer()]).len == 0
    check r.finished

  test "the stream is not finished without its trailer":
    let r = newCopyOutRowsReader(fields())
    discard r.readAll(@[header() & row(1, some("a"))])
    check not r.finished

  test "text COPY output lacks the signature":
    let r = newCopyOutRowsReader(fields())
    expect PgProtocolError:
      discard r.readAll(@["1\ta\n1234567890123456789".toBytes()])

  test "the OID flag is refused":
    var h = header()
    h[11] = 0
    h[12] = 1 # bit 16
    let r = newCopyOutRowsReader(fields())
    expect PgProtocolError:
      discard r.readAll(@[h])

  test "a row of another width is refused":
    var bad: seq[byte]
    bad.addInt16(1)
    bad.addInt32(-1)
    let r = newCopyOutRowsReader(fields())
    expect PgProtocolError:
      discard r.readAll(@[header() & bad])

  test "a negative length other than -1 is refused":
    var bad: seq[byte]
    bad.addInt16(2)
    bad.addInt32(-2)
    let r = newCopyOutRowsReader(fields())
    expect PgProtocolError:
      discard r.readAll(@[header() & bad])

  test "data after the trailer is refused, in its chunk or a later one":
    let r1 = newCopyOutRowsReader(fields())
    expect PgProtocolError:
      discard r1.readAll(@[header() & trailer() & @[0'u8]])
    let r2 = newCopyOutRowsReader(fields())
    expect PgProtocolError:
      discard r2.readAll(@[header() & trailer(), @[0'u8]])

  test "a field without a column fails before any row":
    type Other = object
      missing: int32

    let r = newCopyOutRowsReader(fields())
    var cols: seq[int]
    expect PgTypeError:
      r.resolveCopyColumns(Other, cols)

  test "a value that cannot be read names the row and the field":
    var bad: seq[byte]
    bad.addInt16(2)
    bad.addInt32(4)
    bad.addInt32(1)
    bad.addInt32(-1)
    type Strict = object
      id: int32
      name: string

    let r = newCopyOutRowsReader(fields())
    var cols: seq[int]
    r.resolveCopyColumns(Strict, cols)
    r.feed(header() & row(1, some("a")) & bad)
    check r.next()
    discard r.decodeCopyRow(Strict, cols)
    check r.next()
    try:
      discard r.decodeCopyRow(Strict, cols)
      check false
    except PgTypeError as e:
      check e.msg.startsWith("row 1: Strict.name: ")

  test "an error from a user get names the row":
    type WithPicky = object
      id: int32
      name: Picky

    let r = newCopyOutRowsReader(fields())
    var cols: seq[int]
    r.resolveCopyColumns(WithPicky, cols)
    r.feed(header() & row(1, some("a")))
    check r.next()
    try:
      discard r.decodeCopyRow(WithPicky, cols)
      check false
    except ValueError as e:
      check e.msg.startsWith("row 0: ")

suite "copy_out_rows: column types":
  proc reader(oids: openArray[int32]): CopyOutRowsReader =
    var fs: seq[FieldDescription]
    for i, o in oids:
      fs.add(FieldDescription(name: "c" & $i, typeOid: o, formatCode: 1))
    newCopyOutRowsReader(fs)

  proc typeError[T](oids: openArray[int32], _: typedesc[T]): string =
    let r = reader(oids)
    var cols: seq[int]
    r.resolveCopyColumns(T, cols)
    try:
      r.checkColumnTypes(T, cols)
    except PgTypeError as e:
      return e.msg

  test "a scalar field over a type its accessor reads passes":
    type Ok = object
      c0: int64
      c1: Option[float64]
      c2: DateTime
      c3: string

    check typeError([OidInt4, OidFloat4, OidDate, OidUuid], Ok) == ""
    check typeError([OidInt2], (int32,)) == ""

  test "a scalar field over another type fails, named":
    type Narrow = object
      c0: int32
      c1: string

    let err = typeError([OidInt8, OidText], Narrow)
    check err.startsWith("Narrow.c0: column \"c0\" has type OID 20")
    check "23 or 21" in err
    check typeError([OidInt4], (DateTime,)).len > 0
    check typeError([OidText], (Option[bool],)).len > 0

  test "a distinct type follows its base":
    type Id = distinct int16
    check typeError([OidInt4], (Id,)).len > 0
    check typeError([OidInt2], (Id,)) == ""
