## The binary COPY reader behind ``copyOutRows``: splits a ``COPY ... TO
## STDOUT (FORMAT binary)`` stream into rows that ``to`` reads.
##
## Internal module: not part of the public API.

import std/[json, options, times, typetraits]

import ../[pg_bytes, pg_errors, pg_protocol]
import core, accessors, user_types, row_mapping

type CopyOutRowsReader* = ref object
  ## Rows of a binary COPY stream as its chunks arrive. CopyData need not
  ## align with rows, so a partial row waits for the next chunk.
  data: RowData ## buf holds the unread bytes; one row's cells at a time.
  pos: int ## Start of the unread bytes in ``data.buf``.
  headerDone, finished: bool
  rows: int ## Rows read so far.

const
  copySignature = "PGCOPY\n\xFF\r\n\0"
  copyHeaderLen = copySignature.len + 8 ## signature, flags, extension length

proc newCopyOutRowsReader*(fields: seq[FieldDescription]): CopyOutRowsReader =
  ## A reader for rows of ``fields``, as a Describe of the query reports them.
  let n = fields.len
  var oids = newSeq[int32](n)
  for i, f in fields:
    oids[i] = f.typeOid
  var formats = newSeq[int16](n)
  for f in formats.mitems:
    f = 1
  let data = newRowData(int16(n), formats, oids)
  data.fields = fields
  for f in data.fields.mitems:
    f.formatCode = 1
  data.cellIndex = newSeq[int32](n * 2)
  CopyOutRowsReader(data: data)

func data*(r: CopyOutRowsReader): RowData =
  ## The column metadata, and the current row's cells.
  r.data

func finished*(r: CopyOutRowsReader): bool =
  ## Whether the trailer has been read.
  r.finished

func rows*(r: CopyOutRowsReader): int =
  ## Rows read so far.
  r.rows

proc malformed(what: string): ref PgProtocolError =
  newException(PgProtocolError, "binary COPY OUT: " & what)

proc feed*(r: CopyOutRowsReader, chunk: sink seq[byte]) =
  ## Add a CopyData payload. Raises ``PgProtocolError`` for data past the
  ## trailer.
  if chunk.len == 0:
    return
  if r.finished:
    raise malformed("data after the trailer")
  let buf = addr r.data.buf
  if r.pos == buf[].len:
    buf[] = move chunk
    r.pos = 0
  else:
    if r.pos > 0:
      let rest = buf[].len - r.pos
      moveMem(addr buf[][0], addr buf[][r.pos], rest)
      buf[].setLen(rest)
      r.pos = 0
    buf[].add(chunk)

proc readHeader(r: CopyOutRowsReader): bool =
  let buf = addr r.data.buf
  let avail = buf[].len - r.pos
  if avail < copyHeaderLen:
    return false
  for i, c in copySignature:
    if buf[][r.pos + i] != byte(c):
      raise malformed("missing the PGCOPY signature")
  let flags = cast[uint32](fromBE32(buf[], r.pos + copySignature.len))
  # Bits 16-31 are critical: 16 means OIDs in each row, the rest are unknown.
  if (flags and 0xFFFF0000'u32) != 0:
    raise malformed("unsupported header flags " & $flags)
  let extLen = fromBE32(buf[], r.pos + copySignature.len + 4)
  if extLen < 0:
    raise malformed("negative header extension length")
  if avail - copyHeaderLen < int(extLen):
    return false
  r.pos += copyHeaderLen + int(extLen)
  r.headerDone = true
  true

proc next*(r: CopyOutRowsReader): bool =
  ## Read the next row into ``data``'s cells; false once the trailer is read
  ## or the rest of the row has not arrived. Raises ``PgProtocolError`` for a
  ## malformed stream.
  if r.finished or (not r.headerDone and not r.readHeader()):
    return false
  let buf = addr r.data.buf
  let total = buf[].len
  var p = r.pos
  if total - p < 2:
    return false
  let count = fromBE16(buf[], p)
  p += 2
  if count == -1:
    r.pos = p
    r.finished = true
    if p < total:
      raise malformed("data after the trailer")
    return false
  let numCols = int(r.data.numCols)
  if int(count) != numCols:
    raise malformed(
      "row " & $r.rows & " has " & $count & " fields, the query " & $numCols & " columns"
    )
  for i in 0 ..< numCols:
    if total - p < 4:
      return false
    let n = fromBE32(buf[], p)
    p += 4
    if n < -1:
      raise malformed("row " & $r.rows & " field " & $i & " has length " & $n)
    if n > 0 and total - p < int(n):
      return false
    if p + max(int(n), 0) > int(int32.high):
      raise malformed("row " & $r.rows & " lies past 2 GiB of buffered data")
    r.data.cellIndex[i * 2] = int32(p)
    r.data.cellIndex[i * 2 + 1] = n
    if n > 0:
      p += int(n)
  r.pos = p
  inc r.rows
  true

proc resolveCopyColumns*[T](r: CopyOutRowsReader, _: typedesc[T], cols: var seq[int]) =
  ## Match ``T``'s fields to the columns before the COPY, as ``to`` would.
  resolveRowColumns(r.data, T, cols)

proc decodeCopyRow*[T](r: CopyOutRowsReader, _: typedesc[T], cols: var seq[int]): T =
  ## The row ``next`` read, as ``T``. An error, a user ``get``'s too, names
  ## the row.
  try:
    result = mapRow(initRow(r.data, 0), T, cols)
  except CatchableError as e:
    e.msg = "row " & $(r.rows - 1) & ": " & e.msg
    raise e

proc readsString[F](_: typedesc[F]): bool =
  ## Whether ``to`` reads a field of type ``F`` with ``getStr``, which copies
  ## a binary payload it does not know as is. Follows ``decodeValue``.
  mixin get
  when F is Option:
    readsString(typeof(default(F).get))
  elif F is string:
    true
  elif compiles(get(default(Row), 0, F)):
    false
  elif F is distinct:
    readsString(distinctBaseOnce(F))
  else:
    false

template eachColumnFieldImpl(
    T: typedesc, cols: seq[int], named: static bool, body: untyped
) =
  ## ``body`` per field of ``T`` that reads a column, with ``F`` its type,
  ## ``col`` its column and, when ``named``, ``field`` its name; ``cols`` from
  ## ``resolveCopyColumns``.
  when T is tuple and not isNamedTuple(T):
    var probe: T
    var i = 0
    for v in probe.fields:
      block:
        type F {.inject.} = typeof(v)
        when named:
          let field {.inject.} = ""
        let col {.inject.} = i
        body
      inc i
  else:
    when T is ref:
      var probe = new(T)
      template obj(): untyped =
        probe[]

    else:
      var probe: T
      template obj(): untyped =
        probe

    var i = 0
    for fieldName, v in obj().fieldPairs:
      if cols[i] >= 0:
        type F {.inject.} = typeof(v)
        when named:
          let field {.inject.} = fieldName
        let col {.inject.} = cols[i]
        body
      inc i

template eachColumnField(T: typedesc, cols: seq[int], body: untyped) =
  eachColumnFieldImpl(T, cols, false, body)

template eachNamedColumnField(T: typedesc, cols: seq[int], body: untyped) =
  # Declares ``field`` only for bodies that use it.
  eachColumnFieldImpl(T, cols, true, body)

proc stringColumns*[T](r: CopyOutRowsReader, _: typedesc[T], cols: seq[int]): seq[int] =
  ## The columns ``T`` reads with ``getStr``; ``cols`` from
  ## ``resolveCopyColumns``.
  eachColumnField(T, cols):
    if readsString(F):
      result.add(col)

proc readOids[F](_: typedesc[F]): seq[int32] =
  ## The column types the accessor ``to`` uses for ``F`` accepts in binary,
  ## or empty when not known here (a user ``get``, arrays, ranges): such a
  ## mismatch surfaces in the first row. Follows ``decodeValue``.
  mixin get
  when F is Option:
    readOids(typeof(default(F).get))
  elif F is int16:
    @[OidInt2]
  elif F is int32:
    @[OidInt4, OidInt2]
  elif F is int64 or F is int:
    @[OidInt8, OidInt4, OidInt2]
  elif F is float32:
    @[OidFloat4]
  elif F is float64:
    @[OidFloat8, OidFloat4]
  elif F is bool:
    @[OidBool]
  elif F is seq[byte]:
    @[OidBytea]
  elif F is PgNumeric:
    @[OidNumeric]
  elif F is JsonNode:
    @[OidJson, OidJsonb]
  elif F is DateTime:
    @[OidTimestamp, OidTimestampTz, OidDate]
  elif F is PgInterval:
    @[OidInterval]
  elif F is PgUuid:
    @[OidUuid]
  elif F is PgTime:
    @[OidTime]
  elif F is PgTimeTz:
    @[OidTimeTz]
  elif compiles(get(default(Row), 0, F)):
    @[]
  elif F is distinct:
    readOids(distinctBaseOnce(F))
  else:
    @[]

proc checkColumnTypes*[T](r: CopyOutRowsReader, _: typedesc[T], cols: seq[int]) =
  ## Raise ``PgTypeError`` for a field whose column type its accessor
  ## refuses, so the statement does not run only to fail on its first row.
  const owner = name(T)
  eachNamedColumnField(T, cols):
    let want = readOids(F)
    let oid = r.data.colTypeOids[col]
    if want.len > 0 and oid notin want:
      var expected = ""
      for i, o in want:
        if i > 0:
          expected.add(" or ")
        expected.add($o)
      raise newException(
        PgTypeError,
        fieldContext(owner, field) & "column \"" & r.data.fields[col].name &
          "\" has type OID " & $cast[uint32](oid) & ", but " & name(F) & " reads OID " &
          expected & "; cast it in the query",
      )

const stringReadable = [
  OidBool, OidInt2, OidInt4, OidInt8, OidNumeric, OidText, OidVarchar, OidBpchar,
  OidName,
]
  ## Column types whose binary form ``getStr`` renders as their text, or which
  ## send their text as is. Not floats (``$`` gives ``100.0``, ``inf``) nor
  ## ``bytea`` (raw bytes, not ``\x...``); nor json and xml, whose binary is
  ## their text but which ``getStr`` refuses in binary.

proc enumCandidates*(r: CopyOutRowsReader, strCols: seq[int]): seq[int32] =
  ## Catalog-assigned types among ``strCols``, readable only if enums.
  for c in strCols:
    let oid = r.data.colTypeOids[c]
    if oid notin stringReadable and wireOidIsDynamic(oid) and oid notin result:
      result.add(oid)

proc checkStringColumns*(
    r: CopyOutRowsReader, strCols: seq[int], enums: openArray[int32]
) =
  ## Raise ``PgTypeError`` for a column in ``strCols`` that a string field
  ## would read as raw binary or fail on in the first row.
  for c in strCols:
    let oid = r.data.colTypeOids[c]
    if oid in stringReadable or oid in enums:
      continue
    raise newException(
      PgTypeError,
      "copyOutRows: column \"" & r.data.fields[c].name & "\" (type OID " &
        $cast[uint32](oid) & ") has no binary form a string field reads; " &
        "cast it to text in the query",
    )
