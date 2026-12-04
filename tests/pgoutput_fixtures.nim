## pgoutput message builders shared by the decoder unit tests.

import ../async_postgres/pg_protocol

proc cstr*(buf: var seq[byte], s: string) =
  for c in s:
    buf.add(byte(c))
  buf.add(0'u8)

proc streamStart*(xid: int32, first = true): seq[byte] =
  result.add(byte('S'))
  result.addInt32(xid)
  result.add(if first: 1'u8 else: 0'u8)

proc relation*(id: int32, ns: string, cols: openArray[string]): seq[byte] =
  ## Relation `ns`.t whose columns `cols` are all int4.
  result.add(byte('R'))
  result.addInt32(id)
  result.cstr(ns)
  result.cstr("t")
  result.add(byte('d'))
  result.addInt16(int16(cols.len))
  for c in cols:
    result.add(0'u8)
    result.cstr(c)
    result.addInt32(23)
    result.addInt32(-1)

proc insert*(id: int32): seq[byte] =
  ## Insert of a one-column NULL row into relation `id`.
  result.add(byte('I'))
  result.addInt32(id)
  result.add(byte('N'))
  result.addInt16(1)
  result.add(byte('n'))
