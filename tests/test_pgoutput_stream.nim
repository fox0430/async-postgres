## pgoutput proto_version 2 (streaming) decoding: the new messages, the xid
## prefix inside a streamed block, and `PgOutputDecoder`'s block order and
## relation tracking.

import std/unittest

import ../async_postgres/[pg_errors, pg_protocol, pg_replication]

proc cstr(buf: var seq[byte], s: string) =
  for c in s:
    buf.add(byte(c))
  buf.add(0'u8)

proc streamStart(xid: int32, first = true): seq[byte] =
  result.add(byte('S'))
  result.addInt32(xid)
  result.add(if first: 1'u8 else: 0'u8)

proc streamStop(): seq[byte] =
  @[byte('E')]

proc streamCommit(xid: int32, endLsn: int64): seq[byte] =
  result.add(byte('c'))
  result.addInt32(xid)
  result.add(0'u8) # flags
  result.addInt64(endLsn - 8) # commit LSN
  result.addInt64(endLsn)
  result.addInt64(777) # commit time

proc streamAbort(xid, subXid: int32): seq[byte] =
  result.add(byte('A'))
  result.addInt32(xid)
  result.addInt32(subXid)

proc pgBegin(xid: int32): seq[byte] =
  result.add(byte('B'))
  result.addInt64(0x100)
  result.addInt64(0)
  result.addInt32(xid)

proc pgCommit(): seq[byte] =
  result.add(byte('C'))
  result.add(0'u8)
  result.addInt64(0x200)
  result.addInt64(0x208)
  result.addInt64(0)

proc withXid(xid: int32, msg: seq[byte]): seq[byte] =
  ## Insert the in-block xid prefix after the type byte.
  result.add(msg[0])
  result.addInt32(xid)
  result.add(msg[1 ..^ 1])

proc relation(id: int32, ns: string, cols: openArray[string]): seq[byte] =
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

proc insert(id: int32): seq[byte] =
  result.add(byte('I'))
  result.addInt32(id)
  result.add(byte('N'))
  result.addInt16(1)
  result.add(byte('n'))

proc origin(): seq[byte] =
  result.add(byte('O'))
  result.addInt64(0x55)
  result.cstr("node")

suite "pgoutput v2: stateless parsing":
  test "Stream Start":
    let msg = parsePgOutputMessage(streamStart(700, first = true))
    check msg.kind == pomkStreamStart
    check msg.streamStart.xid == 700
    check msg.streamStart.firstSegment
    check msg.streamXid == 700
    check msg.changeXid == 0
    check not parsePgOutputMessage(streamStart(700, first = false)).streamStart.firstSegment

  test "Stream Stop carries the given block xid":
    let msg = parsePgOutputMessage(streamStop(), streamXid = 700)
    check msg.kind == pomkStreamStop
    check msg.streamXid == 700

  test "Stream Commit":
    let msg = parsePgOutputMessage(streamCommit(700, 0x3000))
    check msg.kind == pomkStreamCommit
    check msg.streamCommit.xid == 700
    check msg.streamCommit.commitLsn == Lsn(0x3000 - 8)
    check msg.streamCommit.endLsn == Lsn(0x3000)
    check msg.streamCommit.commitTime == 777
    check msg.streamXid == 0

  test "Stream Abort without and with the parallel fields":
    let plain = parsePgOutputMessage(streamAbort(700, 701))
    check plain.kind == pomkStreamAbort
    check plain.streamAbort.xid == 700
    check plain.streamAbort.subXid == 701
    check plain.streamAbort.abortLsn == InvalidLsn
    check plain.streamAbort.abortTime == 0
    check plain.streamAbort.isSubTransactionAbort

    var parallel = streamAbort(700, 700)
    parallel.addInt64(0x4000)
    parallel.addInt64(999)
    let p = parsePgOutputMessage(parallel)
    check p.streamAbort.abortLsn == Lsn(0x4000)
    check p.streamAbort.abortTime == 999
    check not p.streamAbort.isSubTransactionAbort

  test "Stream Abort of any other length is rejected":
    for extra in [-1, 1, 8, 17]:
      var data = streamAbort(700, 700)
      if extra < 0:
        data.setLen(data.len + extra)
      else:
        for _ in 0 ..< extra:
          data.add(0'u8)
      expect PgProtocolError:
        discard parsePgOutputMessage(data)

  test "truncated stream messages are rejected":
    for full in [streamStart(700), streamCommit(700, 0x3000)]:
      expect PgProtocolError:
        discard parsePgOutputMessage(full[0 ..^ 2])

  test "xids past 2^31 read negative":
    let msg = parsePgOutputMessage(streamStart(cast[int32](0x8000_0001'u32)))
    check msg.streamStart.xid == cast[int32](0x8000_0001'u32)
    check msg.streamStart.xid < 0

  test "inside a block, changes carry the xid prefix":
    let ins = parsePgOutputMessage(withXid(701, insert(16384)), streamXid = 700)
    check ins.kind == pomkInsert
    check ins.insert.relationId == 16384
    check ins.changeXid == 701
    check ins.streamXid == 700
    check ins.insert.relation == nil

    let rel = parsePgOutputMessage(
      withXid(700, relation(16384, "public", ["a"])), streamXid = 700
    )
    check rel.relation.relationId == 16384
    check rel.relation.columns.len == 1
    check rel.changeXid == 700

    var trunc = @[byte('T')]
    trunc.addInt32(1)
    trunc.add(0'u8)
    trunc.addInt32(16384)
    let t = parsePgOutputMessage(withXid(702, trunc), streamXid = 700)
    check t.truncate.relationIds == @[16384'i32]
    check t.changeXid == 702

    var m = @[byte('M')]
    m.add(1'u8)
    m.addInt64(0x800)
    m.cstr("p")
    m.addInt32(1)
    m.add(byte('x'))
    let lm = parsePgOutputMessage(withXid(700, m), streamXid = 700)
    check lm.message.prefix == "p"
    check lm.message.content == @[byte('x')]

    var y = @[byte('Y')]
    y.addInt32(16500)
    y.cstr("public")
    y.cstr("mood")
    let ty = parsePgOutputMessage(withXid(700, y), streamXid = 700)
    check ty.typeMsg.typeId == 16500
    check ty.typeMsg.name == "mood"

  test "an Origin inside a block has no xid prefix":
    let msg = parsePgOutputMessage(origin(), streamXid = 700)
    check msg.kind == pomkOrigin
    check msg.origin.originName == "node"
    check msg.streamXid == 700
    check msg.changeXid == 0

  test "outside a block, changes have no prefix":
    let msg = parsePgOutputMessage(insert(16384))
    check msg.insert.relationId == 16384
    check msg.changeXid == 0
    check msg.streamXid == 0

suite "pgoutput v2: PgOutputDecoder":
  test "tracks blocks and attaches relations":
    var d: PgOutputDecoder
    check d.decode(streamStart(700)).streamXid == 700
    discard d.decode(withXid(700, relation(16384, "public", ["a"])))
    let ins = d.decode(withXid(701, insert(16384)))
    check ins.streamXid == 700
    check ins.changeXid == 701
    check ins.insert.relation != nil
    check ins.insert.relation.namespace == "public"
    check d.decode(streamStop()).streamXid == 700
    # Another transaction between the blocks reads without a prefix.
    discard d.decode(pgBegin(800))
    let plain = d.decode(insert(16384))
    check plain.streamXid == 0
    check plain.insert.relation.namespace == "public"
    discard d.decode(pgCommit())
    let c = d.decode(streamCommit(700, 0x3000))
    check c.streamCommit.xid == 700

  test "the XLogData overload decodes the payload":
    var d: PgOutputDecoder
    let msg = d.decode(XLogData(data: streamStart(700)))
    check msg.kind == pomkStreamStart

  test "decodePgOutput rejects a streamed block":
    expect PgProtocolError:
      discard decodePgOutput(XLogData(data: streamStart(700)))
    expect PgProtocolError:
      discard decodePgOutput(XLogData(data: streamStop()))
    check decodePgOutput(XLogData(data: streamCommit(700, 0x3000))).kind ==
      pomkStreamCommit

  test "out-of-order messages are rejected and leave the decoder unchanged":
    var d: PgOutputDecoder
    expect PgProtocolError:
      discard d.decode(streamStop())
    discard d.decode(streamStart(700))
    for bad in [
      streamStart(701),
      pgBegin(800),
      pgCommit(),
      streamCommit(700, 0x3000),
      streamAbort(700, 700),
    ]:
      expect PgProtocolError:
        discard d.decode(bad)
    # Still inside the block.
    discard d.decode(streamStop())
    discard d.decode(pgBegin(800))

  test "a Stream Start with xid 0 is rejected":
    var d: PgOutputDecoder
    expect PgProtocolError:
      discard d.decode(streamStart(0))
    # Not entered: a Begin is still fine.
    discard d.decode(pgBegin(800))

  test "reset returns to outside any block, without relations":
    var d: PgOutputDecoder
    discard d.decode(relation(16384, "public", ["a"]))
    discard d.decode(streamStart(700))
    d.reset()
    discard d.decode(pgBegin(800))
    expect PgProtocolError:
      discard d.decode(insert(16384))

  test "an abort of an unseen subtransaction is accepted":
    var d: PgOutputDecoder
    discard d.decode(streamStart(700))
    discard d.decode(streamStop())
    let a = d.decode(streamAbort(700, 999))
    check a.streamAbort.subXid == 999

  test "a change for an unsent relation is rejected":
    var d: PgOutputDecoder
    discard d.decode(pgBegin(800))
    expect PgProtocolError:
      discard d.decode(insert(16384))
    var trunc = @[byte('T')]
    trunc.addInt32(2)
    trunc.add(0'u8)
    trunc.addInt32(16384)
    trunc.addInt32(16385)
    discard d.decode(relation(16384, "public", ["a"]))
    expect PgProtocolError:
      discard d.decode(trunc)
    discard d.decode(relation(16385, "public", ["b"]))
    let t = d.decode(trunc)
    check t.truncate.relations.len == 2
    check t.truncate.relations[0].columns[0].name == "a"
    check t.truncate.relations[1].columns[0].name == "b"

  test "update and delete get their relation":
    var d: PgOutputDecoder
    discard d.decode(relation(16384, "public", ["a"]))
    var u = @[byte('U')]
    u.addInt32(16384)
    u.add(byte('N'))
    u.addInt16(1)
    u.add(byte('n'))
    check d.decode(u).update.relation.name == "t"
    var del = @[byte('D')]
    del.addInt32(16384)
    del.add(byte('K'))
    del.addInt16(1)
    del.add(byte('n'))
    check d.decode(del).delete.relation.name == "t"

  test "a later Relation does not change a change already returned":
    var d: PgOutputDecoder
    discard d.decode(streamStart(700))
    discard d.decode(withXid(700, relation(16384, "s", ["a", "b", "c"])))
    let held = d.decode(withXid(700, insert(16384)))
    discard d.decode(streamStop())
    discard d.decode(pgBegin(800))
    discard d.decode(relation(16384, "s2", ["a", "b"]))
    let newer = d.decode(insert(16384))
    discard d.decode(pgCommit())
    check held.insert.relation.namespace == "s"
    check held.insert.relation.columns.len == 3
    check newer.insert.relation.namespace == "s2"

  test "a schema renamed under a streamed transaction stays renamed":
    # T1 streams with s.t; T3 renames s to s2; T2 re-sends t as s2.t; T1's
    # Stream Commit must not bring s back; T4 gets no Relation.
    var d: PgOutputDecoder
    discard d.decode(streamStart(700))
    discard d.decode(withXid(700, relation(16384, "s", ["a"])))
    discard d.decode(withXid(700, insert(16384)))
    discard d.decode(streamStop())
    discard d.decode(pgBegin(801))
    discard d.decode(relation(16384, "s2", ["a"]))
    discard d.decode(insert(16384))
    discard d.decode(pgCommit())
    discard d.decode(streamCommit(700, 0x3000))
    discard d.decode(pgBegin(802))
    let t4 = d.decode(insert(16384))
    discard d.decode(pgCommit())
    check t4.insert.relation.namespace == "s2"
