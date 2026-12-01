## pgoutput two-phase commit decoding (proto_version 3+): Begin Prepare,
## Prepare, Stream Prepare, Commit Prepared and Rollback Prepared, and their
## place in `PgOutputDecoder`'s block order.

import std/unittest

import ../async_postgres/[pg_errors, pg_protocol, pg_replication]

proc cstr(buf: var seq[byte], s: string) =
  for c in s:
    buf.add(byte(c))
  buf.add(0'u8)

proc beginPrepare(xid: int32, gid: string): seq[byte] =
  result.add(byte('b'))
  result.addInt64(0x1000) # prepare LSN
  result.addInt64(0x1008) # end LSN
  result.addInt64(111) # prepare time
  result.addInt32(xid)
  result.cstr(gid)

proc prepare(t: char, xid: int32, gid: string): seq[byte] =
  ## Prepare ('P') or Stream Prepare ('p'), which share a layout.
  result.add(byte(t))
  result.add(0'u8) # flags
  result.addInt64(0x1000)
  result.addInt64(0x1008)
  result.addInt64(111)
  result.addInt32(xid)
  result.cstr(gid)

proc commitPrepared(xid: int32, gid: string): seq[byte] =
  result.add(byte('K'))
  result.add(0'u8)
  result.addInt64(0x2000) # commit LSN
  result.addInt64(0x2008) # end LSN
  result.addInt64(222) # commit time
  result.addInt32(xid)
  result.cstr(gid)

proc rollbackPrepared(xid: int32, gid: string): seq[byte] =
  result.add(byte('r'))
  result.add(0'u8)
  result.addInt64(0x1008) # prepare end LSN
  result.addInt64(0x3008) # rollback end LSN
  result.addInt64(111) # prepare time
  result.addInt64(333) # rollback time
  result.addInt32(xid)
  result.cstr(gid)

proc streamStart(xid: int32): seq[byte] =
  result.add(byte('S'))
  result.addInt32(xid)
  result.add(1'u8)

proc relation(id: int32): seq[byte] =
  result.add(byte('R'))
  result.addInt32(id)
  result.cstr("public")
  result.cstr("t")
  result.add(byte('d'))
  result.addInt16(1)
  result.add(0'u8)
  result.cstr("a")
  result.addInt32(23)
  result.addInt32(-1)

proc insert(id: int32): seq[byte] =
  result.add(byte('I'))
  result.addInt32(id)
  result.add(byte('N'))
  result.addInt16(1)
  result.add(byte('n'))

suite "pgoutput two-phase: stateless parsing":
  test "Begin Prepare":
    let msg = parsePgOutputMessage(beginPrepare(700, "gid-1"))
    check msg.kind == pomkBeginPrepare
    check msg.beginPrepare.prepareLsn == Lsn(0x1000)
    check msg.beginPrepare.endLsn == Lsn(0x1008)
    check msg.beginPrepare.prepareTime == 111
    check msg.beginPrepare.xid == 700
    check msg.beginPrepare.gid == "gid-1"
    check msg.streamXid == 0
    check msg.changeXid == 0

  test "Prepare and Stream Prepare share a layout":
    for (t, kind) in [('P', pomkPrepare), ('p', pomkStreamPrepare)]:
      let msg = parsePgOutputMessage(prepare(t, 700, "gid-1"))
      check msg.kind == kind
      check msg.prepare.flags == 0
      check msg.prepare.prepareLsn == Lsn(0x1000)
      check msg.prepare.endLsn == Lsn(0x1008)
      check msg.prepare.prepareTime == 111
      check msg.prepare.xid == 700
      check msg.prepare.gid == "gid-1"

  test "Commit Prepared":
    let msg = parsePgOutputMessage(commitPrepared(700, "gid-1"))
    check msg.kind == pomkCommitPrepared
    check msg.commitPrepared.commitLsn == Lsn(0x2000)
    check msg.commitPrepared.endLsn == Lsn(0x2008)
    check msg.commitPrepared.commitTime == 222
    check msg.commitPrepared.xid == 700
    check msg.commitPrepared.gid == "gid-1"

  test "Rollback Prepared":
    let msg = parsePgOutputMessage(rollbackPrepared(700, "gid-1"))
    check msg.kind == pomkRollbackPrepared
    check msg.rollbackPrepared.prepareEndLsn == Lsn(0x1008)
    check msg.rollbackPrepared.rollbackEndLsn == Lsn(0x3008)
    check msg.rollbackPrepared.prepareTime == 111
    check msg.rollbackPrepared.rollbackTime == 333
    check msg.rollbackPrepared.xid == 700
    check msg.rollbackPrepared.gid == "gid-1"

  test "an empty gid reads empty":
    check parsePgOutputMessage(commitPrepared(700, "")).commitPrepared.gid == ""

  test "xids past 2^31 read negative":
    let xid = cast[int32](0x8000_0001'u32)
    check parsePgOutputMessage(beginPrepare(xid, "g")).beginPrepare.xid < 0

  test "truncated messages are rejected":
    for full in [
      beginPrepare(700, "g"),
      prepare('P', 700, "g"),
      prepare('p', 700, "g"),
      commitPrepared(700, "g"),
      rollbackPrepared(700, "g"),
    ]:
      # Without the gid's terminator, and cut inside the fixed fields.
      for cut in [1, 3]:
        expect PgProtocolError:
          discard parsePgOutputMessage(full[0 ..^ (cut + 1)])
      expect PgProtocolError:
        discard parsePgOutputMessage(full[0 ..< 20])

  test "decodePgOutput reads them":
    check decodePgOutput(XLogData(data: beginPrepare(700, "g"))).kind == pomkBeginPrepare
    check decodePgOutput(XLogData(data: rollbackPrepared(700, "g"))).kind ==
      pomkRollbackPrepared

suite "pgoutput two-phase: PgOutputDecoder":
  test "a prepared transaction attaches relations like any other":
    var d: PgOutputDecoder
    discard d.decode(beginPrepare(700, "g"))
    discard d.decode(relation(16384))
    let ins = d.decode(insert(16384))
    check ins.insert.relation.name == "t"
    check ins.streamXid == 0
    check d.decode(prepare('P', 700, "g")).kind == pomkPrepare
    check d.decode(commitPrepared(700, "g")).kind == pomkCommitPrepared

  test "a streamed transaction ends with Stream Prepare":
    var d: PgOutputDecoder
    discard d.decode(streamStart(700))
    discard d.decode(@[byte('E')])
    let p = d.decode(prepare('p', 700, "g"))
    check p.kind == pomkStreamPrepare
    check p.streamXid == 0

  test "two-phase messages inside a streamed block are rejected":
    var d: PgOutputDecoder
    discard d.decode(streamStart(700))
    for bad in [
      beginPrepare(700, "g"),
      prepare('P', 700, "g"),
      prepare('p', 700, "g"),
      commitPrepared(700, "g"),
      rollbackPrepared(700, "g"),
    ]:
      expect PgProtocolError:
        discard d.decode(bad)
    discard d.decode(@[byte('E')])

  test "a Rollback Prepared for an unseen gid is accepted":
    var d: PgOutputDecoder
    check d.decode(rollbackPrepared(700, "never-seen")).rollbackPrepared.gid ==
      "never-seen"
