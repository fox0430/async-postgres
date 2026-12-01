## pgoutput two-phase commit (proto_version 3) against a live PostgreSQL
## (15+, ``max_prepared_transactions`` above 0; the Stream Prepare test needs
## 16+). The slots are made two-phase by START's ``two_phase 'on'``, so
## transactions prepared before that START are sent only at COMMIT PREPARED.

import std/[unittest, strutils]

import ../async_postgres/[async_backend, pg_replication, pg_connection, pg_types]
import ../async_postgres/pg_connection/simple_query

import e2e_common

proc exec(conn: PgConnection, sql: string) {.async.} =
  discard await conn.simpleQuery(sql, seconds(10))

proc queryStr(conn: PgConnection, sql: string): Future[string] {.async.} =
  let res = await conn.simpleQuery(sql, seconds(10))
  return res[0].rows[0].getStr(0)

proc setupTable(writer: PgConnection, name: string) {.async.} =
  await writer.exec("DROP PUBLICATION IF EXISTS " & name & "_pub")
  await writer.exec("DROP TABLE IF EXISTS " & name)
  await writer.exec("CREATE TABLE " & name & " (id int PRIMARY KEY)")
  await writer.exec("CREATE PUBLICATION " & name & "_pub FOR TABLE " & name)

proc dropTable(writer: PgConnection, name: string) {.async.} =
  await writer.exec("DROP PUBLICATION " & name & "_pub")
  await writer.exec("DROP TABLE " & name)

proc dropSlotIfExists(writer: PgConnection, slot: string) {.async.} =
  await writer.exec(
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots " &
      "WHERE slot_name = '" & slot & "'"
  )

proc rollbackPreparedIfExists(writer: PgConnection, gids: seq[string]) {.async.} =
  for gid in gids:
    let res = await writer.simpleQuery(
      "SELECT 1 FROM pg_prepared_xacts WHERE gid = '" & gid & "'", seconds(10)
    )
    if res[0].rows.len > 0:
      await writer.exec("ROLLBACK PREPARED '" & gid & "'")

proc waitTwoPhaseActive(writer: PgConnection, slot: string) {.async.} =
  ## Wait until the slot streams with two_phase on, so later prepares are past
  ## the position it became two-phase at.
  for _ in 0 ..< 200:
    let res = await writer.simpleQuery(
      "SELECT 1 FROM pg_replication_slots WHERE slot_name = '" & slot &
        "' AND active AND two_phase",
      seconds(10),
    )
    if res[0].rows.len > 0:
      return
    await sleepAsync(milliseconds(25))
  doAssert false, "slot " & slot & " did not start two-phase"

proc waitSlotInactive(writer: PgConnection, slot: string) {.async.} =
  ## A walsender releases its slot shortly after its socket closes, not with
  ## it, and START_REPLICATION on a held slot fails at once.
  for _ in 0 ..< 200:
    let res = await writer.simpleQuery(
      "SELECT 1 FROM pg_replication_slots WHERE slot_name = '" & slot & "' AND active",
      seconds(10),
    )
    if res[0].rows.len == 0:
      return
    await sleepAsync(milliseconds(25))
  doAssert false, "slot " & slot & " stayed active"

type Seen = object
  kind: PgOutputMessageKind
  gid: string
  startLsn: Lsn

proc gidOf(m: PgOutputMessage): string =
  case m.kind
  of pomkBeginPrepare: m.beginPrepare.gid
  of pomkPrepare, pomkStreamPrepare: m.prepare.gid
  of pomkCommitPrepared: m.commitPrepared.gid
  of pomkRollbackPrepared: m.rollbackPrepared.gid
  else: ""

proc insertedId(m: PgOutputMessage): int =
  parseInt(m.insert.newTuple[0].toString())

proc streamUntilInsert(
    repl: PgConnection,
    slot: string,
    options: seq[(string, string)],
    markerId: int,
    startLsn = InvalidLsn,
): Future[seq[Seen]] {.async.} =
  ## Stream with autoConfirm until the Commit after the insert of `markerId`,
  ## recording the two-phase messages, inserts (as their id in `gid`) and
  ## Commits.
  var d: PgOutputDecoder
  var seen: seq[Seen]
  var markerSeen = false
  var done = false
  let cb = makeReplicationCallback:
    if msg.kind == rmkXLogData and not done:
      let m = d.decode(msg.xlogData)
      case m.kind
      of pomkInsert:
        seen.add(Seen(kind: m.kind, gid: $m.insertedId))
        if m.insertedId == markerId:
          markerSeen = true
      of pomkCommit:
        seen.add(Seen(kind: m.kind, startLsn: msg.xlogData.startLsn))
        if markerSeen:
          done = true
          await repl.stopReplication()
      of pomkBeginPrepare .. pomkRollbackPrepared:
        seen.add(Seen(kind: m.kind, gid: m.gidOf, startLsn: msg.xlogData.startLsn))
      else:
        discard
  await repl.startReplication(
    slot, startLsn, options = options, autoConfirm = true, callback = cb
  )
  return seen

proc kindsAndGids(seen: seq[Seen]): seq[(PgOutputMessageKind, string)] =
  for s in seen:
    result.add((s.kind, s.gid))

suite "E2E: pgoutput two-phase":
  test "prepared transactions arrive at PREPARE and the slot stays two-phase":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      await writer.rollbackPreparedIfExists(@["pt_g1", "pt_g2", "pt_g3"])
      await writer.dropSlotIfExists("pt_slot1")
      await writer.setupTable("pt_t1")
      var repl, repl2: PgConnection
      try:
        repl = await connectReplication(plainConfig())
        discard await repl.createReplicationSlot("pt_slot1")

        proc writes() {.async.} =
          await writer.waitTwoPhaseActive("pt_slot1")
          await writer.exec(
            "BEGIN; INSERT INTO pt_t1 VALUES (1); PREPARE TRANSACTION 'pt_g1'"
          )
          await writer.exec("COMMIT PREPARED 'pt_g1'")
          await writer.exec(
            "BEGIN; INSERT INTO pt_t1 VALUES (2); PREPARE TRANSACTION 'pt_g2'"
          )
          await writer.exec("ROLLBACK PREPARED 'pt_g2'")
          await writer.exec("INSERT INTO pt_t1 VALUES (99)")

        let streamFut = repl.streamUntilInsert(
          "pt_slot1",
          @{"proto_version": "3", "publication_names": "pt_t1_pub", "two_phase": "on"},
          99,
        )
        await writes()
        let seen = await streamFut
        doAssert kindsAndGids(seen) ==
          @[
            (pomkBeginPrepare, "pt_g1"),
            (pomkInsert, "1"),
            (pomkPrepare, "pt_g1"),
            (pomkCommitPrepared, "pt_g1"),
            (pomkBeginPrepare, "pt_g2"),
            (pomkInsert, "2"),
            (pomkPrepare, "pt_g2"),
            (pomkRollbackPrepared, "pt_g2"),
            (pomkInsert, "99"),
            (pomkCommit, ""),
          ], $kindsAndGids(seen)
        let confirmed = parseLsn(
          await writer.queryStr(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots " &
              "WHERE slot_name = 'pt_slot1'"
          )
        )
        doAssert confirmed == seen[^1].startLsn
        await repl.close()

        # The slot stays two-phase: proto_version 1 receives the messages too.
        await writer.waitSlotInactive("pt_slot1")
        repl2 = await connectReplication(plainConfig())
        proc writes2() {.async.} =
          await writer.waitTwoPhaseActive("pt_slot1")
          await writer.exec(
            "BEGIN; INSERT INTO pt_t1 VALUES (3); PREPARE TRANSACTION 'pt_g3'"
          )
          await writer.exec("COMMIT PREPARED 'pt_g3'")
          await writer.exec("INSERT INTO pt_t1 VALUES (98)")

        let streamFut2 = repl2.streamUntilInsert(
          "pt_slot1", @{"proto_version": "1", "publication_names": "pt_t1_pub"}, 98
        )
        await writes2()
        let seen2 = await streamFut2
        doAssert kindsAndGids(seen2) ==
          @[
            (pomkBeginPrepare, "pt_g3"),
            (pomkInsert, "3"),
            (pomkPrepare, "pt_g3"),
            (pomkCommitPrepared, "pt_g3"),
            (pomkInsert, "98"),
            (pomkCommit, ""),
          ], $kindsAndGids(seen2)
        await repl2.close()
      finally:
        # A permanent slot holds WAL, and a prepared transaction holds its
        # locks, on the shared server.
        for c in [repl, repl2]:
          if c != nil:
            await c.close()
        await writer.waitSlotInactive("pt_slot1")
        await writer.dropSlotIfExists("pt_slot1")
        await writer.rollbackPreparedIfExists(@["pt_g1", "pt_g2", "pt_g3"])
      await writer.dropTable("pt_t1")
      await writer.close()

    waitFor t()

  test "a transaction prepared before the slot became two-phase arrives at its end":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      await writer.rollbackPreparedIfExists(@["pt_old_c", "pt_old_r"])
      await writer.setupTable("pt_t2")
      var repl: PgConnection
      try:
        repl = await connectReplication(plainConfig())
        discard await repl.createReplicationSlot("pt_slot2", temporary = true)
        await writer.exec(
          "BEGIN; INSERT INTO pt_t2 VALUES (1); PREPARE TRANSACTION 'pt_old_c'"
        )
        await writer.exec(
          "BEGIN; INSERT INTO pt_t2 VALUES (2); PREPARE TRANSACTION 'pt_old_r'"
        )
        # Start past both prepares: the slot becomes two-phase there.
        let startAt =
          parseLsn(await writer.queryStr("SELECT pg_current_wal_lsn()::text"))

        proc writes() {.async.} =
          await writer.waitTwoPhaseActive("pt_slot2")
          await writer.exec("COMMIT PREPARED 'pt_old_c'")
          await writer.exec("ROLLBACK PREPARED 'pt_old_r'")
          await writer.exec("INSERT INTO pt_t2 VALUES (99)")

        let streamFut = repl.streamUntilInsert(
          "pt_slot2",
          @{"proto_version": "3", "publication_names": "pt_t2_pub", "two_phase": "on"},
          99,
          startLsn = startAt,
        )
        await writes()
        let seen = await streamFut
        # The committed one is replayed whole; the rolled-back one is only its
        # Rollback Prepared, for a gid never seen.
        doAssert kindsAndGids(seen) ==
          @[
            (pomkBeginPrepare, "pt_old_c"),
            (pomkInsert, "1"),
            (pomkPrepare, "pt_old_c"),
            (pomkCommitPrepared, "pt_old_c"),
            (pomkRollbackPrepared, "pt_old_r"),
            (pomkInsert, "99"),
            (pomkCommit, ""),
          ], $kindsAndGids(seen)
      finally:
        # Prepared transactions hold their locks on the shared server.
        if repl != nil:
          await repl.close()
        await writer.rollbackPreparedIfExists(@["pt_old_c", "pt_old_r"])
      await writer.dropTable("pt_t2")
      await writer.close()

    waitFor t()

  test "a streamed prepared transaction ends with Stream Prepare (proto_version 4)":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      await writer.rollbackPreparedIfExists(@["pt_s"])
      await writer.setupTable("pt_t3")
      var cfg = plainConfig()
      cfg.extraParams.add(
        ("options", "-c debug_logical_replication_streaming=immediate")
      )
      var repl: PgConnection
      try:
        repl = await connectReplication(cfg)
        discard await repl.createReplicationSlot("pt_slot3", temporary = true)

        proc writes() {.async.} =
          await writer.waitTwoPhaseActive("pt_slot3")
          await writer.exec(
            "BEGIN; INSERT INTO pt_t3 VALUES (1); INSERT INTO pt_t3 VALUES (2); " &
              "PREPARE TRANSACTION 'pt_s'"
          )
          await writer.exec("COMMIT PREPARED 'pt_s'")
          await writer.exec("BEGIN; INSERT INTO pt_t3 VALUES (3); ROLLBACK")
          await writer.exec("INSERT INTO pt_t3 VALUES (99)")

        # Immediate streaming also streams background transactions: follow the
        # ones that inserted rows.
        var d: PgOutputDecoder
        var ours: seq[int32]
        var events: seq[string]
        var abortLsn = InvalidLsn
        var done = false
        let cb = makeReplicationCallback:
          if msg.kind == rmkXLogData and not done:
            let m = d.decode(msg.xlogData)
            case m.kind
            of pomkInsert:
              if m.streamXid != 0 and m.streamXid notin ours:
                ours.add(m.streamXid)
              events.add("I" & $m.insertedId)
              if m.insertedId == 99:
                done = true
                await repl.stopReplication()
            of pomkStreamPrepare:
              if m.prepare.xid in ours:
                events.add("p:" & m.prepare.gid)
            of pomkCommitPrepared:
              events.add("K:" & m.commitPrepared.gid)
            of pomkStreamAbort:
              if m.streamAbort.xid in ours:
                events.add("A")
                abortLsn = m.streamAbort.abortLsn
            else:
              discard
        let streamFut = repl.startReplication(
          "pt_slot3",
          InvalidLsn,
          options = @{
            "proto_version": "4",
            "publication_names": "pt_t3_pub",
            "streaming": "parallel",
            "two_phase": "on",
          },
          autoConfirm = true,
          callback = cb,
        )
        await writes()
        await streamFut
        doAssert events == @["I1", "I2", "p:pt_s", "K:pt_s", "I3", "A", "I99"], $events
        # The parallel form carries the abort position.
        doAssert abortLsn != InvalidLsn
      finally:
        # Prepared transactions hold their locks on the shared server.
        if repl != nil:
          await repl.close()
        await writer.rollbackPreparedIfExists(@["pt_s"])
      await writer.dropTable("pt_t3")
      await writer.close()

    waitFor t()
