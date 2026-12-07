import std/[unittest, strutils, tables]

import
  ../async_postgres/
    [async_backend, pg_protocol, pg_types, pg_replication, pg_connection]
import ../async_postgres/pg_connection/simple_query

import e2e_common

proc waitSlotInactive(writer: PgConnection, slotName: string): Future[bool] {.async.} =
  ## Poll up to 5 s: a walsender releases its slot shortly after its socket
  ## closes, not with it. False at once if the slot does not exist.
  for _ in 0 ..< 100:
    let res = await writer.simpleQuery(
      "SELECT active FROM pg_replication_slots WHERE slot_name = " &
        quoteLiteral(slotName)
    )
    if res[0].rows.len == 0:
      return false
    if res[0].rows[0].getStr(0) == "f":
      return true
    await sleepAsync(milliseconds(50))
  return false

suite "E2E: Logical Replication":
  test "identifySystem returns valid info":
    proc t() {.async.} =
      let conn = await connectReplication(plainConfig())
      let info = await conn.identifySystem()
      doAssert info.systemId.len > 0
      doAssert info.timeline >= 1
      doAssert info.xLogPos != InvalidLsn
      doAssert info.dbName == PgDatabase
      await conn.close()

    waitFor t()

  test "a replication connection speaks protocol 3.2":
    proc t() {.async.} =
      var cfg = plainConfig()
      cfg.minProtocolVersion = pv32
      cfg.maxProtocolVersion = pv32
      let conn = await connectReplication(cfg)
      doAssert conn.protocolVersion == pv32
      let info = await conn.identifySystem()
      doAssert info.dbName == PgDatabase
      await conn.close()

    waitFor t()

  test "create and drop temporary replication slot":
    proc t() {.async.} =
      let conn = await connectReplication(plainConfig())
      let slot =
        await conn.createReplicationSlot("test_temp_slot", "pgoutput", temporary = true)
      doAssert slot.slotName == "test_temp_slot"
      doAssert slot.consistentPoint != InvalidLsn
      doAssert slot.outputPlugin == "pgoutput"

      await conn.dropReplicationSlot("test_temp_slot")
      await conn.close()

    waitFor t()

  test "stream replication and receive insert":
    proc t() {.async.} =
      let writer = await connect(plainConfig())

      # Set up test table and publication
      discard await writer.simpleQuery("DROP PUBLICATION IF EXISTS test_repl_pub")
      discard await writer.simpleQuery("DROP TABLE IF EXISTS test_repl_tbl")
      discard await writer.simpleQuery(
        "CREATE TABLE test_repl_tbl (id serial PRIMARY KEY, val text)"
      )
      discard await writer.simpleQuery(
        "CREATE PUBLICATION test_repl_pub FOR TABLE test_repl_tbl"
      )

      # Replication connection
      let replConn = await connectReplication(plainConfig())
      let slot = await replConn.createReplicationSlot(
        "test_stream_slot", "pgoutput", temporary = true
      )

      var relations: RelationCache
      var gotInsert = false
      var insertRelName = ""
      var insertVal = ""
      var commitEnd = InvalidLsn
      var confirmedAtCommit = InvalidLsn

      let cb = makeReplicationCallback:
        case msg.kind
        of rmkXLogData:
          let pgMsg = decodePgOutput(msg.xlogData)
          case pgMsg.kind
          of pomkRelation:
            relations[pgMsg.relation.relationId] = pgMsg.relation
          of pomkInsert:
            gotInsert = true
            if pgMsg.insert.relationId in relations:
              insertRelName = relations[pgMsg.insert.relationId].name
            if pgMsg.insert.newTuple.len >= 2 and
                pgMsg.insert.newTuple[1].kind == tdkText:
              insertVal = pgMsg.insert.newTuple[1].toString()
          of pomkCommit:
            if gotInsert:
              # Unclamped only if the Commit's XLogData.startLsn is its endLsn.
              commitEnd = pgMsg.commit.endLsn
              discard replConn.confirmFlushed(commitEnd)
              confirmedAtCommit = replConn.confirmedFlushLsn
              await replConn.stopReplication()
          else:
            discard
        of rmkPrimaryKeepalive:
          # autoKeepaliveReply (default) already replied.
          discard

      # Insert a row from the writer connection after a short delay
      proc insertRow() {.async.} =
        await sleepAsync(milliseconds(200))
        discard await writer.simpleQuery(
          "INSERT INTO test_repl_tbl (val) VALUES ('hello_repl')"
        )

      let insertFut = insertRow()

      await replConn.startReplication(
        "test_stream_slot",
        slot.consistentPoint,
        options = @{"proto_version": "1", "publication_names": "test_repl_pub"},
        callback = cb,
      )

      await insertFut

      doAssert gotInsert, "Should have received an INSERT message"
      doAssert insertRelName == "test_repl_tbl"
      doAssert insertVal == "hello_repl"
      doAssert commitEnd != InvalidLsn
      doAssert confirmedAtCommit == commitEnd
      doAssert replConn.state == csReady

      # stopReplication reported the confirmed position as flush.
      let slotRes = await writer.simpleQuery(
        "SELECT confirmed_flush_lsn FROM pg_replication_slots " &
          "WHERE slot_name = 'test_stream_slot'"
      )
      doAssert parseLsn(slotRes[0].rows[0].getStr(0)) == commitEnd

      await replConn.close()

      # Clean up
      discard await writer.simpleQuery("DROP PUBLICATION test_repl_pub")
      discard await writer.simpleQuery("DROP TABLE test_repl_tbl")
      await writer.close()

    waitFor t()

  test "connection state is csReady after replication ends":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery("DROP PUBLICATION IF EXISTS test_state_pub")
      discard await writer.simpleQuery("CREATE PUBLICATION test_state_pub")

      let replConn = await connectReplication(plainConfig())
      let slot = await replConn.createReplicationSlot(
        "test_state_slot", "pgoutput", temporary = true
      )

      let cb = makeReplicationCallback:
        case msg.kind
        of rmkXLogData:
          discard
        of rmkPrimaryKeepalive:
          # Confirm first so stopReplication's status doesn't move flush back.
          discard replConn.confirmFlushed(msg.keepalive.walEnd)
          await replConn.sendStandbyStatus(replConn.confirmedFlushLsn)
          await replConn.stopReplication()

      await replConn.startReplication(
        "test_state_slot",
        slot.consistentPoint,
        options = @{"proto_version": "1", "publication_names": "test_state_pub"},
        callback = cb,
      )

      doAssert replConn.state == csReady

      # Connection should be reusable
      let info = await replConn.identifySystem()
      doAssert info.systemId.len > 0

      await replConn.close()

      discard await writer.simpleQuery("DROP PUBLICATION test_state_pub")
      await writer.close()

    waitFor t()

  test "closing a raising callback's connection frees the slot":
    # The walsender keeps the slot active until the abandoned connection's
    # socket goes, so a resume on another connection follows close().
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_abandon_slot') " &
          "FROM pg_replication_slots WHERE slot_name = 'test_abandon_slot'"
      )
      discard await writer.simpleQuery("DROP PUBLICATION IF EXISTS test_abandon_pub")
      discard await writer.simpleQuery("CREATE PUBLICATION test_abandon_pub")
      const options: seq[(string, string)] =
        @{"proto_version": "1", "publication_names": "test_abandon_pub"}
      var firstConn, secondConn: PgConnection
      try:
        firstConn = await connectReplication(plainConfig())
        # Permanent: a temporary slot would vanish with its walsender.
        discard await firstConn.createReplicationSlot("test_abandon_slot", "pgoutput")
        let raisingCb = makeReplicationCallback:
          raise newException(ValueError, "callback failed")

        var raised = false
        try:
          await firstConn.startReplication(
            "test_abandon_slot", InvalidLsn, options = options, callback = raisingCb
          )
        except ValueError as e:
          raised = true
          doAssert "callback failed" in e.msg, e.msg
        doAssert raised, "the callback's error must reach the caller"
        doAssert firstConn.state == csClosed
        let held = await writer.simpleQuery(
          "SELECT count(*) FROM pg_replication_slots " &
            "WHERE slot_name = 'test_abandon_slot' AND active"
        )
        doAssert held[0].rows[0].getStr(0) == "1",
          "the walsender must hold the slot until close()"
        await firstConn.close()
        doAssert await writer.waitSlotInactive("test_abandon_slot"),
          "closing the abandoned connection must release the slot"

        secondConn = await connectReplication(plainConfig())
        let stopCb = makeReplicationCallback:
          case msg.kind
          of rmkXLogData:
            discard
          of rmkPrimaryKeepalive:
            await secondConn.stopReplication()
        await secondConn.startReplication(
          "test_abandon_slot", InvalidLsn, options = options, callback = stopCb
        )
        doAssert secondConn.state == csReady
      finally:
        if firstConn != nil:
          await firstConn.close()
        if secondConn != nil:
          await secondConn.close()
        # Dropping a still-active slot raises 55006, which would replace the
        # failed assertion; a leftover is dropped at the next run's start.
        discard await writer.waitSlotInactive("test_abandon_slot")
        discard await writer.simpleQuery(
          "SELECT pg_drop_replication_slot('test_abandon_slot') " &
            "FROM pg_replication_slots " &
            "WHERE slot_name = 'test_abandon_slot' AND NOT active"
        )
        discard await writer.simpleQuery("DROP PUBLICATION test_abandon_pub")
        await writer.close()

    waitFor t()

  test "unsupported pgoutput proto_version raises ValueError":
    proc t() {.async.} =
      let replConn = await connectReplication(plainConfig())

      let cb = makeReplicationCallback:
        discard

      # The empty value would reach the server as a flag-only option.
      for bad in ["5", "0", ""]:
        var raised = false
        try:
          await replConn.startReplication(
            "no_such_slot", InvalidLsn, options = @{"proto_version": bad}, callback = cb
          )
        except ValueError:
          raised = true
        doAssert raised, "unsupported proto_version should raise ValueError: " & bad

      # Validation runs before checkReady / state change / wire I/O, so the
      # connection stays usable and the nonexistent slot is never referenced.
      doAssert replConn.state == csReady
      let info = await replConn.identifySystem()
      doAssert info.systemId.len > 0

      await replConn.close()

    waitFor t()

  test "quoted proto_version raises ValueError (values must be unquoted)":
    proc t() {.async.} =
      let replConn = await connectReplication(plainConfig())

      let cb = makeReplicationCallback:
        discard

      # Legacy spellings from the verbatim-options era must fail fast instead
      # of reaching the server as a doubly-quoted value.
      for legacy in ["'1'", "\"1\"", " 1 "]:
        var raised = false
        try:
          await replConn.startReplication(
            "no_such_slot",
            InvalidLsn,
            options = @{"proto_version": legacy},
            callback = cb,
          )
        except ValueError:
          raised = true
        doAssert raised, "quoted proto_version should raise ValueError: " & legacy

      doAssert replConn.state == csReady
      await replConn.close()

    waitFor t()

  test "quoted or empty publication_names raises ValueError":
    proc t() {.async.} =
      let replConn = await connectReplication(plainConfig())

      let cb = makeReplicationCallback:
        discard

      # The verbatim-options legacy spelling, plus the empty value that would
      # reach the server as a flag-only option. Double quotes are allowed here:
      # they quote an identifier in the list.
      for bad in ["'my_pub'", "'\"MyPub\"'", ""]:
        var raised = false
        try:
          await replConn.startReplication(
            "no_such_slot",
            InvalidLsn,
            options = @{"publication_names": bad},
            callback = cb,
          )
        except ValueError:
          raised = true
        doAssert raised, "bad publication_names should raise ValueError: " & bad

      doAssert replConn.state == csReady
      await replConn.close()

    waitFor t()

  test "double-quoted publication_names streams a mixed-case publication":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery("DROP PUBLICATION IF EXISTS \"MixedCasePub\"")
      discard await writer.simpleQuery("DROP TABLE IF EXISTS test_mixed_pub_tbl")
      discard
        await writer.simpleQuery("CREATE TABLE test_mixed_pub_tbl (id int PRIMARY KEY)")
      discard await writer.simpleQuery(
        "CREATE PUBLICATION \"MixedCasePub\" FOR TABLE test_mixed_pub_tbl"
      )

      let replConn = await connectReplication(plainConfig())
      let slot = await replConn.createReplicationSlot(
        "test_mixed_pub_slot", "pgoutput", temporary = true
      )

      var gotInsert = false
      let cb = makeReplicationCallback:
        if msg.kind == rmkXLogData:
          let pgMsg = decodePgOutput(msg.xlogData)
          if pgMsg.kind == pomkInsert:
            gotInsert = true
          elif pgMsg.kind == pomkCommit and gotInsert:
            await replConn.stopReplication()

      proc insertRow() {.async.} =
        await sleepAsync(milliseconds(200))
        discard await writer.simpleQuery("INSERT INTO test_mixed_pub_tbl VALUES (1)")
        # Unquoted, the server would look up "mixedcasepub" and stream nothing:
        # stop after a bound so that failure ends the test.
        for _ in 0 ..< 50:
          if gotInsert:
            return
          await sleepAsync(milliseconds(100))
        if replConn.state == csReplicating:
          await replConn.stopReplication()

      let insertFut = insertRow()
      await replConn.startReplication(
        "test_mixed_pub_slot",
        slot.consistentPoint,
        options = @{"publication_names": "\"MixedCasePub\""},
        callback = cb,
      )
      await insertFut

      doAssert gotInsert, "a double-quoted mixed-case publication should stream"

      await replConn.close()
      discard await writer.simpleQuery("DROP PUBLICATION \"MixedCasePub\"")
      discard await writer.simpleQuery("DROP TABLE test_mixed_pub_tbl")
      await writer.close()

    waitFor t()

  test "quoted value or NUL on any option key raises ValueError":
    proc t() {.async.} =
      let replConn = await connectReplication(plainConfig())

      let cb = makeReplicationCallback:
        discard

      # Keys other than proto_version/publication_names take the same guard:
      # re-quoting would reach the plugin as a literal including the quotes.
      let bad = @[
        ("binary", "'true'"),
        ("origin", "'none'"),
        ("streaming", "\"on\""),
        ("messages", "on\0tail"),
      ]
      for (key, value) in bad:
        var raised = false
        try:
          await replConn.startReplication(
            "no_such_slot",
            InvalidLsn,
            options = @{"publication_names": "my_pub", key: value},
            callback = cb,
          )
        except ValueError:
          raised = true
        doAssert raised, "bad " & key & " should raise ValueError: " & value

      doAssert replConn.state == csReady
      await replConn.close()

    waitFor t()

suite "E2E: Replication restart":
  test "logical replication cannot restart on the same connection":
    # A connection whose logical stream already ended leaves COPY at once on
    # the next logical start, with no CopyDone (BUG #18754). The library must
    # retire the connection and raise a transient error instead of reporting a
    # clean stop; reconnecting resumes from the slot without redelivery.
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_restart_e2e') " &
          "FROM pg_replication_slots WHERE slot_name = 'test_restart_e2e'"
      )
      discard await writer.simpleQuery("DROP PUBLICATION IF EXISTS test_restart_pub")
      discard await writer.simpleQuery("DROP TABLE IF EXISTS test_restart_tbl")
      discard await writer.simpleQuery(
        "CREATE TABLE test_restart_tbl (id serial PRIMARY KEY, val text)"
      )
      discard await writer.simpleQuery(
        "CREATE PUBLICATION test_restart_pub FOR TABLE test_restart_tbl"
      )
      var firstConn, secondConn: PgConnection
      try:
        firstConn = await connectReplication(plainConfig())
        # Permanent: it must outlive the connection whose restart fails.
        discard await firstConn.createReplicationSlot("test_restart_e2e", "pgoutput")
        const options: seq[(string, string)] =
          @{"proto_version": "1", "publication_names": "test_restart_pub"}

        var firstCommit = InvalidLsn
        let firstCb = makeReplicationCallback:
          case msg.kind
          of rmkXLogData:
            let pgMsg = decodePgOutput(msg.xlogData)
            if pgMsg.kind == pomkCommit:
              firstCommit = pgMsg.commit.endLsn
              discard firstConn.confirmFlushed(firstCommit)
              await firstConn.stopReplication()
          of rmkPrimaryKeepalive:
            # autoKeepaliveReply (the default) already replied.
            discard

        discard await writer.simpleQuery(
          "INSERT INTO test_restart_tbl (val) VALUES ('before_restart')"
        )
        await firstConn.startReplication(
          "test_restart_e2e", InvalidLsn, options = options, callback = firstCb
        )
        doAssert firstCommit != InvalidLsn
        doAssert firstConn.state == csReady

        var raised = false
        var transient = false
        try:
          await firstConn.startReplication(
            "test_restart_e2e", InvalidLsn, options = options, callback = firstCb
          )
        except PgUnavailableError as e:
          raised = true
          transient = isTransientError(e)
        doAssert raised, "the second logical stream on a reused connection must raise"
        doAssert transient, "a reconnect loop must pick the error up"
        doAssert firstConn.state == csClosed, "the connection must be retired"
        await firstConn.close()

        # Reconnect and resume with autoConfirm: the confirmed row is not
        # redelivered.
        secondConn = await connectReplication(plainConfig())
        var resumedRows: seq[string]
        var secondCommit = InvalidLsn
        let resumeCb = makeReplicationCallback:
          case msg.kind
          of rmkXLogData:
            let pgMsg = decodePgOutput(msg.xlogData)
            case pgMsg.kind
            of pomkInsert:
              if pgMsg.insert.newTuple.len >= 2 and
                  pgMsg.insert.newTuple[1].kind == tdkText:
                resumedRows.add(pgMsg.insert.newTuple[1].toString())
            of pomkCommit:
              secondCommit = pgMsg.commit.endLsn
              await secondConn.stopReplication()
            else:
              discard
          of rmkPrimaryKeepalive:
            discard

        discard await writer.simpleQuery(
          "INSERT INTO test_restart_tbl (val) VALUES ('after_restart')"
        )
        await secondConn.startReplication(
          "test_restart_e2e",
          InvalidLsn,
          options = options,
          callback = resumeCb,
          autoConfirm = true,
        )
        doAssert secondCommit != InvalidLsn
        doAssert resumedRows == @["after_restart"],
          "the confirmed transaction must not be redelivered: " & $resumedRows
        doAssert secondConn.state == csReady
        await secondConn.close()
      finally:
        if firstConn != nil:
          await firstConn.close()
        if secondConn != nil:
          await secondConn.close()
        discard await writer.simpleQuery(
          "SELECT pg_drop_replication_slot('test_restart_e2e') " &
            "FROM pg_replication_slots WHERE slot_name = 'test_restart_e2e'"
        )
        discard await writer.simpleQuery("DROP PUBLICATION test_restart_pub")
        discard await writer.simpleQuery("DROP TABLE test_restart_tbl")
        await writer.close()

    waitFor t()

  test "logical then physical streams on one connection still work":
    # Only a repeated logical start hits the walsender's stale flags: physical
    # streaming resets them, so a connection that already streamed may stream
    # physical — after logical and then again.
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery("DROP PUBLICATION IF EXISTS test_combo_pub")
      discard await writer.simpleQuery("DROP TABLE IF EXISTS test_combo_tbl")
      discard await writer.simpleQuery(
        "CREATE TABLE test_combo_tbl (id serial PRIMARY KEY, val text)"
      )
      discard await writer.simpleQuery(
        "CREATE PUBLICATION test_combo_pub FOR TABLE test_combo_tbl"
      )
      let conn = await connectReplication(plainConfig())
      try:
        let slot = await conn.createReplicationSlot(
          "test_combo_slot", "pgoutput", temporary = true
        )
        doAssert slot.consistentPoint != InvalidLsn

        # 1) Logical, stopped from its first Commit.
        var logicalCommit = false
        let logicalCb = makeReplicationCallback:
          case msg.kind
          of rmkXLogData:
            let pgMsg = decodePgOutput(msg.xlogData)
            if pgMsg.kind == pomkCommit:
              logicalCommit = true
              await conn.stopReplication()
          of rmkPrimaryKeepalive:
            discard

        discard await writer.simpleQuery(
          "INSERT INTO test_combo_tbl (val) VALUES ('logical')"
        )
        await conn.startReplication(
          "test_combo_slot",
          InvalidLsn,
          options = @{"proto_version": "1", "publication_names": "test_combo_pub"},
          callback = logicalCb,
        )
        doAssert logicalCommit
        doAssert conn.state == csReady

        # 2) + 3) Physical on the same connection, each stopped on first WAL.
        var streamNo = 0
        var sawWal: seq[int]
        let physicalCb = makeReplicationCallback:
          if msg.kind == rmkXLogData and msg.xlogData.data.len > 0:
            sawWal.add(streamNo)
            await conn.stopReplication()

        for _ in 0 ..< 2:
          inc streamNo
          let info = await conn.identifySystem()
          discard
            await writer.simpleQuery("INSERT INTO test_combo_tbl (val) VALUES ('phys')")
          await conn.startPhysicalReplication(
            startLsn = info.xLogPos, callback = physicalCb
          )
          doAssert conn.state == csReady

        doAssert sawWal == @[1, 2], "each physical stream must deliver WAL: " & $sawWal
      finally:
        await conn.close()
        discard await writer.simpleQuery("DROP PUBLICATION test_combo_pub")
        discard await writer.simpleQuery("DROP TABLE test_combo_tbl")
        await writer.close()

    waitFor t()

suite "E2E: Physical Replication":
  test "connectReplication(rmPhysical) + identifySystem":
    proc t() {.async.} =
      let conn = await connectReplication(plainConfig(), rmPhysical)
      let info = await conn.identifySystem()
      doAssert info.systemId.len > 0
      doAssert info.timeline >= 1
      doAssert info.xLogPos != InvalidLsn
      # Physical connections are not bound to a database; dbName should be empty.
      doAssert info.dbName == ""
      await conn.close()

    waitFor t()

  test "physical streaming receives WAL and returns to csReady":
    proc t() {.async.} =
      # Writer connection (regular SQL) to generate WAL traffic.
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery("DROP TABLE IF EXISTS test_phys_repl")
      discard await writer.simpleQuery(
        "CREATE TABLE test_phys_repl (id serial PRIMARY KEY, val text)"
      )

      let replConn = await connectReplication(plainConfig(), rmPhysical)
      let info = await replConn.identifySystem()
      let startLsn = info.xLogPos

      var gotWal = false
      var byteCount = 0

      let cb = makeReplicationCallback:
        case msg.kind
        of rmkXLogData:
          if msg.xlogData.data.len > 0:
            gotWal = true
            byteCount += msg.xlogData.data.len
            await replConn.stopReplication()
        of rmkPrimaryKeepalive:
          # autoKeepaliveReply (default) handles the ACK.
          discard

      proc insertRows() {.async.} =
        await sleepAsync(milliseconds(200))
        for i in 0 ..< 5:
          discard await writer.simpleQuery(
            "INSERT INTO test_phys_repl (val) VALUES ('phys" & $i & "')"
          )

      let insertFut = insertRows()

      await replConn.startPhysicalReplication(startLsn = startLsn, callback = cb)

      await insertFut

      doAssert gotWal, "Expected at least one XLogData with WAL bytes"
      doAssert byteCount > 0
      doAssert replConn.state == csReady

      await replConn.close()

      discard await writer.simpleQuery("DROP TABLE test_phys_repl")
      await writer.close()

    waitFor t()

  test "sendCopyData requires csReplicating state":
    proc t() {.async.} =
      let conn = await connectReplication(plainConfig(), rmPhysical)
      var raised = false
      try:
        await conn.sendCopyData(@[byte('x')])
      except PgStateError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "physical replication slot create -> stream -> drop":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      # Ensure the slot does not exist from a prior failed run.
      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_phys_e2e') " &
          "FROM pg_replication_slots WHERE slot_name = 'test_phys_e2e'"
      )
      # Reserve WAL now: otherwise the CHECKPOINT below may remove startLsn's segment.
      discard await writer.simpleQuery(
        "SELECT pg_create_physical_replication_slot('test_phys_e2e', true)"
      )

      let replConn = await connectReplication(plainConfig(), rmPhysical)
      let info = await replConn.identifySystem()
      let startLsn = info.xLogPos

      let cb = makeReplicationCallback:
        # Stop on the very first message of any kind to keep the test snappy.
        case msg.kind
        of rmkXLogData, rmkPrimaryKeepalive:
          await replConn.stopReplication()

      # Generate a bit of WAL so the server has something to send.
      discard await writer.simpleQuery("CHECKPOINT")
      discard await writer.simpleQuery("SELECT pg_switch_wal()")

      await replConn.startPhysicalReplication(
        startLsn = startLsn, slotName = "test_phys_e2e", callback = cb
      )
      doAssert replConn.state == csReady
      await replConn.close()

      discard
        await writer.simpleQuery("SELECT pg_drop_replication_slot('test_phys_e2e')")
      await writer.close()

    waitFor t()

  test "manual mode stop does not move the slot's restart_lsn back":
    # The caller reported its flush; the stop's own status must not report the
    # lower resume point, which would move restart_lsn backwards.
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_phys_manual') " &
          "FROM pg_replication_slots WHERE slot_name = 'test_phys_manual'"
      )
      discard await writer.simpleQuery(
        "SELECT pg_create_physical_replication_slot('test_phys_manual', true)"
      )
      discard await writer.simpleQuery("DROP TABLE IF EXISTS test_phys_manual_tbl")
      discard await writer.simpleQuery("CREATE TABLE test_phys_manual_tbl (v int)")
      # The slot reserves WAL: drop it even when an assertion fails.
      try:
        let replConn = await connectReplication(plainConfig(), rmPhysical)
        let info = await replConn.identifySystem()

        var reported = InvalidLsn
        let cb = makeReplicationCallback:
          if msg.kind == rmkXLogData and msg.xlogData.data.len > 0 and
              reported == InvalidLsn:
            reported = msg.xlogData.receivedEndLsn
            await replConn.sendStandbyStatus(reported)
            await replConn.stopReplication()

        proc insertRows() {.async.} =
          await sleepAsync(milliseconds(200))
          discard
            await writer.simpleQuery("INSERT INTO test_phys_manual_tbl VALUES (1)")

        let insertFut = insertRows()
        await replConn.startPhysicalReplication(
          startLsn = info.xLogPos,
          slotName = "test_phys_manual",
          autoKeepaliveReply = false,
          callback = cb,
        )
        await insertFut
        await replConn.close()

        doAssert reported != InvalidLsn
        let slotRes = await writer.simpleQuery(
          "SELECT restart_lsn FROM pg_replication_slots " &
            "WHERE slot_name = 'test_phys_manual'"
        )
        doAssert parseLsn(slotRes[0].rows[0].getStr(0)) == reported
      finally:
        discard await writer.simpleQuery(
          "SELECT pg_drop_replication_slot('test_phys_manual') " &
            "FROM pg_replication_slots WHERE slot_name = 'test_phys_manual'"
        )
        discard await writer.simpleQuery("DROP TABLE IF EXISTS test_phys_manual_tbl")
        await writer.close()

    waitFor t()

  test "readReplicationSlot returns physical slot info":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_phys_read_e2e') " &
          "FROM pg_replication_slots WHERE slot_name = 'test_phys_read_e2e'"
      )
      # Without immediately_reserve the slot never reserves WAL: restart_lsn /
      # restart_tli stay NULL (verified against live PG18). Cover that branch
      # first, then recreate with reserve=true for the populated branch.
      discard await writer.simpleQuery(
        "SELECT pg_create_physical_replication_slot('test_phys_read_e2e')"
      )

      let replConn = await connectReplication(plainConfig(), rmPhysical)
      block unreserved:
        let info = await replConn.readReplicationSlot("test_phys_read_e2e")
        doAssert info.slotName == "test_phys_read_e2e"
        doAssert info.slotType == "physical"
        doAssert info.consistentPoint == InvalidLsn
        doAssert info.restartTli == 0
      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_phys_read_e2e')"
      )
      discard await writer.simpleQuery(
        "SELECT pg_create_physical_replication_slot('test_phys_read_e2e', true)"
      )
      block reserved:
        let info = await replConn.readReplicationSlot("test_phys_read_e2e")
        doAssert info.slotName == "test_phys_read_e2e"
        doAssert info.slotType == "physical"
        doAssert info.consistentPoint != InvalidLsn
        doAssert info.restartTli >= 1
      await replConn.close()

      discard await writer.simpleQuery(
        "SELECT pg_drop_replication_slot('test_phys_read_e2e')"
      )
      await writer.close()

    waitFor t()

  test "readReplicationSlot rejects missing and logical slots":
    proc t() {.async.} =
      let replConn = await connectReplication(plainConfig(), rmPhysical)

      var missingRaised = false
      try:
        discard await replConn.readReplicationSlot("no_such_phys_slot_xyz")
      except PgConnectionError:
        missingRaised = true
      doAssert missingRaised, "nonexistent slot should raise PgConnectionError"

      # A logical slot exists only while its connection lives; hold it open
      # and prove the physical-only command rejects it as PgQueryError.
      let logicalConn = await connectReplication(plainConfig())
      let logicalSlot = await logicalConn.createReplicationSlot(
        "test_logical_read_e2e", "pgoutput", temporary = true
      )
      var logicalRaised = false
      try:
        discard await replConn.readReplicationSlot(logicalSlot.slotName)
      except PgQueryError:
        logicalRaised = true
      doAssert logicalRaised, "logical slot should raise PgQueryError"

      await logicalConn.close()
      await replConn.close()

    waitFor t()
