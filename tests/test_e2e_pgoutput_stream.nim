## pgoutput proto_version 2 streaming against a live PostgreSQL (16+ for
## ``debug_logical_replication_streaming``). Transactions are written before
## START unless a test says otherwise, so the WAL fixes the stream's order.
##
## With immediate streaming, any change queued past the start position (an
## autovacuum's catalog update included) streams whatever transaction is
## open, and other transactions add empty blocks and commits of their own.
## Tests therefore pick out their own transactions by the rows they insert.

import std/[unittest, strutils]

import ../async_postgres/[async_backend, pg_replication, pg_connection, pg_types]
import ../async_postgres/pg_connection/simple_query

import e2e_common

const
  ImmediateStreaming = "-c debug_logical_replication_streaming=immediate"
  SmallWorkMem = "-c logical_decoding_work_mem=64kB"

proc replConfig(startupOptions = ""): ConnConfig =
  result = plainConfig()
  if startupOptions.len > 0:
    result.extraParams.add(("options", startupOptions))

proc streamOptions(pub: string): seq[(string, string)] =
  @{"proto_version": "2", "publication_names": pub, "streaming": "on"}

proc exec(conn: PgConnection, sql: string) {.async.} =
  discard await conn.simpleQuery(sql, seconds(10))

proc insertedId(m: PgOutputMessage): int =
  parseInt(m.insert.newTuple[0].toString())

type TxnTracker = object
  ## Finds the transaction that inserted a given id, streamed or not.
  plainXid: int32
  xidOf: seq[(int, int32)]

proc track(t: var TxnTracker, m: PgOutputMessage) =
  case m.kind
  of pomkBegin:
    t.plainXid = m.begin.xid
  of pomkInsert:
    t.xidOf.add((m.insertedId, if m.streamXid != 0: m.streamXid else: t.plainXid))
  else:
    discard

proc xidOf(t: TxnTracker, id: int): int32 =
  for (i, x) in t.xidOf:
    if i == id:
      return x

proc commits(t: TxnTracker, m: PgOutputMessage, id: int): bool =
  ## Whether `m` commits the transaction that inserted `id`.
  let x = t.xidOf(id)
  if x == 0:
    return false
  case m.kind
  of pomkCommit:
    t.plainXid == x
  of pomkStreamCommit:
    m.streamCommit.xid == x
  else:
    false

proc streamUntilCommitOf(
    repl: PgConnection, slot, pub: string, id: int, autoConfirm = false
): Future[tuple[msgs: seq[PgOutputMessage], tracker: TxnTracker]] {.async.} =
  ## Decode the stream up to the commit of the transaction that inserted `id`,
  ## returning the messages through that commit.
  var d: PgOutputDecoder
  var msgs: seq[PgOutputMessage]
  var t: TxnTracker
  var done = false
  let cb = makeReplicationCallback:
    if msg.kind == rmkXLogData and not done:
      let m = d.decode(msg.xlogData)
      msgs.add(m)
      t.track(m)
      if t.commits(m, id):
        done = true
        await repl.stopReplication()
  await repl.startReplication(
    slot,
    InvalidLsn,
    options = streamOptions(pub),
    autoConfirm = autoConfirm,
    callback = cb,
  )
  return (msgs, t)

proc kinds(msgs: seq[PgOutputMessage]): seq[PgOutputMessageKind] =
  for m in msgs:
    result.add(m.kind)

proc idsIn(msgs: seq[PgOutputMessage], xid: int32): seq[int] =
  for m in msgs:
    if m.kind == pomkInsert and m.streamXid == xid:
      result.add(m.insertedId)

proc setupTable(writer: PgConnection, name: string) {.async.} =
  await writer.exec("DROP PUBLICATION IF EXISTS " & name & "_pub")
  await writer.exec("DROP TABLE IF EXISTS " & name)
  await writer.exec("CREATE TABLE " & name & " (id int PRIMARY KEY, v text)")
  await writer.exec("CREATE PUBLICATION " & name & "_pub FOR TABLE " & name)

proc dropTable(writer: PgConnection, name: string) {.async.} =
  await writer.exec("DROP PUBLICATION " & name & "_pub")
  await writer.exec("DROP TABLE " & name)

proc dropSlotIfExists(writer: PgConnection, slot: string) {.async.} =
  await writer.exec(
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots " &
      "WHERE slot_name = '" & slot & "'"
  )

suite "E2E: pgoutput streaming":
  test "a streamed transaction arrives in blocks and its Stream Commit is confirmed":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      await writer.setupTable("ps_t1")
      let repl = await connectReplication(replConfig(ImmediateStreaming))
      discard await repl.createReplicationSlot("ps_slot1", temporary = true)
      await writer.exec(
        "BEGIN; INSERT INTO ps_t1 VALUES (1, 'a'); " &
          "INSERT INTO ps_t1 VALUES (2, 'b'); COMMIT"
      )

      var commitStart = InvalidLsn
      var commit: StreamCommitMessage
      var d: PgOutputDecoder
      var tr: TxnTracker
      var msgs: seq[PgOutputMessage]
      let cb = makeReplicationCallback:
        if msg.kind == rmkXLogData and commitStart == InvalidLsn:
          let m = d.decode(msg.xlogData)
          msgs.add(m)
          tr.track(m)
          if tr.commits(m, 2):
            commit = m.streamCommit
            commitStart = msg.xlogData.startLsn
            await repl.stopReplication()
      await repl.startReplication(
        "ps_slot1",
        InvalidLsn,
        options = streamOptions("ps_t1_pub"),
        autoConfirm = true,
        callback = cb,
      )

      let ks = kinds(msgs)
      doAssert pomkBegin notin ks, $ks
      doAssert commit.endLsn == commitStart
      for m in msgs:
        if m.kind == pomkInsert:
          doAssert m.streamXid == commit.xid
          doAssert m.changeXid == commit.xid
          doAssert m.insert.relation.name == "ps_t1"
      doAssert idsIn(msgs, commit.xid) == @[1, 2]

      let res = await writer.simpleQuery(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots " &
          "WHERE slot_name = 'ps_slot1'"
      )
      doAssert parseLsn(res[0].rows[0].getStr(0)) == commitStart
      await repl.close()
      await writer.dropTable("ps_t1")
      await writer.close()

    waitFor t()

  test "aborted transactions and subtransactions arrive as Stream Abort":
    proc t() {.async.} =
      let writer = await connect(plainConfig())
      await writer.setupTable("ps_t2")
      let repl = await connectReplication(replConfig(ImmediateStreaming))
      discard await repl.createReplicationSlot("ps_slot2", temporary = true)
      await writer.exec(
        "BEGIN; INSERT INTO ps_t2 VALUES (10); SAVEPOINT sp; " &
          "INSERT INTO ps_t2 VALUES (11); ROLLBACK TO sp; " &
          "INSERT INTO ps_t2 VALUES (12); COMMIT"
      )
      await writer.exec("BEGIN; INSERT INTO ps_t2 VALUES (20); ROLLBACK")
      await writer.exec("INSERT INTO ps_t2 VALUES (30)")

      let (msgs, tr) = await repl.streamUntilCommitOf("ps_slot2", "ps_t2_pub", 30)
      let x = tr.xidOf(10)
      let y = tr.xidOf(20)
      var subXidOf11 = 0'i32
      var subAborts, topAborts: seq[StreamAbortMessage]
      for m in msgs:
        if m.kind == pomkInsert and m.insertedId == 11:
          subXidOf11 = m.changeXid
          doAssert m.streamXid == x and m.changeXid != x
        elif m.kind == pomkStreamAbort:
          if m.streamAbort.xid == x:
            subAborts.add(m.streamAbort)
          elif m.streamAbort.xid == y:
            topAborts.add(m.streamAbort)
      doAssert subAborts.len == 1, $kinds(msgs)
      doAssert subAborts[0].isSubTransactionAbort
      doAssert subAborts[0].subXid == subXidOf11
      doAssert topAborts.len == 1, $kinds(msgs)
      doAssert not topAborts[0].isSubTransactionAbort
      doAssert topAborts[0].abortLsn == InvalidLsn # not parallel
      await repl.close()
      await writer.dropTable("ps_t2")
      await writer.close()

    waitFor t()

  test "other transactions arrive between a streamed transaction's blocks":
    proc t() {.async.} =
      let w1 = await connect(plainConfig())
      let w2 = await connect(plainConfig())
      await w1.setupTable("ps_t3")
      let repl = await connectReplication(replConfig(ImmediateStreaming))
      discard await repl.createReplicationSlot("ps_slot3", temporary = true)
      await w1.exec("BEGIN")
      await w1.exec("INSERT INTO ps_t3 VALUES (40)")
      await w2.exec("INSERT INTO ps_t3 VALUES (41)")
      await w1.exec("INSERT INTO ps_t3 VALUES (42)")
      await w1.exec("COMMIT")

      let (msgs, tr) = await repl.streamUntilCommitOf("ps_slot3", "ps_t3_pub", 42)
      let t1 = tr.xidOf(40)
      let t2 = tr.xidOf(41)
      doAssert t1 != 0 and t2 != 0 and t1 != t2
      doAssert tr.xidOf(42) == t1
      # T2's commit lies between T1's two changes.
      var order: seq[string]
      for m in msgs:
        if m.kind == pomkInsert:
          order.add($m.insertedId)
        elif m.kind == pomkStreamCommit and m.streamCommit.xid == t2:
          order.add("c2")
      doAssert order == @["40", "41", "c2", "42"], $order
      await repl.close()
      await w1.dropTable("ps_t3")
      await w1.close()
      await w2.close()

    waitFor t()

proc resendAfterReconnect(
    addChange: bool, secondOptions: string
): Future[tuple[msgs: seq[PgOutputMessage], tracker: TxnTracker]] {.async.} =
  ## Stream T1's first change (id 50), confirm past it with T2's Stream
  ## Commit, then commit T1 (adding id 52 first when `addChange`) and read it
  ## on a new connection, started with `secondOptions`.
  const slot = "ps_resend_slot"
  let w1 = await connect(plainConfig())
  let w2 = await connect(plainConfig())
  await w1.setupTable("ps_t4")
  await w1.dropSlotIfExists(slot)
  var repl1, repl2: PgConnection
  var dropped = false
  try:
    repl1 = await connectReplication(replConfig(ImmediateStreaming))
    discard await repl1.createReplicationSlot(slot)
    await w1.exec("BEGIN")
    await w1.exec("INSERT INTO ps_t4 VALUES (50)")

    var d: PgOutputDecoder
    var tr: TxnTracker
    var t2Written, done = false
    let cb = makeReplicationCallback:
      if msg.kind == rmkXLogData and not done:
        let m = d.decode(msg.xlogData)
        tr.track(m)
        if m.kind == pomkStreamStop and not t2Written and tr.xidOf(50) == m.streamXid:
          t2Written = true
          await w2.exec("INSERT INTO ps_t4 VALUES (51)")
        elif tr.commits(m, 51):
          done = true
          await repl1.stopReplication()
    await repl1.startReplication(
      slot,
      InvalidLsn,
      options = streamOptions("ps_t4_pub"),
      autoConfirm = true,
      callback = cb,
    )
    await repl1.close()

    if addChange:
      await w1.exec("INSERT INTO ps_t4 VALUES (52)")
    await w1.exec("COMMIT")

    # A connection that streamed cannot START logical replication again.
    repl2 = await connectReplication(replConfig(secondOptions))
    result = await repl2.streamUntilCommitOf(slot, "ps_t4_pub", 50, autoConfirm = true)
    await repl2.dropReplicationSlot(slot, wait = true)
    dropped = true
    await repl2.close()
  finally:
    if not dropped:
      # A permanent slot left behind holds WAL on the shared server.
      for c in [repl1, repl2]:
        if c != nil:
          await c.close()
      try:
        await w2.dropSlotIfExists(slot)
      except CatchableError:
        discard # still active; the next run drops it
  await w1.dropTable("ps_t4")
  await w1.close()
  await w2.close()

suite "E2E: pgoutput streaming after a reconnect":
  test "a change after the confirmed position re-streams from the first segment":
    let (msgs, tr) = waitFor resendAfterReconnect(true, ImmediateStreaming)
    let t1 = tr.xidOf(50)
    var first = true
    for m in msgs:
      if m.kind == pomkStreamStart and m.streamStart.xid == t1:
        doAssert m.streamStart.firstSegment == first
        first = false
    doAssert not first, $kinds(msgs)
    doAssert idsIn(msgs, t1) == @[50, 52]
    doAssert msgs[^1].kind == pomkStreamCommit

  test "no change after the confirmed position re-sends as Begin ... Commit":
    # Default work_mem: no other change can stream T1 meanwhile.
    let (msgs, tr) = waitFor resendAfterReconnect(false, "")
    let ks = kinds(msgs)
    doAssert pomkStreamStart notin ks, $ks
    doAssert msgs[^1].kind == pomkCommit, $ks
    doAssert tr.xidOf(50) != 0
    var ids: seq[int]
    for m in msgs:
      if m.kind == pomkInsert:
        ids.add(m.insertedId)
    doAssert ids == @[50]

proc relationAfterConcurrentDdl(
    schema, ddl: string, cols: seq[string]
): Future[tuple[t4: PgOutputMessage, t1Streamed: bool]] {.async.} =
  ## T1 streams changes to `schema`.t and leaves its tail to an unpublished
  ## table, `ddl` runs, T2 re-sends t, T1 commits, then T4 changes t. Returns
  ## T4's Insert. PostgreSQL also hands T3's invalidation to T1 (in progress),
  ## so it re-sends t before T4 as well; either way T4 must see the new t.
  let w1 = await connect(plainConfig())
  let w2 = await connect(plainConfig())
  let pub = schema & "_pub"
  await w1.exec("DROP PUBLICATION IF EXISTS " & pub)
  await w1.exec("DROP SCHEMA IF EXISTS " & schema & " CASCADE")
  await w1.exec("DROP SCHEMA IF EXISTS " & schema & "2 CASCADE")
  await w1.exec("CREATE SCHEMA " & schema)
  await w1.exec("CREATE TABLE " & schema & ".t (a int PRIMARY KEY, b int, c int)")
  await w1.exec("CREATE TABLE " & schema & ".other (a int)")
  await w1.exec("CREATE PUBLICATION " & pub & " FOR TABLE " & schema & ".t")
  let repl = await connectReplication(replConfig(SmallWorkMem))
  discard await repl.createReplicationSlot(schema & "_slot", temporary = true)

  await w1.exec("BEGIN")
  await w1.exec(
    "INSERT INTO " & schema & ".t SELECT g, g, g FROM generate_series(1, 5000) g"
  )
  # Streamed past the work_mem limit, so T1's last block holds no change to t.
  await w1.exec("INSERT INTO " & schema & ".other SELECT generate_series(1, 5000)")
  await w2.exec(ddl) # T3: must not wait on T1's locks
  let t =
    if "RENAME" in ddl:
      schema & "2.t"
    else:
      schema & ".t"
  proc insertRow(id: int): string =
    "INSERT INTO " & t & " (" & cols.join(", ") & ") VALUES (" & $id &
      (if cols.len == 2: ", 1)" else: ", 1, 1)")

  await w2.exec(insertRow(100001)) # T2
  await w1.exec("COMMIT")
  await w2.exec(insertRow(100002)) # T4

  let (msgs, tr) = await repl.streamUntilCommitOf(schema & "_slot", pub, 100002)
  result.t1Streamed = tr.xidOf(1) != 0 and msgs.idsIn(tr.xidOf(1)).len == 5000
  for m in msgs:
    if m.kind == pomkInsert and m.insertedId == 100002:
      result.t4 = m
  await repl.close()
  await w1.exec("DROP PUBLICATION " & pub)
  await w1.exec("DROP SCHEMA IF EXISTS " & schema & " CASCADE")
  await w1.exec("DROP SCHEMA IF EXISTS " & schema & "2 CASCADE")
  await w1.close()
  await w2.close()

suite "E2E: pgoutput streaming and concurrent schema changes":
  test "a schema renamed under a streamed transaction stays renamed":
    let r = waitFor relationAfterConcurrentDdl(
      "ps_rn", "ALTER SCHEMA ps_rn RENAME TO ps_rn2", @["a", "b", "c"]
    )
    doAssert r.t1Streamed
    doAssert r.t4.kind == pomkInsert
    doAssert r.t4.insert.relation.namespace == "ps_rn2"

  test "a column list changed under a streamed transaction stays changed":
    let r = waitFor relationAfterConcurrentDdl(
      "ps_cl", "ALTER PUBLICATION ps_cl_pub SET TABLE ps_cl.t (a, b)", @["a", "b"]
    )
    doAssert r.t1Streamed
    doAssert r.t4.kind == pomkInsert
    doAssert r.t4.insert.relation.columns.len == 2
    doAssert r.t4.insert.newTuple.len == 2
