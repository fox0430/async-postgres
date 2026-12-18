import std/[unittest, options, importutils, deques, tables]
from std/times import dateTime, mJan, utc

import
  ../async_postgres/[
    async_backend, pg_protocol, pg_types, pg_client, pg_pool, pg_connection,
    pg_advisory_lock,
  ]

from ../async_postgres/pg_connection/types import timeZoneChanged, RecvBufKeepCap

import e2e_common

privateAccess(PgPool)
privateAccess(PgConnection)

proc settles(pool: PgPool, idle, active: int): Future[bool] {.async.} =
  ## Whether the counts reach `idle` (negative: any) / `active` within 5 s: a
  ## release resets in the background before the conn parks.
  proc done(): bool =
    (idle < 0 or pool.idleCount == idle) and pool.activeCount == active

  let deadline = Moment.now() + seconds(5)
  while not done() and Moment.now() < deadline:
    await sleepAsync(milliseconds(5))
  return done()

suite "E2E: Connection Pool":
  test "basic acquire and release":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      let conn = await pool.acquire()
      doAssert conn.state == csReady
      conn.release()
      await pool.close()

    waitFor t()

  test "withConnection template":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      pool.withConnection(conn):
        let results = await conn.simpleQuery("SELECT 1")
        doAssert results.len == 1
      await pool.close()

    waitFor t()

  test "multiple concurrent acquires":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      let c1 = await pool.acquire()
      let c2 = await pool.acquire()
      let c3 = await pool.acquire()
      doAssert c1.state == csReady
      doAssert c2.state == csReady
      doAssert c3.state == csReady
      c1.release()
      c2.release()
      c3.release()
      await pool.close()

    waitFor t()

  test "maxLifetime recycles connections":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 3,
          maxLifetime: milliseconds(250),
          maintenanceInterval: milliseconds(50),
        )
      )

      # Get the initial connection and remember its pid
      let conn1 = await pool.acquire()
      let pid1 = conn1.pid
      doAssert conn1.state == csReady
      conn1.release()

      # Wait for maxLifetime to expire
      await sleepAsync(milliseconds(300))

      # Maintenance should have closed the expired connection
      # Next acquire should create a new one
      let conn2 = await pool.acquire()
      doAssert conn2.state == csReady
      # The new connection should be different (different pid from server)
      doAssert conn2.pid != pid1
      conn2.release()

      await pool.close()

    waitFor t()

  test "idleTimeout removes unused connections":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 0,
          maxSize: 3,
          idleTimeout: milliseconds(100),
          maintenanceInterval: milliseconds(50),
        )
      )

      # Create and release a connection so it sits idle
      let conn = await pool.acquire()
      doAssert conn.state == csReady
      conn.release()

      # Wait for idleTimeout + maintenance cycle
      await sleepAsync(milliseconds(250))

      # Pool should have cleaned up idle connections
      doAssert pool.idleCount == 0

      await pool.close()

    waitFor t()

  test "idleTimeout respects minSize":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 2,
          maxSize: 3,
          idleTimeout: milliseconds(100),
          maintenanceInterval: milliseconds(50),
        )
      )

      # Create 3 connections and release them all
      let c1 = await pool.acquire()
      let c2 = await pool.acquire()
      let c3 = await pool.acquire()
      c1.release()
      c2.release()
      c3.release()
      doAssert await pool.settles(idle = 3, active = 0)

      # Wait for idleTimeout + maintenance cycles
      await sleepAsync(milliseconds(250))

      # Should shrink to minSize, not below
      doAssert pool.idleCount == 2

      await pool.close()

    waitFor t()

  test "acquire skips expired connections without waiting for maintenance":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 3,
          maxLifetime: milliseconds(150),
          maintenanceInterval: seconds(60), # long interval so maintenance won't run
        )
      )

      let conn1 = await pool.acquire()
      let pid1 = conn1.pid
      conn1.release()

      # Wait for maxLifetime to expire
      await sleepAsync(milliseconds(200))

      # Maintenance hasn't run (60s interval), but acquire should skip expired
      let conn2 = await pool.acquire()
      doAssert conn2.state == csReady
      doAssert conn2.pid != pid1
      conn2.release()

      await pool.close()

    waitFor t()

  test "recycled connection is fully functional":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 3,
          maxLifetime: milliseconds(150),
          maintenanceInterval: milliseconds(50),
        )
      )

      let conn1 = await pool.acquire()
      conn1.release()

      # Wait for maxLifetime to expire and maintenance to clean up
      await sleepAsync(milliseconds(250))

      # New connection after recycle should execute queries correctly
      pool.withConnection(conn):
        let res = await conn.simpleQuery("SELECT 42 AS answer")
        doAssert res.len == 1
        doAssert res[0].rows[0][0].get().toString() == "42"

      await pool.close()

    waitFor t()

  test "released connection is reused":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 0,
          maxSize: 3,
          idleTimeout: minutes(10),
          maintenanceInterval: seconds(30),
        )
      )

      let conn1 = await pool.acquire()
      let pid1 = conn1.pid
      conn1.release()

      # Once its reset ends, a re-acquire should return the same connection
      doAssert await pool.settles(idle = 1, active = 0)
      let conn2 = await pool.acquire()
      doAssert conn2.pid == pid1
      conn2.release()

      await pool.close()

    waitFor t()

suite "E2E: Pool receive buffer":
  test "a release after a large result frees the receive buffer":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 0, maxSize = 1))
      defer:
        await pool.close()

      let conn = await pool.acquire()
      let big = await conn.queryValue(string, "SELECT repeat('x', 2000000)")
      doAssert big.len == 2_000_000
      doAssert conn.recvBuf.capacity > RecvBufKeepCap
      conn.release()
      # Parks after the background reset.
      doAssert await pool.settles(idle = 1, active = 0)
      doAssert conn.recvBuf.capacity <= RecvBufKeepCap

    waitFor t()

suite "E2E: resetQuery timeout":
  test "hung resetQuery is bounded by resetQueryTimeout and connection is discarded":
    # Simulate a server-side hang during the release-path reset by pointing
    # resetQuery at pg_sleep. Without a timeout, the release blocks forever
    # and starves the pool; with resetQueryTimeout set, the reset raises,
    # the connection is closed, and the release completes.
    proc t() {.async.} =
      let cfg = initPoolConfig(
        plainConfig(),
        minSize = 0,
        maxSize = 1,
        resetQuery = "SELECT pg_sleep(30)",
        resetQueryTimeout = milliseconds(200),
      )
      let pool = await newPool(cfg)
      defer:
        await pool.close()

      let closeBefore = pool.metrics.closeCount
      pool.withConnection(conn):
        discard await conn.simpleQuery("SELECT 1")
      # resetSession hit the timeout, poisoned the connection, and tracedClose
      # discarded it — nothing returned to idle.
      doAssert await pool.settles(idle = 0, active = 0)
      doAssert pool.metrics.closeCount - closeBefore == 1

      # A follow-up acquire opens a fresh conn instead of blocking on the
      # (now-drained) idle queue behind a stuck reset.
      pool.withConnection(conn2):
        let r = await conn2.simpleQuery("SELECT 2")
        doAssert r.len == 1

    waitFor t()

  test "advisory unlock during reset is bounded by resetQueryTimeout":
    # sessionLockDirty forces pg_advisory_unlock_all() during resetSession.
    # With a lock_timeout of 0 the unlock itself cannot hang, so we use a
    # short resetQueryTimeout only to prove it plumbs through; a real hang
    # would surface identically.
    proc t() {.async.} =
      let cfg = initPoolConfig(
        plainConfig(), minSize = 0, maxSize = 1, resetQueryTimeout = milliseconds(500)
      )
      let pool = await newPool(cfg)
      defer:
        await pool.close()

      pool.withConnection(conn):
        await conn.advisoryLock(73101'i64)
      doAssert await pool.settles(idle = 1, active = 0)
      # Re-acquire the same conn (minSize=0, maxSize=1) and verify unlock ran.
      pool.withConnection(conn2):
        doAssert conn2.heldSessionLocks == 0

    waitFor t()

suite "E2E: Pool default session reset":
  proc scalar(conn: PgConnection, sql: string): Future[string] {.async.} =
    let res = await conn.simpleQuery(sql)
    return res[0].rows[0][0].get().toString()

  proc dirtySession(conn: PgConnection) {.async.} =
    ## Leave every kind of state the default reset clears.
    discard await conn.simpleExec("SET search_path = reset_probe")
    discard await conn.simpleExec("CREATE TEMP TABLE reset_probe_t (x int)")
    discard await conn.simpleExec("CREATE TEMP SEQUENCE reset_probe_s")
    discard await conn.simpleExec("SELECT nextval('reset_probe_s')")
    discard await conn.simpleExec("LISTEN reset_probe_ch")
    discard await conn.simpleExec("SELECT pg_advisory_lock(73519)")
    discard await conn.simpleExec(
      "BEGIN; DECLARE reset_probe_c CURSOR WITH HOLD FOR SELECT 1; COMMIT"
    )
    # Last: the role may lack what the statements above need.
    discard await conn.simpleExec("SET ROLE pg_read_all_data")

  proc checkClean(conn: PgConnection) {.async.} =
    doAssert (await conn.scalar("SELECT current_user")) == PgUser
    doAssert (await conn.scalar("SHOW search_path")) == "\"$user\", public"
    doAssert (await conn.scalar("SELECT to_regclass('pg_temp.reset_probe_t') IS NULL")) ==
      "t"
    doAssert (await conn.scalar("SELECT count(*) FROM pg_listening_channels()")) == "0"
    doAssert (
      await conn.scalar(
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
      )
    ) == "0"
    doAssert (await conn.scalar("SELECT count(*) FROM pg_cursors")) == "0"
    var lastvalErr: ref PgQueryError
    try:
      discard await conn.simpleExec("SELECT lastval()")
    except PgQueryError as e:
      lastvalErr = e
    doAssert lastvalErr != nil, "lastval() must find no sequence used in the session"

  test "a borrower's session state does not reach the next one":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 0, maxSize = 1))
      defer:
        await pool.close()

      pool.withConnection(c1):
        await c1.dirtySession()
      pool.withConnection(c2):
        await c2.checkClean()
      doAssert pool.metrics.createCount == 1
      doAssert pool.metrics.closeCount == 0

    waitFor t()

  test "a raw release resets the session too":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 0, maxSize = 1))
      defer:
        await pool.close()

      let c1 = await pool.acquire()
      await c1.dirtySession()
      c1.release()
      let c2 = await pool.acquire()
      doAssert c2 == c1
      await c2.checkClean()
      await pool.resetSessionAndRelease(c2)
      doAssert pool.metrics.createCount == 1

    waitFor t()

  test "the reset runs in a read-only session":
    proc t() {.async.} =
      var connCfg = plainConfig()
      connCfg.extraParams.add(("default_transaction_read_only", "on"))
      let pool = await newPool(initPoolConfig(connCfg, minSize = 0, maxSize = 1))
      defer:
        await pool.close()

      pool.withConnection(c1):
        discard await c1.simpleExec("SET search_path = reset_probe")
      pool.withConnection(c2):
        doAssert (await c2.scalar("SHOW search_path")) == "\"$user\", public"
        doAssert (await c2.scalar("SHOW default_transaction_read_only")) == "on"
      doAssert pool.metrics.closeCount == 0

    waitFor t()

  test "a search_path shadowing pg_advisory_unlock_all keeps no lock":
    proc t() {.async.} =
      let admin = await connect(plainConfig())
      defer:
        discard await admin.simpleExec("DROP SCHEMA IF EXISTS reset_shadow CASCADE")
        await admin.close()
      discard await admin.simpleExec(
        "DROP SCHEMA IF EXISTS reset_shadow CASCADE; CREATE SCHEMA reset_shadow; " &
          "CREATE FUNCTION reset_shadow.pg_advisory_unlock_all() RETURNS void " &
          "LANGUAGE sql AS ''"
      )
      var connCfg = plainConfig()
      # An explicitly listed pg_catalog is searched in order, after the shadow.
      connCfg.extraParams.add(("search_path", "reset_shadow, pg_catalog"))
      for (resetQuery, unlockInBody) in [
        (DefaultResetQuery, false), ("", false), ("", true)
      ]:
        let pool = await newPool(
          initPoolConfig(connCfg, minSize = 0, maxSize = 1, resetQuery = resetQuery)
        )
        try:
          pool.withConnection(c1):
            doAssert (
              await c1.scalar(
                "SELECT pronamespace::regnamespace FROM pg_proc " &
                  "WHERE oid = 'pg_advisory_unlock_all()'::regprocedure"
              )
            ) == "reset_shadow"
            await c1.advisoryLock(73520'i64)
            if unlockInBody:
              await c1.advisoryUnlockAll()
          pool.withConnection(c2):
            doAssert (
              await c2.scalar(
                "SELECT count(*) FROM pg_locks " &
                  "WHERE locktype = 'advisory' AND pid = pg_backend_pid()"
              )
            ) == "0", resetQuery & " " & $unlockInBody
          doAssert pool.metrics.createCount == 1
        finally:
          await pool.close()

    waitFor t()

suite "E2E: resetQuery and the statement cache":
  test "the cache survives a resetQuery unless it drops the statements":
    # Clearing it after every resetQuery left RESET ALL sessions holding one
    # forgotten server-side statement per release.
    proc t() {.async.} =
      for (resetQuery, kept) in [
        (DefaultResetQuery, true), ("RESET ALL", true), ("DISCARD ALL", false)
      ]:
        let pool = await newPool(
          initPoolConfig(
            plainConfig(), minSize = 0, maxSize = 1, resetQuery = resetQuery
          )
        )
        for _ in 0 ..< 3:
          pool.withConnection(conn):
            doAssert (await conn.query("SELECT 1")).rows[0].getInt(0) == 1
        pool.withConnection(conn):
          doAssert ("SELECT 1" in conn.stmtCache) == kept
          let server = (
            await conn.simpleQuery("SELECT count(*)::int FROM pg_prepared_statements")
          )[0].rows[0].getInt(0)
          doAssert server == conn.stmtCache.len
        await pool.close()

    waitFor t()

suite "E2E: statement cache invalidation retry":
  # Drops the session's prepared statements without a reset tag: the block
  # reports DO, as a function running DEALLOCATE ALL reports SELECT.
  const dropStmtsSql = "DO $$ BEGIN EXECUTE 'DEALLOCATE ALL'; END $$"

  test "a resetQuery that deallocates inside a function costs no borrower error":
    # A DEALLOCATE ALL inside a function sends no reset tag, so the next
    # cache-hit Bind fails with 26000. That failure drops the whole cache, so
    # within a pass only the last borrow -- the one repeating a statement an
    # earlier borrow cached -- hits. The op is re-issued once from Parse
    # instead of surfacing the error; without the retry that borrow raises.
    proc t() {.async.} =
      let pool = await newPool(
        initPoolConfig(
          plainConfig(), minSize = 0, maxSize = 1, resetQuery = dropStmtsSql
        )
      )
      defer:
        await pool.close()
      for _ in 0 ..< 4:
        pool.withConnection(conn):
          doAssert (await conn.query("SELECT 1")).rows[0].getInt(0) == 1
        pool.withConnection(conn2):
          discard await conn2.exec("SELECT 2")
        pool.withConnection(conn3):
          var seen = 0
          let n = await conn3.queryEach(
            "SELECT 3",
            callback = proc(row: Row) =
              doAssert row.getInt(0) == 3
              inc seen
            ,
          )
          doAssert n == 1
          doAssert seen == 1
        pool.withConnection(conn4):
          doAssert (await conn4.query("SELECT $1", @[toPgParamInline(4'i32)])).rows[0].getInt(
            0
          ) == 4
        pool.withConnection(conn5):
          discard await conn5.exec("SELECT $1", @[toPgParamInline(5'i32)])

    waitFor t()

  test "every extended path re-issues a dropped cache-hit statement once":
    # Each op first caches its own statement, then the session's statements
    # are dropped with no reset tag, then the same op runs again as a cache
    # hit: its 26000 must be re-issued from Parse, under a fresh name, instead
    # of reaching the caller.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      defer:
        await conn.close()

      template rerunAfterDrop(sql: string, op: untyped) =
        block:
          op
        let cachedName = conn.stmtCache[sql].name
        discard await conn.simpleExec(dropStmtsSql)
        doAssert conn.stmtCache[sql].name == cachedName, sql
        block:
          op
        doAssert conn.stmtCache[sql].name != cachedName, sql

      rerunAfterDrop("SELECT 1"):
        doAssert (await conn.query("SELECT 1")).rows[0].getInt(0) == 1
      rerunAfterDrop("SELECT $1"):
        doAssert (await conn.query("SELECT $1", @[toPgParamInline(1'i32)])).rows[0].getInt(
          0
        ) == 1
      rerunAfterDrop("SELECT 2"):
        discard await conn.exec("SELECT 2")
      rerunAfterDrop("SELECT $1"):
        discard await conn.exec("SELECT $1", @[toPgParamInline(2'i32)])
      rerunAfterDrop("SELECT 3"):
        var seen = 0
        let n = await conn.queryEach(
          "SELECT 3",
          callback = proc(row: Row) =
            doAssert row.getInt(0) == 3
            inc seen
          ,
        )
        doAssert n == 1
        doAssert seen == 1

      let server = (
        await conn.simpleQuery("SELECT count(*)::int FROM pg_prepared_statements")
      )[0].rows[0].getInt(0)
      doAssert server == conn.stmtCache.len

    waitFor t()

  test "a pipeline surfaces a dropped cache hit's 26000 instead of re-issuing":
    # Every op is sent before the first reply, so each cache hit of the batch
    # Binds a dropped statement: executeIsolated reports a 26000 per hit (a
    # miss still runs) and execute fails the batch.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      defer:
        await conn.close()

      for sql in ["SELECT 1", "SELECT 2"]:
        discard await conn.query(sql)
      discard await conn.simpleExec(dropStmtsSql)
      let p = newPipeline(conn)
      p.addQuery("SELECT 1")
      p.addQuery("SELECT 3")
      p.addQuery("SELECT 2")
      let ir = await p.executeIsolated()
      for i in [0, 2]:
        doAssert ir.errors[i] != nil
        doAssert (ref PgQueryError)(ir.errors[i]).sqlState == "26000"
      doAssert ir.errors[1] == nil
      doAssert ir.results[1].queryResult.rows[0].getInt(0) == 3

      for sql in ["SELECT 1", "SELECT 2"]:
        discard await conn.query(sql)
      discard await conn.simpleExec(dropStmtsSql)
      let p2 = newPipeline(conn)
      p2.addQuery("SELECT 1")
      p2.addQuery("SELECT 2")
      var saw26000 = false
      try:
        discard await p2.execute()
      except PgQueryError as e:
        saw26000 = e.sqlState == "26000"
      doAssert saw26000

    waitFor t()

  test "a 26000 inside a transaction still surfaces instead of retrying":
    # Re-issuing inside a transaction would run on an aborted transaction, so
    # the 26000 must reach the caller. Each path gets its own transaction:
    # the first failure aborts it and drops the cache, so the next path
    # repopulates the cache first.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      defer:
        await conn.close()

      template rerunInTxAfterDrop(op: untyped) =
        block:
          op
        discard await conn.simpleExec("BEGIN")
        discard await conn.simpleExec(dropStmtsSql)
        var saw26000 = false
        try:
          op
        except PgQueryError as e:
          saw26000 = e.sqlState == "26000"
        doAssert saw26000
        discard await conn.simpleExec("ROLLBACK")

      rerunInTxAfterDrop:
        discard await conn.query("SELECT 1")
      rerunInTxAfterDrop:
        discard await conn.exec("SELECT 2")
      rerunInTxAfterDrop:
        discard await conn.queryEach(
          "SELECT 3",
          callback = proc(row: Row) =
            doAssert row.getInt(0) == 3
          ,
        )
      rerunInTxAfterDrop:
        discard await conn.query("SELECT $1", @[toPgParamInline(4'i32)])
      rerunInTxAfterDrop:
        discard await conn.exec("SELECT $1", @[toPgParamInline(5'i32)])

    waitFor t()

  test "an Execute-phase 26000 is not re-issued and keeps the cache":
    # A 26000 raised by the statement itself must surface once per path: Bind
    # already completed, so Execute may have run side effects. A session-local
    # sequence pins the execution counts: each pair of calls must advance it
    # by exactly two, not three. The statement bound, so the cache survives.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      defer:
        await conn.close()
      discard await conn.simpleExec("CREATE TEMP SEQUENCE exec_phase_seq")
      for sig in ["", "x int"]:
        discard await conn.simpleExec(
          "CREATE FUNCTION pg_temp.exec_phase_26000(" & sig & ") RETURNS void AS " &
            "$$ BEGIN PERFORM nextval('exec_phase_seq'); " &
            "RAISE EXCEPTION 'boom' USING ERRCODE = '26000'; END $$ LANGUAGE plpgsql"
        )
      discard await conn.query("SELECT 1")

      template runTwiceExpecting26000(op: untyped) =
        for _ in 0 ..< 2:
          var saw26000 = false
          try:
            op
          except PgQueryError as e:
            saw26000 = e.sqlState == "26000"
          doAssert saw26000

      runTwiceExpecting26000:
        discard await conn.query("SELECT pg_temp.exec_phase_26000()")
      runTwiceExpecting26000:
        discard await conn.exec("SELECT pg_temp.exec_phase_26000()")
      var seen = 0
      runTwiceExpecting26000:
        discard await conn.queryEach(
          "SELECT pg_temp.exec_phase_26000()",
          callback = proc(row: Row) =
            inc seen
          ,
        )
      doAssert seen == 0
      runTwiceExpecting26000:
        discard await conn.query(
          "SELECT pg_temp.exec_phase_26000($1)", @[toPgParamInline(1'i32)]
        )
      runTwiceExpecting26000:
        discard await conn.exec(
          "SELECT pg_temp.exec_phase_26000($1)", @[toPgParamInline(1'i32)]
        )

      let last =
        (await conn.query("SELECT last_value FROM exec_phase_seq")).rows[0].getInt(0)
      doAssert last == 10,
        "Execute-phase 26000 must not re-issue, got last_value=" & $last
      doAssert "SELECT 1" in conn.stmtCache,
        "an Execute-phase 26000 must not drop the other cached statements"

    waitFor t()

suite "E2E: Pool TimeZone":
  test "a TimeZone one borrower SETs is reset before the next":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 0, maxSize = 1))
      defer:
        await pool.close()

      let closeBefore = pool.metrics.closeCount
      pool.withConnection(conn):
        discard await conn.simpleQuery(
          "BEGIN; SET LOCAL TimeZone = 'America/New_York'; COMMIT"
        )
        doAssert not conn.timeZoneChanged
        discard await conn.simpleQuery("SET TimeZone = 'America/New_York'")
        doAssert conn.timeZoneChanged
      # Reset in place rather than discarded.
      doAssert await pool.settles(idle = 1, active = 0)
      doAssert pool.metrics.closeCount == closeBefore
      pool.withConnection(conn2):
        doAssert conn2.serverParam("TimeZone") == "UTC"
        let res = await conn2.query(
          "SELECT $1::timestamptz = '2024-01-01 01:00:00Z'",
          @[toPgParam(dateTime(2024, mJan, 1, 1, 0, 0, 0, utc()))],
        )
        doAssert res.rows[0].getBool(0)

    waitFor t()

  test "an offset-identical zone spelling costs no connection":
    proc t() {.async.} =
      # No resetQuery: its RESET ALL would put the startup spelling back.
      let pool = await newPool(
        initPoolConfig(plainConfig(), minSize = 0, maxSize = 1, resetQuery = "")
      )
      defer:
        await pool.close()

      let closeBefore = pool.metrics.closeCount
      pool.withConnection(conn):
        discard await conn.simpleQuery("SET TimeZone = 'Etc/UTC'")
        doAssert not conn.timeZoneChanged
      # Reset in place rather than discarded: a zero offset shifts no DateTime
      # param, so the spelling difference costs no round trip either.
      doAssert pool.idleCount == 1
      doAssert pool.metrics.closeCount == closeBefore
      # A raw release keeps it for the same reason.
      let borrowed = await pool.acquire()
      discard await borrowed.simpleQuery("SET TimeZone = 'Etc/UTC'")
      borrowed.release()
      doAssert pool.idleCount == 1
      doAssert pool.metrics.closeCount == closeBefore
      pool.withConnection(conn2):
        doAssert conn2.serverParam("TimeZone") == "Etc/UTC"
        let res = await conn2.query(
          "SELECT $1::timestamptz = '2024-01-01 01:00:00Z'",
          @[toPgParam(dateTime(2024, mJan, 1, 1, 0, 0, 0, utc()))],
        )
        doAssert res.rows[0].getBool(0)

    waitFor t()

  test "a resetQuery that moves TimeZone does not cost the connection":
    proc t() {.async.} =
      var cfg = plainConfig()
      cfg.extraParams = @[("TimeZone", "Asia/Tokyo")]
      let pool = await newPool(
        initPoolConfig(
          cfg,
          minSize = 0,
          maxSize = 1,
          resetQuery = "SET TimeZone = 'America/New_York'",
        )
      )
      defer:
        await pool.close()

      let closeBefore = pool.metrics.closeCount
      pool.withConnection(conn):
        discard await conn.simpleQuery("SELECT 1")
      doAssert await pool.settles(idle = 1, active = 0)
      doAssert pool.metrics.closeCount == closeBefore
      pool.withConnection(conn2):
        doAssert conn2.serverParam("TimeZone") == "Asia/Tokyo"

    waitFor t()

  test "a TimeZone=DEFAULT session is RESET to the server's zone":
    proc t() {.async.} =
      var cfg = plainConfig()
      cfg.extraParams = @[("TimeZone", "DEFAULT")]
      let pool = await newPool(initPoolConfig(cfg, minSize = 0, maxSize = 1))
      defer:
        await pool.close()

      let closeBefore = pool.metrics.closeCount
      var serverZone: string
      pool.withConnection(conn):
        serverZone = conn.serverParam("TimeZone")
        doAssert serverZone.len > 0
        discard await conn.simpleQuery("SET TimeZone = 'America/New_York'")
        doAssert conn.timeZoneChanged
      doAssert await pool.settles(idle = 1, active = 0)
      doAssert pool.metrics.closeCount == closeBefore
      pool.withConnection(conn2):
        doAssert conn2.serverParam("TimeZone") == serverZone
        let res = await conn2.simpleQuery("SHOW TimeZone")
        doAssert res[0].rows[0][0].get().toString() == serverZone

    waitFor t()

  test "a raw release resets a changed TimeZone in the background":
    proc t() {.async.} =
      for resetQuery in [DefaultResetQuery, ""]:
        let pool = await newPool(
          initPoolConfig(
            plainConfig(), minSize = 0, maxSize = 1, resetQuery = resetQuery
          )
        )
        let conn = await pool.acquire()
        discard await conn.simpleQuery("SET TimeZone = 'America/New_York'")
        conn.release()
        let deadline = Moment.now() + seconds(5)
        while pool.idleCount == 0 and Moment.now() < deadline:
          await sleepAsync(milliseconds(5))
        doAssert pool.idleCount == 1
        doAssert pool.metrics.closeCount == 0
        let again = await pool.acquire()
        doAssert again == conn
        doAssert again.serverParam("TimeZone") == "UTC"
        await pool.resetSessionAndRelease(again)
        await pool.close()

    waitFor t()

suite "E2E: Pool afterConnect":
  proc setupHook(): AfterConnectHook =
    makeAfterConnectHook:
      discard await conn.simpleExec(
        "SET statement_timeout = '4321ms'; SET TimeZone = 'Asia/Tokyo'"
      )

  proc showSetting(conn: PgConnection, name: string): Future[string] {.async.} =
    let res = await conn.simpleQuery("SHOW " & name)
    return res[0].rows[0][0].get().toString()

  test "the reset undoes the hook's SETs before the first borrower, keeping its TimeZone":
    proc t() {.async.} =
      for resetQuery in [DefaultResetQuery, "RESET ALL"]:
        var cfg = initPoolConfig(
          plainConfig(), minSize = 1, maxSize = 1, resetQuery = resetQuery
        )
        cfg.afterConnect = setupHook()
        let pool = await newPool(cfg)
        pool.withConnection(c1):
          doAssert (await c1.showSetting("statement_timeout")) == "0"
          doAssert c1.serverParam("TimeZone") == "Asia/Tokyo"
          discard await c1.simpleQuery("SET TimeZone = 'America/New_York'")
        pool.withConnection(c2):
          doAssert c2.serverParam("TimeZone") == "Asia/Tokyo"
          doAssert (await c2.showSetting("statement_timeout")) == "0"
        # The same c1 throughout: neither borrow discarded it.
        doAssert pool.metrics.createCount == 1
        doAssert pool.metrics.closeCount == 0
        await pool.close()

    waitFor t()

  test "an empty resetQuery leaves the hook's SETs to every borrower":
    proc t() {.async.} =
      var cfg = initPoolConfig(plainConfig(), minSize = 1, maxSize = 1, resetQuery = "")
      cfg.afterConnect = setupHook()
      let pool = await newPool(cfg)
      defer:
        await pool.close()

      pool.withConnection(c1):
        doAssert (await c1.showSetting("statement_timeout")) == "4321ms"
      pool.withConnection(c2):
        doAssert (await c2.showSetting("statement_timeout")) == "4321ms"
        doAssert c2.serverParam("TimeZone") == "Asia/Tokyo"

    waitFor t()

suite "E2E: Pool credentialsProvider":
  proc counting(calls: ref int, password: string): CredentialsProvider =
    makeCredentialsProvider:
      inc calls[]
      return ConnCredentials(password: password)

  proc providedConfig(provider: CredentialsProvider): ConnConfig =
    result = plainConfig()
    result.password = ""
    result.credentialsProvider = provider

  test "each connection the pool opens asks the provider":
    proc t(): Future[int] {.async.} =
      let calls = new int
      let pool = await newPool(
        initPoolConfig(
          providedConfig(counting(calls, PgPassword)), minSize = 2, maxSize = 2
        )
      )
      defer:
        await pool.close()
      pool.withConnection(conn):
        discard await conn.simpleQuery("SELECT 1")
      return calls[]

    check (waitFor t()) == 2

  test "a wrong token is no refusal: acquire fails as a connect failure":
    proc t(): Future[ref PgPoolError] {.async.} =
      let pool = await newPool(
        initPoolConfig(
          providedConfig(counting(new int, "expired")), minSize = 0, maxSize = 1
        )
      )
      defer:
        await pool.close()
      try:
        let conn = await pool.acquire()
        release(conn)
      except PgPoolError as e:
        result = e
      doAssert pool.connectRefusal == nil
      doAssert pool.metrics.refusalCount == 0

    let err = waitFor t()
    check err != nil
    check err.kind == pekConnectFailed
    check retryAdvice(err) == raUnclear

suite "E2E: Pool Extended Query":
  test "pool.exec creates table":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_eq")
      let tag = await pool.exec(
        "CREATE TABLE test_pool_eq (id serial PRIMARY KEY, name text NOT NULL)"
      )
      doAssert "CREATE TABLE" in tag
      discard await pool.exec("DROP TABLE test_pool_eq")
      await pool.close()

    waitFor t()

  test "pool.query returns rows":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      let res = await pool.query("SELECT 1 AS num, 'hello' AS msg")
      doAssert res.rows.len == 1
      doAssert res.fields.len == 2
      doAssert res.fields[0].name == "num"
      doAssert res.fields[1].name == "msg"
      doAssert res.rows[0][0].get().toString() == "1"
      doAssert res.rows[0][1].get().toString() == "hello"
      await pool.close()

    waitFor t()

  test "pool.query with params":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_qp")
      discard
        await pool.exec("CREATE TABLE test_pool_qp (id serial PRIMARY KEY, name text)")
      discard await pool.exec(
        "INSERT INTO test_pool_qp (name) VALUES ($1), ($2)",
        @[toPgParam("alice"), toPgParam("bob")],
      )
      let res = await pool.query(
        "SELECT name FROM test_pool_qp WHERE name = $1", @[toPgParam("bob")]
      )
      doAssert res.rows.len == 1
      doAssert res.rows[0][0].get().toString() == "bob"
      discard await pool.exec("DROP TABLE test_pool_qp")
      await pool.close()

    waitFor t()

  test "pool.simpleQuery":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      let results = await pool.simpleQuery("SELECT 1 AS a; SELECT 2 AS b")
      doAssert results.len == 2
      doAssert results[0].rows[0][0].get().toString() == "1"
      doAssert results[1].rows[0][0].get().toString() == "2"
      await pool.close()

    waitFor t()

  test "pool.notify sends notification":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))

      var received: seq[Notification]
      pool.withConnection(listener):
        listener.onNotify(
          proc(n: Notification) {.gcsafe, raises: [].} =
            received.add(n)
        )
        await listener.listen("pool_notify_chan")

        await pool.notify("pool_notify_chan", "from_pool")

        # Pump receives notification in background
        await sleepAsync(milliseconds(200))

        doAssert received.len == 1
        doAssert received[0].channel == "pool_notify_chan"
        doAssert received[0].payload == "from_pool"

        await listener.unlisten("pool_notify_chan")

      await pool.close()

    waitFor t()

proc withDialTimeout(connConfig: ConnConfig): ConnConfig =
  ## Unset, a replenish dial is bounded by `maintenanceInterval`: 50ms below,
  ## shorter than a connect on a slow runner.
  result = connConfig
  result.connectTimeout = seconds(5)

suite "E2E: Pool minSize Replenishment":
  test "replenishes to minSize after maxLifetime expiry":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig().withDialTimeout(),
          minSize: 2,
          maxSize: 5,
          maxLifetime: milliseconds(200),
          maintenanceInterval: milliseconds(50),
        )
      )

      try:
        doAssert pool.idleCount == 2

        # Wait for maxLifetime to expire + maintenance to clean + replenish
        var replenished = false
        let deadline = Moment.now() + seconds(5)
        while Moment.now() < deadline:
          if pool.metrics.closeCount >= 2 and pool.idleCount == 2:
            replenished = true
            break
          await sleepAsync(milliseconds(20))
        doAssert replenished

        # Verify replenished connections are functional
        let conn = await pool.acquire()
        doAssert conn.state == csReady
        let res = await conn.simpleQuery("SELECT 1")
        doAssert res[0].rows[0][0].get().toString() == "1"
        conn.release()
      finally:
        await pool.close()

    waitFor t()

  for (label, connConfig) in [
    ("plaintext", plainConfig().withDialTimeout()),
    ("TLS", sslConfig().withDialTimeout()),
  ]:
    test "replaces an idle " & label & " conn whose backend was terminated":
      # The backend writes a FATAL ahead of its FIN (under TLS, a close_notify
      # too), and no acquire comes to ping the conn, so only the maintenance
      # sweep can retire it.
      proc t(connConfig: ConnConfig) {.async.} =
        let pool = await newPool(
          PoolConfig(
            connConfig: connConfig,
            minSize: 1,
            maxSize: 2,
            maintenanceInterval: milliseconds(50),
          )
        )

        let conn = await pool.acquire()
        let pid = conn.pid
        conn.release()
        let before = pool.metrics.closeCount

        let killer = await connect(plainConfig())
        discard await killer.exec("SELECT pg_terminate_backend($1)", @[toPgParam(pid)])
        await killer.close()

        var replaced = false
        let deadline = Moment.now() + seconds(5)
        while Moment.now() < deadline:
          if pool.metrics.closeCount - before == 1 and pool.idleCount == 1:
            replaced = true
            break
          await sleepAsync(milliseconds(20))

        await pool.close()
        doAssert replaced

      waitFor t(connConfig)

suite "E2E: Pool Stress":
  test "concurrent pool operations":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 3,
          acquireTimeout: seconds(30),
          maintenanceInterval: seconds(30),
        )
      )

      var futures: seq[Future[QueryResult]]
      for i in 0 ..< 20:
        futures.add(pool.query("SELECT pg_backend_pid()"))

      await allFutures(futures)
      var successCount = 0
      for f in futures:
        if f.completed():
          let qr = f.read()
          doAssert qr.rows.len == 1
          successCount.inc
      doAssert successCount == 20

      await pool.close()

    waitFor t()

  test "pool acquire timeout under contention":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 1,
          acquireTimeout: milliseconds(200),
          maintenanceInterval: seconds(30),
        )
      )

      # Hold the only connection
      let conn = await pool.acquire()

      # Second acquire should timeout
      var raised = false
      try:
        let conn2 = await pool.acquire()
        conn2.release()
      except PgError as e:
        raised = true
        doAssert e of PgPoolError
        doAssert (ref PgPoolError)(e).kind == pekAcquireTimeout

      doAssert raised

      # Release and verify pool still works
      conn.release()
      let res = await pool.query("SELECT 1")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "1"

      await pool.close()

    waitFor t()

  test "pool handles broken connection":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 3,
          acquireTimeout: seconds(10),
          maintenanceInterval: seconds(30),
          # Health check with very short idle threshold so acquire pings the connection
          healthCheckTimeout: milliseconds(1),
          pingTimeout: seconds(5),
        )
      )

      # Get a connection and kill its backend
      let conn = await pool.acquire()
      let pidRes = await conn.query("SELECT pg_backend_pid()")
      let pid = pidRes.rows[0].getInt(0)
      conn.release()

      # Kill the backend via a separate connection
      let killer = await connect(plainConfig())
      discard await killer.exec("SELECT pg_terminate_backend($1)", @[toPgParam(pid)])
      await killer.close()

      # Give the server time to terminate the backend
      await sleepAsync(milliseconds(200))

      # Pool should detect broken connection via health check, discard it,
      # create a new connection and work fine
      let res = await pool.query("SELECT 42 AS val")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "42"

      await pool.close()

    waitFor t()

suite "E2E: Pipelined Pool":
  test "pipelined pool: basic exec and query":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      discard await pool.exec("DROP TABLE IF EXISTS test_pp")
      discard await pool.exec("CREATE TABLE test_pp (id serial PRIMARY KEY, val text)")

      discard
        await pool.exec("INSERT INTO test_pp (val) VALUES ($1)", @[toPgParam("hi")])
      let qr = await pool.query("SELECT val FROM test_pp")
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getStr(0) == "hi"

      discard await pool.exec("DROP TABLE test_pp")
      await pool.close()

    waitFor t()

  test "pool: PgParamInline overload (non-pipelined)":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_inline")
      discard
        await pool.exec("CREATE TABLE test_pool_inline (id serial PRIMARY KEY, n int4)")

      discard await pool.exec(
        "INSERT INTO test_pool_inline (n) VALUES ($1)", @[toPgParamInline(42'i32)]
      )
      let qr = await pool.query(
        "SELECT n FROM test_pool_inline WHERE n = $1", @[toPgParamInline(42'i32)]
      )
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getStr(0) == "42"

      discard await pool.exec("DROP TABLE test_pool_inline")
      await pool.close()

    waitFor t()

  test "pipelined pool: PgParamInline overload batched through pipeline":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      discard await pool.exec("DROP TABLE IF EXISTS test_pp_inline")
      discard
        await pool.exec("CREATE TABLE test_pp_inline (id serial PRIMARY KEY, n int4)")

      # Fire in the same tick so they land in one pipelined batch, exercising
      # the PendingPoolOp inline path.
      let f1 = pool.exec(
        "INSERT INTO test_pp_inline (n) VALUES ($1)", @[toPgParamInline(1'i32)]
      )
      let f2 = pool.exec(
        "INSERT INTO test_pp_inline (n) VALUES ($1)", @[toPgParamInline(2'i32)]
      )
      let f3 = pool.query(
        "SELECT n FROM test_pp_inline WHERE n = $1", @[toPgParamInline(1'i32)]
      )
      discard await f1
      discard await f2
      let r3 = await f3
      doAssert r3.rowCount == 1
      doAssert r3.rows[0].getStr(0) == "1"

      discard await pool.exec("DROP TABLE test_pp_inline")
      await pool.close()

    waitFor t()

  test "pipelined pool: concurrent ops are batched":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )

      # Fire multiple queries concurrently within the same tick
      let f1 = pool.query("SELECT 1::int4")
      let f2 = pool.query("SELECT 2::int4")
      let f3 = pool.query("SELECT 3::int4")
      let r1 = await f1
      let r2 = await f2
      let r3 = await f3
      doAssert r1.rows[0].getStr(0) == "1"
      doAssert r2.rows[0].getStr(0) == "2"
      doAssert r3.rows[0].getStr(0) == "3"

      await pool.close()

    waitFor t()

  test "pipelined pool: error isolation between ops":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )

      let f1 = pool.query("SELECT 1::int4")
      let f2 = pool.query("INVALID SQL HERE")
      let f3 = pool.query("SELECT 3::int4")

      let r1 = await f1
      doAssert r1.rows[0].getStr(0) == "1"

      var gotError = false
      try:
        discard await f2
      except PgError:
        gotError = true
      doAssert gotError

      let r3 = await f3
      doAssert r3.rows[0].getStr(0) == "3"

      await pool.close()

    waitFor t()

  test "pipelined pool: exec error isolation":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      discard await pool.exec("DROP TABLE IF EXISTS test_pp_exec_err")
      discard await pool.exec("CREATE TABLE test_pp_exec_err (id int PRIMARY KEY)")
      discard await pool.exec("INSERT INTO test_pp_exec_err VALUES (1)")

      # Fire concurrent ops: one exec will violate PK, others should succeed
      let f1 = pool.query("SELECT 1::int4")
      let f2 = pool.exec("INSERT INTO test_pp_exec_err VALUES (1)") # duplicate PK
      let f3 = pool.query("SELECT 3::int4")

      let r1 = await f1
      doAssert r1.rows[0].getStr(0) == "1"

      var gotError = false
      try:
        discard await f2
      except PgError:
        gotError = true
      doAssert gotError

      let r3 = await f3
      doAssert r3.rows[0].getStr(0) == "3"

      discard await pool.exec("DROP TABLE test_pp_exec_err")
      await pool.close()

    waitFor t()

  test "pipelined pool: queryRowOpt works":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      let row = await pool.queryRowOpt("SELECT 42::int4 AS answer")
      doAssert row.isSome
      doAssert row.get.getStr(0) == "42"

      let empty = await pool.queryRowOpt("SELECT 1 WHERE false")
      doAssert empty.isNone

      await pool.close()

    waitFor t()

  test "pipelined pool: queryValue works":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      let v = await pool.queryValue("SELECT 'hello'::text")
      doAssert v == "hello"

      await pool.close()

    waitFor t()

  test "pipelined pool: queryValueOpt works":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      let opt = await pool.queryValueOpt("SELECT 'found'::text")
      doAssert opt.isSome
      doAssert opt.get == "found"

      let optNone = await pool.queryValueOpt("SELECT 1 WHERE false")
      doAssert optNone.isNone

      await pool.close()

    waitFor t()

  test "pipelined pool: queryValueOrDefault works":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      let v = await pool.queryValueOrDefault("SELECT 'val'::text", default = "fb")
      doAssert v == "val"

      let def =
        await pool.queryValueOrDefault("SELECT 1 WHERE false", default = "fallback")
      doAssert def == "fallback"

      await pool.close()

    waitFor t()

  test "pipelined pool: queryExists works":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      let exists = await pool.queryExists("SELECT 1")
      doAssert exists

      let notExists = await pool.queryExists("SELECT 1 WHERE false")
      doAssert not notExists

      await pool.close()

    waitFor t()

  test "pipelined pool: queryColumn works":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      let col = await pool.queryColumn(
        "SELECT v::text FROM (VALUES ('a'), ('b'), ('c')) AS t(v)"
      )
      doAssert col.len == 3
      doAssert col == @["a", "b", "c"]

      await pool.close()

    waitFor t()

  test "pipelined pool: close fails pending ops":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3, pipelined: true)
      )
      # Queue an op but close immediately
      let fut = pool.query("SELECT 1::int4")
      await pool.close()

      var gotError = false
      try:
        discard await fut
      except PgError:
        gotError = true
      doAssert gotError

    waitFor t()

  test "pipelined pool: maxPipelineSize limits batch":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(
          connConfig: plainConfig(),
          minSize: 1,
          maxSize: 3,
          pipelined: true,
          maxPipelineSize: 2,
        )
      )

      # Fire 4 queries concurrently; maxPipelineSize=2 means batches of 2
      let f1 = pool.query("SELECT 10::int4")
      let f2 = pool.query("SELECT 20::int4")
      let f3 = pool.query("SELECT 30::int4")
      let f4 = pool.query("SELECT 40::int4")
      doAssert (await f1).rows[0].getStr(0) == "10"
      doAssert (await f2).rows[0].getStr(0) == "20"
      doAssert (await f3).rows[0].getStr(0) == "30"
      doAssert (await f4).rows[0].getStr(0) == "40"

      await pool.close()

    waitFor t()

  test "pipelined pool: high concurrency distributes across connections":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 2, maxSize: 4, pipelined: true)
      )

      # Fire 6 concurrent queries -- more than maxSize
      let f1 = pool.query("SELECT 1::int4")
      let f2 = pool.query("SELECT 2::int4")
      let f3 = pool.query("SELECT 3::int4")
      let f4 = pool.query("SELECT 4::int4")
      let f5 = pool.query("SELECT 5::int4")
      let f6 = pool.query("SELECT 6::int4")
      doAssert (await f1).rows[0].getStr(0) == "1"
      doAssert (await f2).rows[0].getStr(0) == "2"
      doAssert (await f3).rows[0].getStr(0) == "3"
      doAssert (await f4).rows[0].getStr(0) == "4"
      doAssert (await f5).rows[0].getStr(0) == "5"
      doAssert (await f6).rows[0].getStr(0) == "6"

      await pool.close()

    waitFor t()

  test "pipelined pool: a batch spreads over the conns free for it":
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 0, maxSize: 4, pipelined: true)
      )
      defer:
        await pool.close()

      # Same tick: one batch of two ops, with room for both conns it may use.
      let f1 = pool.query("SELECT pg_backend_pid()")
      let f2 = pool.query("SELECT pg_backend_pid()")
      let pid1 = (await f1.wait(seconds(5))).rows[0].getInt(0)
      let pid2 = (await f2.wait(seconds(5))).rows[0].getInt(0)
      doAssert pid1 != pid2

    waitFor t()

  test "pipelined pool: a batch does not hold a conn while waiting for another":
    # The test holds three of four conns: a batch that held the fourth while
    # queueing for another would wait on them, with no acquireTimeout for
    # good, as batches that each held one would wait on each other.
    proc t() {.async.} =
      let pool = await newPool(
        PoolConfig(connConfig: plainConfig(), minSize: 0, maxSize: 4, pipelined: true)
      )
      defer:
        await pool.close()

      var held: seq[PgConnection]
      try:
        for _ in 0 ..< 3:
          held.add(await pool.acquire())
        # One batch of two ops, with room for only one conn.
        let f1 = pool.query("SELECT pg_backend_pid()")
        let f2 = pool.query("SELECT pg_backend_pid()")
        let pid1 = (await f1.wait(seconds(5))).rows[0].getInt(0)
        let pid2 = (await f2.wait(seconds(5))).rows[0].getInt(0)
        doAssert pid1 == pid2
      finally:
        for conn in held:
          conn.release()

    waitFor t()

suite "E2E: queryRowOpt via pool":
  test "pool queryRowOpt returns first row and none on empty":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 2))
      let row = await pool.queryRowOpt("SELECT 7 AS v")
      doAssert row.isSome
      doAssert row.get.getStr(0) == "7"
      let empty = await pool.queryRowOpt("SELECT 1 WHERE false")
      doAssert empty.isNone
      await pool.close()

    waitFor t()

suite "E2E: withConnection body-exception release":
  test "withConnection releases the connection when the body raises a Defect":
    # Regression: a Defect raised in the body must still release the
    # connection (captured, released, re-raised wrapped in `PgPoolError`
    # with the Defect as `parent`), not leak a pool slot.
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 0, maxSize = 3))
      defer:
        await pool.close()

      for i in 0 ..< 2:
        var caught: ref PgPoolError = nil
        try:
          pool.withConnection(conn):
            raise newException(AssertionDefect, "boom")
        except PgPoolError as e:
          caught = e
        doAssert caught != nil, "body Defect must surface as PgPoolError"
        doAssert caught.parent of Defect,
          "the original Defect must be preserved as parent"
        doAssert await pool.settles(idle = -1, active = 0)

    waitFor t()

  test "withConnection re-raises a body error after a failed release":
    # Regression: a body exception must survive a failing release (hung
    # resetQuery bounded by resetQueryTimeout closes the connection instead),
    # and the pool must not be left with the slot stuck active.
    proc t() {.async.} =
      let cfg = initPoolConfig(
        plainConfig(),
        minSize = 0,
        maxSize = 1,
        resetQuery = "SELECT pg_sleep(30)",
        resetQueryTimeout = milliseconds(200),
      )
      let pool = await newPool(cfg)
      defer:
        await pool.close()

      var raised = false
      try:
        pool.withConnection(conn):
          discard await conn.simpleQuery("SELECT 1")
          raise newException(ValueError, "body error")
      except ValueError:
        raised = true

      doAssert raised, "body error must propagate despite release failure"
      doAssert await pool.settles(idle = -1, active = 0)

    waitFor t()

  test "withConnection re-raises a body Defect after a failed release":
    # Regression: a body Defect must survive a failing release (hung resetQuery
    # bounded by resetQueryTimeout closes the connection instead) and surface as
    # `PgPoolError` (parent = Defect) — the release error must not shadow it.
    proc t() {.async.} =
      let cfg = initPoolConfig(
        plainConfig(),
        minSize = 0,
        maxSize = 1,
        resetQuery = "SELECT pg_sleep(30)",
        resetQueryTimeout = milliseconds(200),
      )
      let pool = await newPool(cfg)
      defer:
        await pool.close()

      var caught: ref PgPoolError = nil
      try:
        pool.withConnection(conn):
          discard await conn.simpleQuery("SELECT 1")
          raise newException(AssertionDefect, "body defect")
      except PgPoolError as e:
        caught = e

      doAssert caught != nil, "body Defect must propagate despite release failure"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert await pool.settles(idle = -1, active = 0)

    waitFor t()

suite "E2E: withPipeline macro hygiene":
  test "withPipeline conn binding is scoped to the macro":
    # Regression: the macro-local `conn` (exposed to the body) must not collide
    # with a caller-side `conn`, and must not leak past the macro expansion.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          let conn = "caller-side conn"
          pool.withPipeline(pipe):
            discard await conn.exec("SELECT 1")

    )
    doAssert compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withPipeline(pipe):
            discard conn

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withPipeline(pipe):
            discard await conn.exec("SELECT 1")
          # A PgConnection-specific access compiles only if the macro-local
          # `conn` leaked into the caller's scope — `echo conn` would not,
          # because PgConnection has no `$` even when the leak exists.
          discard conn.state

    )

suite "E2E: pipelined dispatch inline-param failure":
  proc badInlineParam(): seq[PgParamInline] =
    ## A `PgParamInline` with `len` beyond its `overflow` buffer — the inline
    ## encoder raises a `PgTypeError` mid-dispatch. The Defect arms of the same
    ## dispatch paths are covered by `test_tx_cleanup_defect`.
    @[PgParamInline(oid: 0, format: 1, len: int32(PgInlineBufSize + 1), overflow: @[])]

  test "single pipelined op encode failure fails the op future, not the dispatch task":
    # An encode failure in the single-op dispatch path must fail the op's
    # future and release the connection, not hang the op / kill the task.
    proc t() {.async.} =
      let pool = await newPool(
        initPoolConfig(plainConfig(), minSize = 0, maxSize = 1, pipelined = true)
      )
      defer:
        await pool.close()

      var raised = false
      try:
        discard await pool.exec("SELECT $1", badInlineParam())
      except PgTypeError:
        raised = true
      doAssert raised, "op future must fail with PgTypeError, not hang"
      doAssert await pool.settles(idle = -1, active = 0),
        "connection must be released after the raise"

      let res = await pool.query("SELECT 1")
      doAssert res.rows.len == 1, "pool must remain usable after the raise"

    waitFor t()

  test "non-pipelined inline-param failure releases the connection":
    # Regression: a raise from the body's synchronous prelude (inline-param
    # encoding) must release the connection and reach the caller verbatim.
    proc t() {.async.} =
      let pool = await newPool(
        initPoolConfig(
          plainConfig(), minSize = 0, maxSize = 1, healthCheckTimeout = ZeroDuration
        )
      )
      defer:
        await pool.close()

      var raised = false
      try:
        discard await pool.exec("SELECT $1", badInlineParam())
      except PgTypeError:
        raised = true
      doAssert raised, "inline-param failure must propagate to the caller"
      doAssert await pool.settles(idle = -1, active = 0),
        "connection must be released after the raise"

      let res = await pool.query("SELECT 1")
      doAssert res.rows.len == 1, "pool must remain usable after the raise"

    waitFor t()

  test "batch op encode failure fails only the offending op":
    # An encode failure while building a pipeline batch must fail just that op:
    # its batch-mates never issued the bad statement.
    proc t() {.async.} =
      let pool = await newPool(
        initPoolConfig(plainConfig(), minSize = 0, maxSize = 1, pipelined = true)
      )
      defer:
        await pool.close()

      # Enqueue both ops synchronously: dispatch runs on the next loop tick, so
      # both are queued before it drains, pinning the batch (executeBatch) path.
      # Only that path exercises the per-op isolation, so the pendingOps asserts
      # are meant to fail loudly if dispatch ever becomes synchronous.
      let f1 = pool.exec("SELECT $1", badInlineParam())
      doAssert pool.pendingOps.len == 1
      let f2 = pool.exec("SELECT $1", @[toPgParamInline(1'i32)])
      doAssert pool.pendingOps.len == 2,
        "both ops must be queued before dispatch drains them as a batch"
      var raised = false
      try:
        discard await f1
      except PgTypeError:
        raised = true
      doAssert raised, "the offending op must fail with PgTypeError"
      discard await f2
      doAssert await pool.settles(idle = 1, active = 0),
        "connection must be released after the raise"

    waitFor t()

  test "typed-param encode failure fails only the op that carries it":
    # The Parse/Bind count guard used to fire in the send phase — too late to
    # tell the ops apart.
    proc t() {.async.} =
      let pool = await newPool(
        initPoolConfig(plainConfig(), minSize = 0, maxSize = 1, pipelined = true)
      )
      defer:
        await pool.close()

      var tooMany = newSeq[PgParam](32768) # one past the wire Int16 count max
      for i in 0 ..< tooMany.len:
        tooMany[i] = toPgParam(1'i32)
      # see the inline twin above for why both ops are enqueued synchronously
      let bad = pool.exec("SELECT $1", tooMany)
      doAssert pool.pendingOps.len == 1
      let good = pool.query("SELECT 1")
      doAssert pool.pendingOps.len == 2,
        "both ops must be queued before dispatch drains them as a batch"
      var raised = false
      try:
        discard await bad
      except PgTypeError:
        raised = true
      doAssert raised, "the op with the bad params must fail with PgTypeError"
      let res = await good
      doAssert res.rows.len == 1, "a batch-mate must not inherit the encode failure"
      doAssert await pool.settles(idle = 1, active = 0),
        "connection must be released after the raise"

    waitFor t()

suite "E2E: pool dispatch Defect arms":
  ## Every dispatch path wraps a body `Defect` into
  ## `PgPoolError(pekDefectWrapped)` so the op's future fails instead of
  ## hanging. A tracer hook is the Defect source: it is the one injection point
  ## both backends share.
  const defectSql = "SELECT 1 /* pool defect probe */"

  proc defectTracer(): PgTracer =
    let tracer = PgTracer()
    tracer.onQueryStart = proc(
        conn: PgConnection, data: TraceQueryStartData
    ): TraceContext {.gcsafe, raises: [].} =
      if data.sql == defectSql:
        raise newException(AssertionDefect, "tracer defect")
    tracer.onPipelineStart = proc(
        conn: PgConnection, data: TracePipelineStartData
    ): TraceContext {.gcsafe, raises: [].} =
      # Only a real batch: the single-op dispatch path skips the pipeline, and
      # the pool's own bookkeeping never opens one.
      if data.opCount > 1:
        raise newException(AssertionDefect, "tracer defect")
    tracer

  proc defectPool(pipelined: bool): Future[PgPool] =
    var cfg = plainConfig()
    cfg.tracer = defectTracer()
    newPool(
      initPoolConfig(
        cfg,
        minSize = 1,
        maxSize = 1,
        healthCheckTimeout = ZeroDuration,
        pipelined = pipelined,
      )
    )

  test "non-pipelined dispatch wraps a body Defect as PgPoolError":
    proc t() {.async.} =
      let pool = await defectPool(pipelined = false)
      defer:
        await pool.close()

      var kind = pekUnknown
      try:
        discard await pool.exec(defectSql)
      except PgPoolError as e:
        kind = e.kind
      doAssert kind == pekDefectWrapped, "body Defect must surface as PgPoolError"
      doAssert await pool.settles(idle = -1, active = 0),
        "connection must be released after the Defect"

    waitFor t()

  test "single pipelined op wraps a body Defect as PgPoolError":
    proc t() {.async.} =
      let pool = await defectPool(pipelined = true)
      defer:
        await pool.close()

      var kind = pekUnknown
      try:
        discard await pool.exec(defectSql)
      except PgPoolError as e:
        kind = e.kind
      doAssert kind == pekDefectWrapped, "op future must fail, not hang"
      doAssert await pool.settles(idle = -1, active = 0),
        "connection must be released after the Defect"

    waitFor t()

  test "batch wraps a pipeline Defect as PgPoolError for every op":
    proc t() {.async.} =
      let pool = await defectPool(pipelined = true)
      defer:
        await pool.close()

      # Both ops queued before dispatch drains them — see the encode-failure
      # test above for why this pins the executeBatch path.
      let f1 = pool.exec("SELECT 1")
      doAssert pool.pendingOps.len == 1
      let f2 = pool.exec("SELECT 1")
      doAssert pool.pendingOps.len == 2,
        "both ops must be queued before dispatch drains them as a batch"
      var wrapped = 0
      # Not `f`: env fields are named name & position, so it can clash with `f1`.
      for fut in [f1, f2]:
        try:
          discard await fut
        except PgPoolError as e:
          if e.kind == pekDefectWrapped:
            inc wrapped
      doAssert wrapped == 2, "every op in the batch must fail, got " & $wrapped
      doAssert await pool.settles(idle = -1, active = 0),
        "connection must be released after the Defect"

    waitFor t()

suite "E2E: pool withTransaction body-Defect handling":
  test "body Defect rolls back, releases, and re-raises":
    # Regression: a body Defect must still ROLLBACK server-side, release the
    # pool slot, and surface as `PgPoolError` (parent = Defect).
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 0, maxSize = 2))
      defer:
        await pool.close()

      discard await pool.simpleExec("DROP TABLE IF EXISTS test_pool_tx_defect")
      discard await pool.simpleExec(
        "CREATE TABLE test_pool_tx_defect (id serial PRIMARY KEY, val text)"
      )

      var caught: ref PgPoolError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        pool.withTransaction(conn):
          discard await conn.exec(
            "INSERT INTO test_pool_tx_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "boom")
        {.pop.}
      except PgPoolError as e:
        caught = e
      doAssert caught != nil, "body Defect must surface as PgPoolError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert await pool.settles(idle = -1, active = 0),
        "connection must be released after Defect"

      # ROLLBACK must have run: the insert must not survive the Defect.
      let leaked =
        await pool.simpleQuery("SELECT count(*) AS n FROM test_pool_tx_defect")
      doAssert leaked.len == 1
      doAssert leaked[0].rows.len == 1
      doAssert leaked[0].rows[0].getStr(0) == "0", "ROLLBACK must have run"

      # Connection is reusable after the ROLLBACK.
      let res = await pool.query("SELECT 1")
      doAssert res.rows.len == 1, "pool must remain usable after Defect"

      discard await pool.simpleExec("DROP TABLE test_pool_tx_defect")

    waitFor t()
