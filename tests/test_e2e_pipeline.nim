import std/[unittest, options, tables, importutils, strutils]

import ../async_postgres/[async_backend, pg_types, pg_client, pg_pool, pg_connection]

import e2e_common

privateAccess(PgConnection)

suite "E2E: Pipeline":
  test "pipeline: multiple exec":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_pipe_exec")
      discard
        await conn.exec("CREATE TABLE test_pipe_exec (id serial PRIMARY KEY, val text)")

      let p = newPipeline(conn)
      p.addExec("INSERT INTO test_pipe_exec (val) VALUES ($1)", @[toPgParam("a")])
      p.addExec("INSERT INTO test_pipe_exec (val) VALUES ($1)", @[toPgParam("b")])
      p.addExec("INSERT INTO test_pipe_exec (val) VALUES ($1)", @[toPgParam("c")])
      let results = await p.execute()
      doAssert results.len == 3
      for r in results:
        doAssert r.kind == prkExec
        doAssert r.commandResult == "INSERT 0 1"

      let qr = await conn.query("SELECT val FROM test_pipe_exec ORDER BY id")
      doAssert qr.rowCount == 3
      doAssert qr.rows[0].getStr(0) == "a"
      doAssert qr.rows[1].getStr(0) == "b"
      doAssert qr.rows[2].getStr(0) == "c"

      discard await conn.exec("DROP TABLE test_pipe_exec")
      await conn.close()

    waitFor t()

  test "pipeline: multiple query":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.addQuery("SELECT 1::int4 AS a")
      p.addQuery("SELECT 2::int4 AS b, 3::int4 AS c")
      p.addQuery("SELECT 'hello'::text AS greeting")
      let results = await p.execute()
      doAssert results.len == 3

      doAssert results[0].kind == prkQuery
      doAssert results[0].queryResult.rowCount == 1
      doAssert results[0].queryResult.rows[0].getStr(0) == "1"

      doAssert results[1].kind == prkQuery
      doAssert results[1].queryResult.rowCount == 1
      doAssert results[1].queryResult.rows[0].getStr(0) == "2"
      doAssert results[1].queryResult.rows[0].getStr(1) == "3"

      doAssert results[2].kind == prkQuery
      doAssert results[2].queryResult.rowCount == 1
      doAssert results[2].queryResult.rows[0].getStr(0) == "hello"

      await conn.close()

    waitFor t()

  test "pipeline: mixed exec and query":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_pipe_mixed")
      discard await conn.exec(
        "CREATE TABLE test_pipe_mixed (id serial PRIMARY KEY, val text)"
      )

      let p = newPipeline(conn)
      p.addExec("INSERT INTO test_pipe_mixed (val) VALUES ($1)", @[toPgParam("x")])
      p.addQuery("SELECT val FROM test_pipe_mixed ORDER BY id")
      p.addExec("INSERT INTO test_pipe_mixed (val) VALUES ($1)", @[toPgParam("y")])
      p.addQuery("SELECT count(*)::int4 FROM test_pipe_mixed")
      let results = await p.execute()
      doAssert results.len == 4

      doAssert results[0].kind == prkExec
      doAssert results[0].commandResult == "INSERT 0 1"

      doAssert results[1].kind == prkQuery
      doAssert results[1].queryResult.rowCount == 1
      doAssert results[1].queryResult.rows[0].getStr(0) == "x"

      doAssert results[2].kind == prkExec
      doAssert results[2].commandResult == "INSERT 0 1"

      doAssert results[3].kind == prkQuery
      doAssert results[3].queryResult.rowCount == 1
      doAssert results[3].queryResult.rows[0].getStr(0) == "2"

      discard await conn.exec("DROP TABLE test_pipe_mixed")
      await conn.close()

    waitFor t()

  test "pipeline: statement cache hit/miss":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # First execution: cache miss
      var p1 = newPipeline(conn)
      p1.addQuery("SELECT $1::text", @[toPgParam("first")])
      p1.addQuery("SELECT $1::int4", @[toPgParam(42'i32)])
      let r1 = await p1.execute()
      doAssert r1[0].queryResult.rows[0].getStr(0) == "first"
      doAssert r1[1].queryResult.rows[0].getStr(0) == "42"
      doAssert conn.stmtCache.len == 2
      let textName = conn.stmtCache["SELECT $1::text"].name
      let intName = conn.stmtCache["SELECT $1::int4"].name

      # Second execution: cache hit. Every Parse takes a fresh counter name,
      # so unchanged names mean no re-Parse.
      var p2 = newPipeline(conn)
      p2.addQuery("SELECT $1::text", @[toPgParam("second")])
      p2.addQuery("SELECT $1::int4", @[toPgParam(99'i32)])
      let r2 = await p2.execute()
      doAssert r2[0].queryResult.rows[0].getStr(0) == "second"
      doAssert r2[1].queryResult.rows[0].getStr(0) == "99"
      doAssert conn.stmtCache.len == 2
      doAssert conn.stmtCache["SELECT $1::text"].name == textName
      doAssert conn.stmtCache["SELECT $1::int4"].name == intName

      await conn.close()

    waitFor t()

  test "pipeline: error aborts remaining ops":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.addExec("SELECT 1")
      p.addExec("INVALID SQL THAT WILL FAIL")
      p.addExec("SELECT 2") # Should be skipped by server
      var gotError = false
      try:
        discard await p.execute()
      except PgError:
        gotError = true
      doAssert gotError

      # Connection should still be usable
      doAssert conn.state == csReady
      let qr = await conn.query("SELECT 1::int4")
      doAssert qr.rows[0].getStr(0) == "1"

      await conn.close()

    waitFor t()

  test "pipeline: execute recovers pre-error cache-miss statements":
    # A mid-batch error must not orphan the server-side prepared statements of
    # cache-miss ops that completed before the failure. They are recovered into
    # the cache and reused, instead of being re-parsed under a fresh name.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      doAssert conn.stmtCache.len == 0

      let p = newPipeline(conn)
      p.addQuery("SELECT $1::int4", @[toPgParam(7'i32)]) # miss, succeeds
      p.addQuery("SELECT 1 / $1::int4", @[toPgParam(0'i32)]) # miss, Execute fails
      var state = ""
      try:
        discard await p.execute()
      except PgQueryError as e:
        state = e.sqlState
      doAssert state == "22012" # division_by_zero

      # Both are cached: the failing op got through Parse and Describe before
      # its Execute failed.
      doAssert conn.stmtCache.hasKey("SELECT $1::int4")
      doAssert conn.stmtCache.hasKey("SELECT 1 / $1::int4")
      doAssert conn.pendingStmtCloses.len == 0

      # Reuse: a fresh pipeline with the same SQL is a cache hit and adds no new
      # entry (with the bug it was a miss -> a new entry and a leaked _sc_N).
      let cacheLen = conn.stmtCache.len
      let p2 = newPipeline(conn)
      p2.addQuery("SELECT $1::int4", @[toPgParam(9'i32)])
      let r2 = await p2.execute()
      doAssert r2[0].queryResult.rows[0].getStr(0) == "9"
      doAssert conn.stmtCache.len == cacheLen

      await conn.close()

    waitFor t()

  test "pipeline: execute names the failing op in the server error":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let p = newPipeline(conn)
      p.addExec("SELECT 1")
      p.addQuery("SELECT 2")
      p.addExec("SELECT 1 / $1::int4", @[toPgParam(0'i32)])
      p.addQuery("SELECT 3")
      var msg, state = ""
      try:
        discard await p.execute()
      except PgQueryError as e:
        msg = e.msg
        state = e.sqlState
      doAssert state == "22012"
      doAssert msg.startsWith("pipeline op #2: "), msg
      doAssert "division by zero" in msg, msg
      await conn.close()

    waitFor t()

  test "pipeline: execute evicts only the failing op's cached statement":
    # On a cache-invalidating error (0A000), only the op that actually failed
    # is evicted — an unrelated cache hit in the same batch is kept — and the
    # evicted (still-live) statement gets a Close queued so it is not orphaned.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.query("DROP TABLE IF EXISTS t_m9_evict")
      discard await conn.query("CREATE TABLE t_m9_evict(a int4)")
      discard await conn.query("INSERT INTO t_m9_evict VALUES (1)")

      # Prime the cache: one unrelated stmt, one whose plan DDL will invalidate.
      discard await conn.query("SELECT 12345::int4")
      discard await conn.query("SELECT * FROM t_m9_evict")
      doAssert conn.stmtCache.hasKey("SELECT 12345::int4")
      doAssert conn.stmtCache.hasKey("SELECT * FROM t_m9_evict")

      discard await conn.query("ALTER TABLE t_m9_evict ADD COLUMN b int4")

      let p = newPipeline(conn)
      p.addQuery("SELECT 12345::int4") # cache hit, succeeds (op 0)
      p.addQuery("SELECT * FROM t_m9_evict") # cache hit, fails 0A000 (op 1)
      var state = ""
      try:
        discard await p.execute()
      except PgQueryError as e:
        state = e.sqlState
      doAssert state == "0A000" # cached plan must not change result type

      doAssert conn.stmtCache.hasKey("SELECT 12345::int4") # unrelated, kept
      doAssert not conn.stmtCache.hasKey("SELECT * FROM t_m9_evict") # evicted
      doAssert conn.pendingStmtCloses.len >= 1 # Close queued for the evicted stmt

      discard await conn.query("DROP TABLE IF EXISTS t_m9_evict")
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated evicts and queues Close for failing op":
    # executeIsolated counterpart: 0A000 on a cache hit must both evict the
    # entry and queue a server-side Close so the still-live statement is
    # reclaimed on the next op.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.query("DROP TABLE IF EXISTS t_iso_evict")
      discard await conn.query("CREATE TABLE t_iso_evict(a int4)")
      discard await conn.query("INSERT INTO t_iso_evict VALUES (1)")

      discard await conn.query("SELECT 54321::int4")
      discard await conn.query("SELECT * FROM t_iso_evict")
      doAssert conn.stmtCache.hasKey("SELECT 54321::int4")
      doAssert conn.stmtCache.hasKey("SELECT * FROM t_iso_evict")

      discard await conn.query("ALTER TABLE t_iso_evict ADD COLUMN b int4")

      let p = newPipeline(conn)
      p.addQuery("SELECT 54321::int4") # cache hit, succeeds
      p.addQuery("SELECT * FROM t_iso_evict") # cache hit, fails 0A000
      let ir = await p.executeIsolated()

      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] != nil
      doAssert (ref PgQueryError)(ir.errors[1]).sqlState == "0A000"

      doAssert conn.stmtCache.hasKey("SELECT 54321::int4")
      doAssert not conn.stmtCache.hasKey("SELECT * FROM t_iso_evict")
      doAssert conn.pendingStmtCloses.len >= 1

      discard await conn.query("DROP TABLE IF EXISTS t_iso_evict")
      await conn.close()

    waitFor t()

  test "pipeline: execute evicts scsShare entry on 0A000":
    # scsMiss + DDL + scsShare: DDL invalidates op0's fresh plan, op2's
    # scsShare Execute fires 0A000. The stale entry op0 added via
    # addCacheMissOp must be evicted (not just self-heal on next hit).
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.query("DROP TABLE IF EXISTS t_share_evict")
      discard await conn.query("CREATE TABLE t_share_evict(a int4)")
      discard await conn.query("INSERT INTO t_share_evict VALUES (1)")
      doAssert not conn.stmtCache.hasKey("SELECT * FROM t_share_evict")

      let p = newPipeline(conn)
      p.addQuery("SELECT * FROM t_share_evict") # scsMiss (op 0)
      p.addExec("ALTER TABLE t_share_evict ADD COLUMN b int4") # DDL (op 1)
      p.addQuery("SELECT * FROM t_share_evict") # scsShare, fails 0A000 (op 2)
      var state = ""
      try:
        discard await p.execute()
      except PgQueryError as e:
        state = e.sqlState
      doAssert state == "0A000"

      doAssert not conn.stmtCache.hasKey("SELECT * FROM t_share_evict")
      doAssert conn.pendingStmtCloses.len >= 1

      discard await conn.query("DROP TABLE IF EXISTS t_share_evict")
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated evicts scsShare entry on 0A000":
    # executeIsolated counterpart: scsMiss adds at its own ReadyForQuery,
    # DDL invalidates, scsShare Execute fires 0A000 → evict + queue Close.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.query("DROP TABLE IF EXISTS t_iso_share_evict")
      discard await conn.query("CREATE TABLE t_iso_share_evict(a int4)")
      discard await conn.query("INSERT INTO t_iso_share_evict VALUES (1)")
      doAssert not conn.stmtCache.hasKey("SELECT * FROM t_iso_share_evict")

      let p = newPipeline(conn)
      p.addQuery("SELECT * FROM t_iso_share_evict") # scsMiss
      p.addExec("ALTER TABLE t_iso_share_evict ADD COLUMN b int4") # DDL
      p.addQuery("SELECT * FROM t_iso_share_evict") # scsShare, fails 0A000
      let ir = await p.executeIsolated()

      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] == nil
      doAssert ir.errors[2] != nil
      doAssert (ref PgQueryError)(ir.errors[2]).sqlState == "0A000"

      doAssert not conn.stmtCache.hasKey("SELECT * FROM t_iso_share_evict")
      doAssert conn.pendingStmtCloses.len >= 1

      discard await conn.query("DROP TABLE IF EXISTS t_iso_share_evict")
      await conn.close()

    waitFor t()

  test "pipeline: a cache miss failing at Execute is cached and reused":
    # Parse and Describe succeeded, so the statement is kept rather than
    # Closed: each repeat Binds it again instead of Parsing a new one.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let failingSql = "SELECT $1::int / 0"

      proc serverCount(): Future[int] {.async.} =
        (
          await conn.simpleQuery(
            "SELECT count(*)::int FROM pg_prepared_statements WHERE statement = '" &
              failingSql & "'"
          )
        )[0].rows[0].getInt(0)

      doAssert (await serverCount()) == 0

      var name = ""
      for i in 0 ..< 3:
        let p = newPipeline(conn)
        p.addQuery(failingSql, @[toPgParam(0)])
        var raised = false
        try:
          discard await p.execute()
        except PgQueryError:
          raised = true
        doAssert raised
        doAssert conn.stmtCache.hasKey(failingSql)
        if i == 0:
          name = conn.stmtCache[failingSql].name
        doAssert conn.stmtCache[failingSql].name == name, "re-Parsed on a repeat"
        doAssert conn.pendingStmtCloses.len == 0
        doAssert (await serverCount()) == 1

      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated caches a cache miss failing at Execute":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let failingSql = "SELECT 1 / $1::int"

      proc serverCount(): Future[int] {.async.} =
        (
          await conn.simpleQuery(
            "SELECT count(*)::int FROM pg_prepared_statements WHERE statement = '" &
              failingSql & "'"
          )
        )[0].rows[0].getInt(0)

      doAssert (await serverCount()) == 0

      var name = ""
      for i in 0 ..< 3:
        let p = newPipeline(conn)
        p.addQuery(failingSql, @[toPgParam(0)])
        let ir = await p.executeIsolated()
        doAssert ir.errors[0] != nil
        doAssert conn.stmtCache.hasKey(failingSql)
        if i == 0:
          name = conn.stmtCache[failingSql].name
        doAssert conn.stmtCache[failingSql].name == name, "re-Parsed on a repeat"
        doAssert conn.pendingStmtCloses.len == 0
        doAssert (await serverCount()) == 1

      await conn.close()

    waitFor t()

  test "pipeline: PgParam raw overload":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.addExec("SELECT $1::text", @[toPgParam("hello")])
      p.addQuery("SELECT $1::text", @[toPgParam("world")])
      let results = await p.execute()
      doAssert results[0].kind == prkExec
      doAssert results[1].kind == prkQuery
      doAssert results[1].queryResult.rows[0].getStr(0) == "world"

      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline overload roundtrip":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_inline_pipe")
      discard
        await conn.exec("CREATE TABLE test_inline_pipe (id serial PRIMARY KEY, v int)")

      let p = newPipeline(conn)
      for i in 0 ..< 5:
        p.addExec(
          "INSERT INTO test_inline_pipe (v) VALUES ($1)", [i.int32.toPgParamInline]
        )
      p.addQuery("SELECT v FROM test_inline_pipe ORDER BY id")
      let results = await p.execute()
      doAssert results.len == 6
      for i in 0 ..< 5:
        doAssert results[i].commandResult == "INSERT 0 1"
      let qr = results[5].queryResult
      doAssert qr.rows.len == 5
      for i in 0 ..< 5:
        doAssert qr.rows[i].getStr(0) == $i

      discard await conn.exec("DROP TABLE test_inline_pipe")
      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline and PgParam overloads can be mixed in one pipeline":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_mixed_pipe")
      discard await conn.exec(
        "CREATE TABLE test_mixed_pipe (id serial PRIMARY KEY, v int, s text)"
      )

      let p = newPipeline(conn)
      # inline path
      p.addExec(
        "INSERT INTO test_mixed_pipe (v, s) VALUES ($1, $2)",
        [1.int32.toPgParamInline, "from-inline".toPgParamInline],
      )
      # legacy path
      p.addExec(
        "INSERT INTO test_mixed_pipe (v, s) VALUES ($1, $2)",
        @[toPgParam(2'i32), toPgParam("from-legacy")],
      )
      p.addQuery("SELECT v, s FROM test_mixed_pipe ORDER BY id")
      let results = await p.execute()
      doAssert results.len == 3
      let rows = results[2].queryResult.rows
      doAssert rows.len == 2
      doAssert rows[0].getStr(0) == "1"
      doAssert rows[0].getStr(1) == "from-inline"
      doAssert rows[1].getStr(0) == "2"
      doAssert rows[1].getStr(1) == "from-legacy"

      discard await conn.exec("DROP TABLE test_mixed_pipe")
      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline NULL via Option":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_inline_null")
      discard
        await conn.exec("CREATE TABLE test_inline_null (id serial PRIMARY KEY, v int)")

      let p = newPipeline(conn)
      p.addExec(
        "INSERT INTO test_inline_null (v) VALUES ($1)", [none(int32).toPgParamInline]
      )
      p.addQuery("SELECT v FROM test_inline_null ORDER BY id")
      let results = await p.execute()
      doAssert results[1].queryResult.rows[0].isNull(0)

      discard await conn.exec("DROP TABLE test_inline_null")
      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline overflow path (long string)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_inline_overflow")
      discard await conn.exec(
        "CREATE TABLE test_inline_overflow (id serial PRIMARY KEY, s text)"
      )

      let long = "abcdefghijklmnopqrstuvwxyz0123456789" # 36 chars → overflow
      let p = newPipeline(conn)
      p.addExec(
        "INSERT INTO test_inline_overflow (s) VALUES ($1)", [long.toPgParamInline]
      )
      p.addQuery("SELECT s FROM test_inline_overflow")
      let results = await p.execute()
      doAssert results[1].queryResult.rows[0].getStr(0) == long

      discard await conn.exec("DROP TABLE test_inline_overflow")
      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline large overflow (16KB single value)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_inline_large")
      discard await conn.exec(
        "CREATE TABLE test_inline_large (id serial PRIMARY KEY, s text)"
      )

      # 16 KB payload — well beyond PgInlineBufSize, exercises a single large
      # copy into the SoA inlineData buffer.
      var big = newStringOfCap(16 * 1024)
      for i in 0 ..< 16 * 1024:
        big.add char(ord('a') + (i mod 26))
      let p = newPipeline(conn)
      p.addExec("INSERT INTO test_inline_large (s) VALUES ($1)", [big.toPgParamInline])
      p.addQuery("SELECT s FROM test_inline_large")
      let results = await p.execute()
      doAssert results[0].commandResult == "INSERT 0 1"
      doAssert results[1].queryResult.rows[0].getStr(0) == big

      discard await conn.exec("DROP TABLE test_inline_large")
      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline many large overflows stress SoA reallocation":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_inline_stress")
      discard await conn.exec(
        "CREATE TABLE test_inline_stress (id serial PRIMARY KEY, s text)"
      )

      # 50 × ~2 KB values across 50 ops in one pipeline. Each value is unique
      # so a bug in SoA offset accounting (e.g. slice aliasing, reuse of stale
      # offsets after inlineData grows) surfaces as a mismatched readback.
      let numOps = 50
      let valueSize = 2 * 1024
      var expected = newSeq[string](numOps)
      let p = newPipeline(conn)
      for i in 0 ..< numOps:
        var s = newStringOfCap(valueSize)
        # Prefix with the index so every value is distinct and order-sensitive.
        s.add "op" & $i & ":"
        while s.len < valueSize:
          s.add char(ord('a') + ((i + s.len) mod 26))
        expected[i] = s
        p.addExec("INSERT INTO test_inline_stress (s) VALUES ($1)", [s.toPgParamInline])
      p.addQuery("SELECT s FROM test_inline_stress ORDER BY id")
      let results = await p.execute()
      doAssert results.len == numOps + 1
      for i in 0 ..< numOps:
        doAssert results[i].commandResult == "INSERT 0 1"
      let rows = results[numOps].queryResult.rows
      doAssert rows.len == numOps
      for i in 0 ..< numOps:
        doAssert rows[i].getStr(0) == expected[i]

      discard await conn.exec("DROP TABLE test_inline_stress")
      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline empty params on param-less SQL":
    # Edge case: caller reaches the inline overload with zero params (e.g. a
    # SQL that takes no bound parameters). executeImpl builds an empty
    # openArray via `toOpenArray(start, start-1)`; regression test that the
    # Bind message still goes out cleanly and the query round-trips.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let p = newPipeline(conn)
      let empty: seq[PgParamInline] = @[]
      p.addQuery("SELECT 42", empty)
      p.addExec("SELECT 1", empty)
      let results = await p.execute()
      doAssert results.len == 2
      doAssert results[0].queryResult.rows[0].getStr(0) == "42"
      doAssert results[1].commandResult == "SELECT 1"
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated with PgParamInline roundtrip":
    # Covers the inline path through executeIsolatedImpl (per-op SYNC) and
    # its concurrent send/recv scheduling under chronos. Mixes inline and
    # legacy params across ops so both code paths in the op loop execute.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_iso_inline")
      discard await conn.exec(
        "CREATE TABLE test_iso_inline (id serial PRIMARY KEY, v int, s text)"
      )

      let p = newPipeline(conn)
      p.addExec(
        "INSERT INTO test_iso_inline (v, s) VALUES ($1, $2)",
        [10.int32.toPgParamInline, "inline".toPgParamInline],
      )
      p.addExec(
        "INSERT INTO test_iso_inline (v, s) VALUES ($1, $2)",
        @[toPgParam(20'i32), toPgParam("legacy")],
      )
      p.addQuery(
        "SELECT v, s FROM test_iso_inline WHERE v > $1 ORDER BY id",
        [5.int32.toPgParamInline],
      )
      let ir = await p.executeIsolated()
      doAssert ir.results.len == 3
      for e in ir.errors:
        doAssert e == nil
      doAssert ir.results[0].commandResult == "INSERT 0 1"
      doAssert ir.results[1].commandResult == "INSERT 0 1"
      let rows = ir.results[2].queryResult.rows
      doAssert rows.len == 2
      doAssert rows[0].getStr(0) == "10"
      doAssert rows[0].getStr(1) == "inline"
      doAssert rows[1].getStr(0) == "20"
      doAssert rows[1].getStr(1) == "legacy"

      discard await conn.exec("DROP TABLE test_iso_inline")
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated with PgParamInline isolates per-op errors":
    # Confirms that per-op SYNC still provides error isolation when ops use
    # the inline overload: a failing inline op must not abort subsequent
    # inline ops, and the connection must remain usable afterwards.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_iso_inline_err")
      discard await conn.exec(
        "CREATE TABLE test_iso_inline_err (id serial PRIMARY KEY, v int NOT NULL)"
      )

      let p = newPipeline(conn)
      p.addExec(
        "INSERT INTO test_iso_inline_err (v) VALUES ($1)", [1.int32.toPgParamInline]
      )
      # NULL inline param violates NOT NULL — isolated error.
      p.addExec(
        "INSERT INTO test_iso_inline_err (v) VALUES ($1)", [none(int32).toPgParamInline]
      )
      p.addExec(
        "INSERT INTO test_iso_inline_err (v) VALUES ($1)", [3.int32.toPgParamInline]
      )
      let ir = await p.executeIsolated()
      doAssert ir.results.len == 3
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] != nil
      doAssert ir.errors[2] == nil # not aborted

      doAssert conn.state == csReady
      let qr = await conn.query("SELECT v FROM test_iso_inline_err ORDER BY id")
      doAssert qr.rowCount == 2
      doAssert qr.rows[0].getStr(0) == "1"
      doAssert qr.rows[1].getStr(0) == "3"

      discard await conn.exec("DROP TABLE test_iso_inline_err")
      await conn.close()

    waitFor t()

  test "pipeline: empty pipeline":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      let results = await p.execute()
      doAssert results.len == 0

      await conn.close()

    waitFor t()

  test "pipeline: reset clears queued ops and allows reuse":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.addQuery("SELECT $1::int4", @[toPgParam(1'i32)])
      p.addQuery("SELECT $1::int4", @[toPgParam(2'i32)])
      let r1 = await p.execute()
      doAssert r1.len == 2

      # Without reset, queued ops would be executed again.
      p.reset()
      let r0 = await p.execute()
      doAssert r0.len == 0

      # Reused instance is healthy for a brand-new batch.
      p.addQuery("SELECT $1::text", @[toPgParam("reused")])
      let r2 = await p.execute()
      doAssert r2.len == 1
      doAssert r2[0].queryResult.rows[0].getStr(0) == "reused"

      await conn.close()

    waitFor t()

  test "pipeline: default autoReset=false re-sends queued ops on second execute":
    # Pins the documented hazard: without autoReset/reset, a second execute()
    # replays the same ops (non-idempotent INSERT would duplicate rows).
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      defer:
        await conn.close()

      discard await conn.exec(
        "CREATE TEMP TABLE pipe_resend(id serial PRIMARY KEY, v int NOT NULL)"
      )

      let p = newPipeline(conn) # autoReset=false by default
      p.addExec("INSERT INTO pipe_resend (v) VALUES ($1)", @[toPgParam(1'i32)])
      let r1 = await p.execute()
      doAssert r1.len == 1

      let r2 = await p.execute()
      doAssert r2.len == 1

      let count =
        (await conn.query("SELECT count(*)::int4 FROM pipe_resend")).rows[0].getInt(0)
      doAssert count == 2,
        "second execute without reset must re-send the INSERT (got count=" & $count & ")"

    waitFor t()

  test "pipeline: reset on empty pipeline is a no-op":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.reset()
      p.reset()
      let results = await p.execute()
      doAssert results.len == 0

      await conn.close()

    waitFor t()

  test "pipeline: autoReset clears state after execute":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn, autoReset = true)
      p.addQuery("SELECT $1::int4", @[toPgParam(10'i32)])
      p.addQuery("SELECT $1::int4", @[toPgParam(20'i32)])
      let r1 = await p.execute()
      doAssert r1.len == 2

      # After the first execute(), autoReset has cleared queued ops, so
      # calling execute() again produces an empty result without replaying.
      let r0 = await p.execute()
      doAssert r0.len == 0

      # Same instance is safe to reuse for a new batch.
      p.addQuery("SELECT $1::text", @[toPgParam("auto")])
      let r2 = await p.execute()
      doAssert r2.len == 1
      doAssert r2[0].queryResult.rows[0].getStr(0) == "auto"

      await conn.close()

    waitFor t()

  test "pipeline: autoReset clears state after executeIsolated (incl. on error)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn, autoReset = true)
      p.addQuery("SELECT 1::int4")
      p.addQuery("SELECT * FROM __definitely_missing_table__")
      p.addQuery("SELECT 2::int4")
      let ir = await p.executeIsolated()
      doAssert ir.results.len == 3
      doAssert ir.errors.len == 3
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] != nil
      doAssert ir.errors[2] == nil

      # After executeIsolated, autoReset should have cleared queued ops.
      let ir0 = await p.executeIsolated()
      doAssert ir0.results.len == 0
      doAssert ir0.errors.len == 0

      await conn.close()

    waitFor t()

  test "pipeline: autoReset clears state when execute raises":
    # execute() uses a single SYNC, so a failing op aborts the batch and the
    # await re-raises. Confirms the finally-path reset runs on raise.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn, autoReset = true)
      p.addExec("SELECT 1")
      p.addExec("INVALID SQL THAT WILL FAIL")
      p.addExec("SELECT 2")
      var gotError = false
      try:
        discard await p.execute()
      except PgError:
        gotError = true
      doAssert gotError

      # Connection should still be usable after the error.
      doAssert conn.state == csReady

      # autoReset must have cleared queued ops even though execute() raised.
      let r0 = await p.execute()
      doAssert r0.len == 0

      # Reused instance is healthy for a brand-new batch.
      p.addQuery("SELECT $1::int4", @[toPgParam(42'i32)])
      let r1 = await p.execute()
      doAssert r1.len == 1
      doAssert r1[0].queryResult.rows[0].getStr(0) == "42"

      await conn.close()

    waitFor t()

  test "pipeline: pool withPipeline":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_pipe_pool")
      discard
        await pool.exec("CREATE TABLE test_pipe_pool (id serial PRIMARY KEY, val text)")

      pool.withPipeline(p):
        p.addExec(
          "INSERT INTO test_pipe_pool (val) VALUES ($1)", @[toPgParam("pooled")]
        )
        p.addQuery("SELECT val FROM test_pipe_pool")
        let results = await p.execute()
        doAssert results.len == 2
        doAssert results[0].commandResult == "INSERT 0 1"
        doAssert results[1].queryResult.rows[0].getStr(0) == "pooled"

      discard await pool.exec("DROP TABLE test_pipe_pool")
      await pool.close()

    waitFor t()

  test "pipeline: query with multiple rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.addQuery("SELECT generate_series(1, 5)::int4 AS n")
      p.addQuery("SELECT generate_series(10, 12)::int4 AS m")
      let results = await p.execute()
      doAssert results.len == 2

      doAssert results[0].queryResult.rowCount == 5
      for i in 0 ..< 5:
        doAssert results[0].queryResult.rows[i].getStr(0) == $(i + 1)

      doAssert results[1].queryResult.rowCount == 3
      doAssert results[1].queryResult.rows[0].getStr(0) == "10"
      doAssert results[1].queryResult.rows[2].getStr(0) == "12"

      await conn.close()

    waitFor t()

  test "pipeline: query returning zero rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let p = newPipeline(conn)
      p.addQuery("SELECT 1::int4 WHERE false")
      p.addQuery("SELECT 42::int4")
      let results = await p.execute()
      doAssert results.len == 2

      doAssert results[0].queryResult.rowCount == 0
      doAssert results[1].queryResult.rowCount == 1
      doAssert results[1].queryResult.rows[0].getStr(0) == "42"

      await conn.close()

    waitFor t()

  test "pipeline: single op":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var p1 = newPipeline(conn)
      p1.addQuery("SELECT 'only'::text")
      let r1 = await p1.execute()
      doAssert r1.len == 1
      doAssert r1[0].queryResult.rows[0].getStr(0) == "only"

      var p2 = newPipeline(conn)
      p2.addExec("SELECT 1")
      let r2 = await p2.execute()
      doAssert r2.len == 1
      doAssert r2[0].kind == prkExec

      await conn.close()

    waitFor t()

  test "pipeline: cache full evicts LRU entries":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      # Fill the cache
      discard await conn.query("SELECT 1")
      discard await conn.query("SELECT 2")
      doAssert conn.stmtCache.len == 2

      # Pipeline with new SQL: evicts LRU entries
      let p = newPipeline(conn)
      p.addQuery("SELECT 100::int4")
      p.addQuery("SELECT 300::int4")
      let results = await p.execute()
      doAssert results.len == 2
      doAssert conn.stmtCache.len == 2
      doAssert conn.stmtCache.hasKey("SELECT 100::int4")
      doAssert conn.stmtCache.hasKey("SELECT 300::int4")

      doAssert results[0].queryResult.rows[0].getStr(0) == "100"
      doAssert results[1].queryResult.rows[0].getStr(0) == "300"

      await conn.close()

    waitFor t()

  test "pipeline: cache misses exceed capacity":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      # 3 cache misses with capacity 2: should not crash
      let p = newPipeline(conn)
      p.addQuery("SELECT 10::int4")
      p.addQuery("SELECT 20::int4")
      p.addQuery("SELECT 30::int4")
      let results = await p.execute()
      doAssert results.len == 3
      doAssert results[0].queryResult.rows[0].getStr(0) == "10"
      doAssert results[1].queryResult.rows[0].getStr(0) == "20"
      doAssert results[2].queryResult.rows[0].getStr(0) == "30"
      # Only first 2 are cached (3rd exceeds capacity)
      doAssert conn.stmtCache.len == 2

      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated basic":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_pipe_iso")
      discard
        await conn.exec("CREATE TABLE test_pipe_iso (id serial PRIMARY KEY, val text)")

      let p = newPipeline(conn)
      p.addExec("INSERT INTO test_pipe_iso (val) VALUES ($1)", @[toPgParam("a")])
      p.addQuery("SELECT 42::int4")
      p.addExec("INSERT INTO test_pipe_iso (val) VALUES ($1)", @[toPgParam("b")])
      let ir = await p.executeIsolated()
      doAssert ir.results.len == 3
      doAssert ir.errors.len == 3
      for i in 0 ..< 3:
        doAssert ir.errors[i] == nil
      doAssert ir.results[0].kind == prkExec
      doAssert ir.results[0].commandResult == "INSERT 0 1"
      doAssert ir.results[1].kind == prkQuery
      doAssert ir.results[1].queryResult.rows[0].getStr(0) == "42"
      doAssert ir.results[2].kind == prkExec

      let qr = await conn.query("SELECT val FROM test_pipe_iso ORDER BY id")
      doAssert qr.rowCount == 2
      doAssert qr.rows[0].getStr(0) == "a"
      doAssert qr.rows[1].getStr(0) == "b"

      discard await conn.exec("DROP TABLE test_pipe_iso")
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated error does not abort subsequent ops":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_pipe_iso2")
      discard await conn.exec(
        "CREATE TABLE test_pipe_iso2 (id serial PRIMARY KEY, val text NOT NULL)"
      )

      let p = newPipeline(conn)
      p.addExec("INSERT INTO test_pipe_iso2 (val) VALUES ($1)", @[toPgParam("ok")])
      # This will fail: NULL violates NOT NULL constraint
      p.addExec("INSERT INTO test_pipe_iso2 (val) VALUES (NULL)")
      p.addExec("INSERT INTO test_pipe_iso2 (val) VALUES ($1)", @[toPgParam("also_ok")])
      let ir = await p.executeIsolated()
      doAssert ir.results.len == 3
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] != nil
      doAssert ir.errors[2] == nil # NOT aborted, unlike execute()

      # Connection should still be usable
      doAssert conn.state == csReady
      let qr = await conn.query("SELECT val FROM test_pipe_iso2 ORDER BY id")
      doAssert qr.rowCount == 2
      doAssert qr.rows[0].getStr(0) == "ok"
      doAssert qr.rows[1].getStr(0) == "also_ok"

      discard await conn.exec("DROP TABLE test_pipe_iso2")
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated empty":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let p = newPipeline(conn)
      let ir = await p.executeIsolated()
      doAssert ir.results.len == 0
      doAssert ir.errors.len == 0
      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated with cache hit":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # Warm the cache
      discard await conn.query("SELECT $1::text", @[toPgParam("warm")])

      let p = newPipeline(conn)
      p.addQuery("SELECT $1::text", @[toPgParam("cached")])
      p.addQuery("SELECT $1::int4", @[toPgParam(99'i32)])
      let ir = await p.executeIsolated()
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] == nil
      doAssert ir.results[0].queryResult.rows[0].getStr(0) == "cached"
      doAssert ir.results[1].queryResult.rows[0].getStr(0) == "99"

      await conn.close()

    waitFor t()

  test "pipeline: executeIsolated timeout":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let p = newPipeline(conn)
      p.addQuery("SELECT pg_sleep(10)")
      var caught = false
      try:
        discard await p.executeIsolated(timeout = milliseconds(100))
      except PgTimeoutError:
        caught = true
      doAssert caught
      doAssert conn.state == csClosed

    waitFor t()

  test "pipeline: executeIsolated cache eviction":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      # Warm cache with 2 entries
      discard await conn.query("SELECT 1")
      discard await conn.query("SELECT 2")
      doAssert conn.stmtCache.len == 2

      # Pipeline 2 new queries via executeIsolated => evicts both old entries
      let p = newPipeline(conn)
      p.addQuery("SELECT 100::int4")
      p.addQuery("SELECT 200::int4")
      let ir = await p.executeIsolated()
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] == nil
      doAssert ir.results[0].queryResult.rows[0].getStr(0) == "100"
      doAssert ir.results[1].queryResult.rows[0].getStr(0) == "200"

      doAssert conn.stmtCache.len == 2
      doAssert conn.stmtCache.hasKey("SELECT 100::int4")
      doAssert conn.stmtCache.hasKey("SELECT 200::int4")

      await conn.close()

    waitFor t()

  test "pipeline: saves paramOids and invalidates on OID mismatch (execute)":
    # Pipeline must capture ParameterDescription on cache-miss and validate
    # cached paramOids on cache-hit — the same protection commit a7b656bd
    # added for query/exec. Without it, re-binding the same SQL with a
    # different parameter type would silently reinterpret bytes under the
    # original parse-time OID.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1 AS v"
      var p1 = newPipeline(conn)
      p1.addQuery(sql, @[toPgParam(123'i64)])
      let r1 = await p1.execute()
      doAssert r1[0].queryResult.rows[0].getInt64(0) == 123
      doAssert conn.stmtCache[sql].paramOids == @[OidInt8]
      let firstName = conn.stmtCache[sql].name

      # Same SQL, different OID (int4 vs int8) → cache eviction + re-parse.
      var p2 = newPipeline(conn)
      p2.addQuery(sql, @[toPgParam(7'i32)])
      let r2 = await p2.execute()
      doAssert r2[0].queryResult.rows[0].getInt(0) == 7
      doAssert conn.stmtCache.len == 1
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidInt4]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "pipeline: invalidates on OID mismatch (executeIsolated)":
    # Same fix, executeIsolated path (per-op SYNC). Each op has its own
    # ReadyForQuery, but the cache-miss paramOids capture and cache-hit OID
    # validation must both still trigger.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1 AS v"
      var p1 = newPipeline(conn)
      p1.addQuery(sql, @[toPgParam(123'i64)])
      let ir1 = await p1.executeIsolated()
      doAssert ir1.errors[0] == nil
      doAssert ir1.results[0].queryResult.rows[0].getInt64(0) == 123
      doAssert conn.stmtCache[sql].paramOids == @[OidInt8]
      let firstName = conn.stmtCache[sql].name

      var p2 = newPipeline(conn)
      p2.addQuery(sql, @[toPgParam(7'i32)])
      let ir2 = await p2.executeIsolated()
      doAssert ir2.errors[0] == nil
      doAssert ir2.results[0].queryResult.rows[0].getInt(0) == 7
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidInt4]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "pipeline: PgParamInline saves paramOids and invalidates on mismatch":
    # Inline param path uses a separate SoA storage for OIDs; pin that the
    # cache-hit check threads through ``p.inlineOids`` and the cache-miss
    # path still stores OIDs even though Parse came from the inline buffer.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1 AS v"
      var p1 = newPipeline(conn)
      p1.addQuery(sql, [toPgParamInline(1'i32)])
      let r1 = await p1.execute()
      doAssert r1[0].queryResult.rows[0].getInt(0) == 1
      doAssert conn.stmtCache[sql].paramOids == @[OidInt4]
      let firstName = conn.stmtCache[sql].name

      var p2 = newPipeline(conn)
      p2.addQuery(sql, [toPgParamInline("hello")])
      let r2 = await p2.execute()
      doAssert r2[0].queryResult.rows[0].getStr(0) == "hello"
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidText]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "pipeline: matching OIDs reuse cached statement":
    # The OID check must not regress the happy path: two pipeline calls with
    # the same SQL and same OIDs should share one server-side statement.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1::int4 AS v"
      var p1 = newPipeline(conn)
      p1.addQuery(sql, @[toPgParam(1'i32)])
      discard await p1.execute()
      let firstName = conn.stmtCache[sql].name

      var p2 = newPipeline(conn)
      p2.addQuery(sql, @[toPgParam(2'i32)])
      let r2 = await p2.execute()
      doAssert r2[0].queryResult.rows[0].getInt(0) == 2
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache[sql].name == firstName

      await conn.close()

    waitFor t()

  test "pipeline: cross-path OID mismatch with prior conn.query":
    # ``query`` populates the cache with paramOids; a follow-up pipeline call
    # that finds the entry as a cache-hit must run the OID check and
    # invalidate when types differ. Pins interop between the two cache
    # populators.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1 AS v"
      let r0 = await conn.query(sql, @[toPgParam(123'i64)])
      doAssert r0.rows[0].getInt64(0) == 123
      doAssert conn.stmtCache[sql].paramOids == @[OidInt8]
      let firstName = conn.stmtCache[sql].name

      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(7'i32)])
      let r1 = await p.execute()
      doAssert r1[0].queryResult.rows[0].getInt(0) == 7
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidInt4]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "pipeline: addExec invalidates on OID mismatch":
    # ``addExec`` shares ``buildSendPhase`` with ``addQuery`` but lacks
    # RowDescription on cache-miss. Pin that the paramOids capture from
    # ParameterDescription still happens, and that cache-hit OID validation
    # kicks in for non-query ops.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_pipe_exec_oid")
      discard await conn.exec(
        "CREATE TABLE test_pipe_exec_oid (id serial PRIMARY KEY, v int)"
      )

      let sql = "INSERT INTO test_pipe_exec_oid (v) VALUES ($1)"
      var p1 = newPipeline(conn)
      p1.addExec(sql, @[toPgParam(1'i64)])
      let r1 = await p1.execute()
      doAssert r1[0].commandResult == "INSERT 0 1"
      doAssert conn.stmtCache[sql].paramOids == @[OidInt8]
      let firstName = conn.stmtCache[sql].name

      var p2 = newPipeline(conn)
      p2.addExec(sql, @[toPgParam(2'i32)])
      let r2 = await p2.execute()
      doAssert r2[0].commandResult == "INSERT 0 1"
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidInt4]
      doAssert entry.name != firstName

      let qr = await conn.query("SELECT v FROM test_pipe_exec_oid ORDER BY id")
      doAssert qr.rowCount == 2
      doAssert qr.rows[0].getInt(0) == 1
      doAssert qr.rows[1].getInt(0) == 2

      discard await conn.exec("DROP TABLE test_pipe_exec_oid")
      await conn.close()

    waitFor t()

  test "pipeline: same SQL repeated in one batch Parses once":
    # Three ops with identical SQL and identical OIDs must collapse to one
    # server-side prepared statement. Before in-flight dedup, each op got a
    # fresh stmtName via nextStmtName(); only the last addStmtCache survived,
    # leaving N-1 orphaned prepared statements on the session.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1::int8 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(1'i64)])
      p.addQuery(sql, @[toPgParam(2'i64)])
      p.addQuery(sql, @[toPgParam(3'i64)])
      let rs = await p.execute()
      doAssert rs[0].queryResult.rows[0].getInt64(0) == 1
      doAssert rs[1].queryResult.rows[0].getInt64(0) == 2
      doAssert rs[2].queryResult.rows[0].getInt64(0) == 3

      doAssert conn.stmtCache.len == 1
      let cachedName = conn.stmtCache[sql].name

      # Verify the server only has the one statement we tracked — no orphans.
      let pq = await conn.simpleQuery("SELECT name FROM pg_prepared_statements")
      doAssert pq[0].rowCount == 1
      doAssert pq[0].rows[0].getStr(0) == cachedName

      await conn.close()

    waitFor t()

  test "pipeline: same SQL repeated (executeIsolated) Parses once":
    # per-op SYNC path: each op gets its own ReadyForQuery, but the in-flight
    # entry must persist across those Sync boundaries because prepared
    # statements are not torn down on Sync.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1::int8 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(1'i64)])
      p.addQuery(sql, @[toPgParam(2'i64)])
      p.addQuery(sql, @[toPgParam(3'i64)])
      let ir = await p.executeIsolated()
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] == nil
      doAssert ir.errors[2] == nil
      doAssert ir.results[0].queryResult.rows[0].getInt64(0) == 1
      doAssert ir.results[1].queryResult.rows[0].getInt64(0) == 2
      doAssert ir.results[2].queryResult.rows[0].getInt64(0) == 3

      doAssert conn.stmtCache.len == 1
      let cachedName = conn.stmtCache[sql].name
      let pq = await conn.simpleQuery("SELECT name FROM pg_prepared_statements")
      doAssert pq[0].rowCount == 1
      doAssert pq[0].rows[0].getStr(0) == cachedName

      await conn.close()

    waitFor t()

  test "pipeline: same SQL with inline params Parses once":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1::int4 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, [toPgParamInline(10'i32)])
      p.addQuery(sql, [toPgParamInline(20'i32)])
      let rs = await p.execute()
      doAssert rs[0].queryResult.rows[0].getInt(0) == 10
      doAssert rs[1].queryResult.rows[0].getInt(0) == 20

      doAssert conn.stmtCache.len == 1
      let pq = await conn.simpleQuery("SELECT name FROM pg_prepared_statements")
      doAssert pq[0].rowCount == 1
      doAssert pq[0].rows[0].getStr(0) == conn.stmtCache[sql].name

      await conn.close()

    waitFor t()

  test "pipeline: same SQL with mismatched OIDs in one batch":
    # Mid-batch OID change: op 0 Parses with int8, op 1 wants int4. The
    # in-flight entry's OIDs don't match, so a fresh Parse is emitted. The
    # cache must end with only the latest (type-correct) stmt, and the int8
    # stmt is Closed at the head of the next operation, not mid-batch.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(100'i64)])
      p.addQuery(sql, @[toPgParam(7'i32)])
      let rs = await p.execute()
      doAssert rs[0].queryResult.rows[0].getInt64(0) == 100
      doAssert rs[1].queryResult.rows[0].getInt(0) == 7

      doAssert conn.stmtCache.len == 1
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidInt4]
      doAssert conn.pendingStmtCloses.len == 1

      discard await conn.query("SELECT 1")
      let pq = await conn.simpleQuery(
        "SELECT name FROM pg_prepared_statements WHERE statement = '" & sql & "'"
      )
      doAssert pq[0].rowCount == 1
      doAssert pq[0].rows[0].getStr(0) == entry.name

      await conn.close()

    waitFor t()

  test "pipeline: same SQL three ops, OID changes after a share":
    # The hardest interleave: op 0 cacheMiss (int8) — op 1 cacheShare (int8)
    # — op 2 OID mismatch (int4). Settling in op order caches op 0's stmt and
    # then replaces it with op 2's, queueing op 0's Close for the next
    # operation, so op 1's share is still valid when it runs.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(1'i64)])
      p.addQuery(sql, @[toPgParam(2'i64)])
      p.addQuery(sql, @[toPgParam(3'i32)])
      let rs = await p.execute()
      doAssert rs[0].queryResult.rows[0].getInt64(0) == 1
      doAssert rs[1].queryResult.rows[0].getInt64(0) == 2
      doAssert rs[2].queryResult.rows[0].getInt(0) == 3

      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache[sql].paramOids == @[OidInt4]
      doAssert conn.pendingStmtCloses.len == 1

      discard await conn.query("SELECT 1")
      let pq = await conn.simpleQuery(
        "SELECT name FROM pg_prepared_statements WHERE statement = '" & sql & "'"
      )
      doAssert pq[0].rowCount == 1
      doAssert pq[0].rows[0].getStr(0) == conn.stmtCache[sql].name

      await conn.close()

    waitFor t()

  test "pipeline: a Close decided mid-batch survives a failing op":
    # The backend skips everything after a failing op up to Sync. A Close the
    # build wrote there would be skipped while its name was forgotten, so
    # every statement the server still holds must be cached or queued.
    proc untracked(conn: PgConnection): Future[seq[string]] {.async.} =
      let rs = await conn.simpleQuery(
        "SELECT name FROM pg_prepared_statements WHERE name LIKE '\\_sc\\_%' ORDER BY name"
      )
      for r in rs[0].rows:
        let name = r.getStr(0)
        var tracked = name in conn.pendingStmtCloses
        for _, c in conn.stmtCache:
          tracked = tracked or c.name == name
        if not tracked:
          result.add name

    proc t() {.async.} =
      # Eviction: the second miss needs room only after the failing op.
      block:
        let conn = await connect(plainConfig())
        `stmtCacheCapacity=`(conn, 2) # the setter, not the field (privateAccess)
        discard await conn.query("SELECT 1")
        discard await conn.query("SELECT 2")
        let p = newPipeline(conn)
        p.addExec("SELECT 1/0")
        p.addQuery("SELECT 3")
        var raised = false
        try:
          discard await p.execute()
        except PgQueryError:
          raised = true
        doAssert raised
        doAssert (await conn.untracked()).len == 0
        await conn.close()

      # Superseded: the later same-SQL Parse sits after the failing op.
      block:
        let conn = await connect(plainConfig())
        let p = newPipeline(conn)
        p.addExec("SELECT $1", @[toPgParam(1'i32)])
        p.addExec("SELECT 1/0")
        p.addExec("SELECT $1", @[toPgParam("x")])
        var raised = false
        try:
          discard await p.execute()
        except PgQueryError:
          raised = true
        doAssert raised
        doAssert (await conn.untracked()).len == 0
        # The statement that ran before the failure is cached, not dropped.
        doAssert conn.stmtCache["SELECT $1"].paramOids == @[OidInt4]
        await conn.close()

    waitFor t()

  test "pipeline: an exec cache miss keeps the row description":
    # A later query hitting the entry decodes rows from the cached fields; an
    # exec that cached none would make that query return no rows.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 7::int4 AS v"
      let p = newPipeline(conn)
      p.addExec(sql)
      discard await p.execute()
      doAssert conn.stmtCache[sql].fields.len == 1

      let r = await conn.query(sql)
      doAssert r.rows.len == 1
      doAssert r.rows[0].getInt(0) == 7
      await conn.close()

    waitFor t()

  test "pipeline: same SQL repeated under capacity=1 stays leak-free":
    # If N same-SQL ops were each Parsed separately, eviction would close the
    # previously-tracked stmt but the in-pipeline duplicates would still
    # orphan server-side. With dedup, one stmt suffices regardless of cache
    # capacity.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 1

      let sql = "SELECT $1::int4 AS v"
      var p = newPipeline(conn)
      for i in 0 ..< 5:
        p.addQuery(sql, @[toPgParam(int32(i))])
      let rs = await p.execute()
      for i in 0 ..< 5:
        doAssert rs[i].queryResult.rows[0].getInt(0) == i

      doAssert conn.stmtCache.len == 1
      let pq = await conn.simpleQuery("SELECT name FROM pg_prepared_statements")
      doAssert pq[0].rowCount == 1
      doAssert pq[0].rows[0].getStr(0) == conn.stmtCache[sql].name

      await conn.close()

    waitFor t()

  test "pipeline: rfBinary same SQL — cacheShare op decodes binary correctly":
    # Regression for cacheShare's RowData metadata: cacheShare ops skip
    # Describe(Statement) but still emit Describe(Portal), so they get a
    # RowDescription with server-confirmed binary formatCodes. Without
    # mirroring those into RowData.colFormats / colTypeOids, isBinaryCol
    # would report false and binary bytes would be decoded as text, giving
    # garbage (or raising on non-printable bytes).
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1::int8 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(11'i64)], rfBinary)
      p.addQuery(sql, @[toPgParam(22'i64)], rfBinary)
      p.addQuery(sql, @[toPgParam(33'i64)], rfBinary)
      let rs = await p.execute()
      doAssert rs[0].queryResult.rows[0].getInt64(0) == 11
      doAssert rs[1].queryResult.rows[0].getInt64(0) == 22
      doAssert rs[2].queryResult.rows[0].getInt64(0) == 33
      # All three ops must see binary metadata on column 0. Op 0 is cacheMiss
      # (Describe(Statement) path), ops 1/2 are cacheShare (Describe(Portal)
      # path) — both must yield isBinaryCol == true.
      doAssert rs[0].queryResult.rows[0].isBinaryCol(0)
      doAssert rs[1].queryResult.rows[0].isBinaryCol(0)
      doAssert rs[2].queryResult.rows[0].isBinaryCol(0)

      doAssert conn.stmtCache.len == 1
      await conn.close()

    waitFor t()

  test "pipeline: rfBinary same SQL via executeIsolated — cacheShare decodes":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let sql = "SELECT $1::int8 AS v"
      var p = newPipeline(conn)
      p.addQuery(sql, @[toPgParam(100'i64)], rfBinary)
      p.addQuery(sql, @[toPgParam(200'i64)], rfBinary)
      let ir = await p.executeIsolated()
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] == nil
      doAssert ir.results[0].queryResult.rows[0].getInt64(0) == 100
      doAssert ir.results[1].queryResult.rows[0].getInt64(0) == 200
      doAssert ir.results[0].queryResult.rows[0].isBinaryCol(0)
      doAssert ir.results[1].queryResult.rows[0].isBinaryCol(0)

      doAssert conn.stmtCache.len == 1
      await conn.close()

    waitFor t()
