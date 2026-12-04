import std/[unittest, options, strutils, tables, importutils, net]
from std/times import DateTime, Month, dateTime, utc, `==`

import
  ../async_postgres/
    [async_backend, pg_protocol, pg_types, pg_client, pg_pool, pg_connection, pg_sql]
import ../async_postgres/pg_client/core
import ../async_postgres/pg_connection/types

import e2e_common

privateAccess(PgConnection)

type
  MapMood = enum
    mmHappy = "happy"
    mmSad = "sad"

  MapPair = object
    n: int32
    label: string

  MapRow = object
    id: int64
    userName: string
    nick: Option[string]
    createdAt: DateTime
    birthday: DateTime
    seenAt: DateTime
    mood: MapMood
    pair: MapPair
    tags: seq[string]
    score {.pgColumn: "Score".}: float64

pgComposite(MapPair)

const mapRowSql =
  "SELECT 1::int8 AS id, 'ann'::text AS user_name, NULL::text AS nick," &
  " '2024-01-15 10:30:00+00'::timestamptz AS created_at," &
  " '2000-02-29'::date AS birthday, '2024-01-15 10:30:00'::timestamp AS seen_at," &
  " 'sad'::test_e2e_map_mood AS mood, ROW(3, 'a b')::test_e2e_map_pair AS pair," &
  " ARRAY['x', 'y'] AS tags, 1.5::float8 AS \"Score\""

proc checkMapRow(r: MapRow) =
  doAssert r.id == 1
  doAssert r.userName == "ann"
  doAssert r.nick.isNone
  doAssert r.createdAt == dateTime(2024, mJan, 15, 10, 30, 0, zone = utc())
  doAssert r.birthday == dateTime(2000, mFeb, 29, zone = utc())
  doAssert r.seenAt == dateTime(2024, mJan, 15, 10, 30, 0, zone = utc())
  doAssert r.mood == mmSad
  doAssert r.pair == MapPair(n: 3, label: "a b")
  doAssert r.tags == @["x", "y"]
  doAssert r.score == 1.5

proc createMapTypes(conn: PgConnection) {.async.} =
  discard await conn.simpleQuery(
    "DROP TYPE IF EXISTS test_e2e_map_mood; DROP TYPE IF EXISTS test_e2e_map_pair;" &
      " CREATE TYPE test_e2e_map_mood AS ENUM ('happy', 'sad');" &
      " CREATE TYPE test_e2e_map_pair AS (n int4, label text)"
  )

proc dropMapTypes(conn: PgConnection) {.async.} =
  discard
    await conn.simpleQuery("DROP TYPE test_e2e_map_mood; DROP TYPE test_e2e_map_pair")

suite "E2E: Column Name Access":
  test "columnIndex on QueryResult":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res = await conn.query("SELECT 42::int4 AS id, 'alice'::text AS name")
      doAssert res.columnIndex("id") == 0
      doAssert res.columnIndex("name") == 1
      doAssert res.rows[0].getInt(res.columnIndex("id")) == 42'i32
      doAssert res.rows[0].getStr(res.columnIndex("name")) == "alice"
      await conn.close()

    waitFor t()

  test "columnMap for repeated access":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res =
        await conn.query("SELECT 1::int4 AS a, 'x'::text AS b UNION ALL SELECT 2, 'y'")
      let cols = res.fields.columnMap()
      doAssert res.rows[0].getInt(cols["a"]) == 1'i32
      doAssert res.rows[0].getStr(cols["b"]) == "x"
      doAssert res.rows[1].getInt(cols["a"]) == 2'i32
      doAssert res.rows[1].getStr(cols["b"]) == "y"
      await conn.close()

    waitFor t()

  test "columnIndex on PreparedStatement":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let stmt =
        await conn.prepare("col_idx_stmt", "SELECT $1::int4 AS val, $2::text AS label")
      doAssert stmt.columnIndex("val") == 0
      doAssert stmt.columnIndex("label") == 1
      let res = await stmt.execute(@[toPgParam(99'i32), toPgParam("test")])
      doAssert res.rows[0].getInt(stmt.columnIndex("val")) == 99'i32
      doAssert res.rows[0].getStr(stmt.columnIndex("label")) == "test"
      await stmt.close()
      await conn.close()

    waitFor t()

  test "fields iteration on PreparedStatement":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let stmt = await conn.prepare(
        "fields_iter_stmt", "SELECT $1::int4 AS val, $2::text AS label"
      )
      var names: seq[string]
      for f in stmt.fields:
        names.add f.name
      doAssert names == @["val", "label"]
      var indexed: seq[(int, string)]
      for i, f in stmt.fields:
        indexed.add (i, f.name)
      doAssert indexed == @[(0, "val"), (1, "label")]
      await stmt.close()
      await conn.close()

    waitFor t()

  test "columnIndex raises for missing column":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res = await conn.query("SELECT 1 AS x")
      var raised = false
      try:
        discard res.columnIndex("nonexistent")
      except PgTypeError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "name-based row accessors via rows()":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res = await conn.query(
        "SELECT 42::int4 AS id, 'alice'::text AS name, true::bool AS active, 3.14::float8 AS score"
      )
      doAssert res.rows.len == 1
      let row = res.rows[0]
      doAssert row.getInt("id") == 42'i32
      doAssert row.getStr("name") == "alice"
      doAssert row.getBool("active") == true
      doAssert abs(row.getFloat("score") - 3.14) < 0.001
      doAssert row.isNull("name") == false
      await conn.close()

    waitFor t()

  test "name-based row accessors via items iterator":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res =
        await conn.query("SELECT 1::int4 AS v UNION ALL SELECT 2 UNION ALL SELECT 3")
      var vals: seq[int32]
      for row in res:
        vals.add(row.getInt("v"))
      doAssert vals == @[1'i32, 2'i32, 3'i32]
      await conn.close()

    waitFor t()

  test "name-based Opt accessors":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res = await conn.query("SELECT 10::int4 AS a, NULL::text AS b")
      let row = res.rows[0]
      doAssert row.getIntOpt("a") == some(10'i32)
      doAssert row.getStrOpt("b").isNone
      await conn.close()

    waitFor t()

  test "name-based queryRowOpt accessors":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let rowOpt =
        await conn.queryRowOpt("SELECT 99::int8 AS big, 'hello'::text AS msg")
      doAssert rowOpt.isSome
      let row = rowOpt.get
      doAssert row.getInt64("big") == 99'i64
      doAssert row.getStr("msg") == "hello"
      await conn.close()

    waitFor t()

  test "name-based accessor raises on missing column":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let res = await conn.query("SELECT 1::int4 AS x")
      let row = res.rows[0]
      var raised = false
      try:
        discard row.getStr("nonexistent")
      except PgTypeError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "name-based accessor raises without field metadata":
    proc t() {.async.} =
      # Row constructed manually without fields
      let row: Row = @[some(@[byte(49)])]
      var raised = false
      try:
        discard row.getStr("x")
      except PgTypeError:
        raised = true
      doAssert raised

    waitFor t()

suite "E2E: Row Mapping":
  test "to reads the same object from text and binary columns":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      await createMapTypes(conn)
      # rfAuto reads text on the first run and binary-safe columns in binary
      # once the statement is cached.
      let first = await conn.query(mapRowSql)
      let cached = await conn.query(mapRowSql)
      let binary = await conn.query(mapRowSql, resultFormat = rfBinary)
      doAssert not first.rows[0].isBinaryCol(0)
      doAssert cached.rows[0].isBinaryCol(0)
      for qr in [first, cached, binary]:
        let rows = qr.to(seq[MapRow])
        doAssert rows.len == 1
        checkMapRow(rows[0])
        checkMapRow(qr.rows[0].to(MapRow))
      await dropMapTypes(conn)
      await conn.close()

    waitFor t()

  test "to maps simple-query rows by their field types":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      await createMapTypes(conn)
      let results = await conn.simpleQuery(mapRowSql)
      checkMapRow(results[0].to(seq[MapRow])[0])
      await dropMapTypes(conn)
      await conn.close()

    waitFor t()

  test "to maps every row and reports a NULL by field":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.query(
        "SELECT g AS id, CASE WHEN g = 2 THEN NULL ELSE 'n' || g END AS name" &
          " FROM generate_series(1, 3) g"
      )
      let opt = qr.to(seq[tuple[id: int, name: Option[string]]])
      doAssert opt ==
        @[
          (id: 1, name: some("n1")),
          (id: 2, name: none(string)),
          (id: 3, name: some("n3")),
        ]
      try:
        discard qr.to(seq[tuple[id: int, name: string]])
        doAssert false
      except PgTypeError as e:
        doAssert e.msg.startsWith("tuple[id: int, name: string].name: ")
      await conn.close()

    waitFor t()

  test "queryRow result maps by position":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let row = await conn.queryRow("SELECT 5::int4, 'five'::text")
      doAssert row.to((int32, string)) == (5'i32, "five")
      await conn.close()

    waitFor t()

suite "E2E: Convenience Query Methods":
  test "queryRowOpt returns first row":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let row = await conn.queryRowOpt("SELECT 1 AS a, 'hello' AS b")
      doAssert row.isSome
      doAssert row.get.getStr(0) == "1"
      doAssert row.get.getStr(1) == "hello"
      await conn.close()

    waitFor t()

  test "queryRowOpt returns none for empty result":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let row = await conn.queryRowOpt("SELECT 1 WHERE false")
      doAssert row.isNone
      await conn.close()

    waitFor t()

  test "queryRow returns first row":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let row = await conn.queryRow("SELECT 1 AS a, 'hello' AS b")
      doAssert row.getStr(0) == "1"
      doAssert row.getStr(1) == "hello"
      await conn.close()

    waitFor t()

  test "queryRow raises on no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.queryRow("SELECT 1 WHERE false")
      except PgNoRowsError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "queryValue returns scalar":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValue("SELECT 42")
      doAssert val == "42"
      await conn.close()

    waitFor t()

  test "queryValue raises on no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.queryValue("SELECT 1 WHERE false")
      except PgNoRowsError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "queryValue raises on NULL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.queryValue("SELECT NULL::text")
      except PgNullError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "queryValueOrDefault returns value":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOrDefault("SELECT 'yes'")
      doAssert val == "yes"
      await conn.close()

    waitFor t()

  test "queryValueOrDefault returns default on no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOrDefault("SELECT 1 WHERE false", default = "nope")
      doAssert val == "nope"
      await conn.close()

    waitFor t()

  test "queryValueOrDefault returns default on NULL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val =
        await conn.queryValueOrDefault("SELECT NULL::text", default = "fallback")
      doAssert val == "fallback"
      await conn.close()

    waitFor t()

  test "queryValue with typedesc returns typed value":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValue(int64, "SELECT 42")
      doAssert val == 42'i64
      let fval = await conn.queryValue(float64, "SELECT 3.14::float8")
      doAssert abs(fval - 3.14) < 0.001
      let bval = await conn.queryValue(bool, "SELECT true")
      doAssert bval == true
      let sval = await conn.queryValue(string, "SELECT 'hello'")
      doAssert sval == "hello"
      await conn.close()

    waitFor t()

  test "queryValue with typedesc raises on no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.queryValue(int32, "SELECT 1 WHERE false")
      except PgNoRowsError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "queryValue with typedesc raises on NULL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.queryValue(int64, "SELECT NULL::int8")
      except PgNullError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "queryValueOrDefault with typedesc":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val =
        await conn.queryValueOrDefault(int64, "SELECT 1 WHERE false", default = -1'i64)
      doAssert val == -1'i64
      let val2 = await conn.queryValueOrDefault(int64, "SELECT 99", default = 0'i64)
      doAssert val2 == 99'i64
      await conn.close()

    waitFor t()

  test "queryValueOrDefault infers type from default":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOrDefault("SELECT 1 WHERE false", default = -1'i64)
      doAssert val == -1'i64
      let val2 = await conn.queryValueOrDefault("SELECT 42", default = 0'i32)
      doAssert val2 == 42'i32
      await conn.close()

    waitFor t()

  test "queryValueOpt returns some on value":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOpt("SELECT 'hello'")
      doAssert val == some("hello")
      await conn.close()

    waitFor t()

  test "queryValueOpt returns none on no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOpt("SELECT 1 WHERE false")
      doAssert val.isNone
      await conn.close()

    waitFor t()

  test "queryValueOpt returns none on NULL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOpt("SELECT NULL::text")
      doAssert val.isNone
      await conn.close()

    waitFor t()

  test "queryValueOpt with typedesc returns some":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOpt(int64, "SELECT 42")
      doAssert val == some(42'i64)
      await conn.close()

    waitFor t()

  test "queryValueOpt with typedesc returns none on no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOpt(int32, "SELECT 1 WHERE false")
      doAssert val.isNone
      await conn.close()

    waitFor t()

  test "queryValueOpt with typedesc returns none on NULL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let val = await conn.queryValueOpt(int64, "SELECT NULL::int8")
      doAssert val.isNone
      await conn.close()

    waitFor t()

  test "queryExists returns true when rows exist":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let exists = await conn.queryExists("SELECT 1")
      doAssert exists
      await conn.close()

    waitFor t()

  test "queryExists returns false when no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let exists = await conn.queryExists("SELECT 1 WHERE false")
      doAssert not exists
      await conn.close()

    waitFor t()

  test "exec().affectedRows returns affected row count":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("CREATE TEMP TABLE ea_test (id int)")
      discard await conn.exec("INSERT INTO ea_test VALUES (1), (2), (3)")
      let cr = await conn.exec("DELETE FROM ea_test WHERE id > 1", newSeq[PgParam]())
      doAssert cr.affectedRows == 2
      await conn.close()

    waitFor t()

  test "queryColumn returns column values":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let vals = await conn.queryColumn("SELECT generate_series(1,3)::text")
      doAssert vals == @["1", "2", "3"]
      await conn.close()

    waitFor t()

  test "queryColumn raises on NULL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.queryColumn("SELECT NULL::text")
      except PgNullError:
        raised = true
      doAssert raised
      await conn.close()

    waitFor t()

  test "queryRowOpt returns only first row from multiple":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let row = await conn.queryRowOpt("SELECT generate_series(10,12)::text AS v")
      doAssert row.isSome
      doAssert row.get.getStr(0) == "10"
      await conn.close()

    waitFor t()

  test "queryColumn returns empty seq for no rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let vals = await conn.queryColumn("SELECT 1::text WHERE false")
      doAssert vals.len == 0
      await conn.close()

    waitFor t()

  test "exec().affectedRows returns 0 when no rows affected":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("CREATE TEMP TABLE ea_zero (id int)")
      let cr = await conn.exec("DELETE FROM ea_zero WHERE id = 999", newSeq[PgParam]())
      doAssert cr.affectedRows == 0
      await conn.close()

    waitFor t()

  test "queryRowOpt with params":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let row =
        await conn.queryRowOpt("SELECT $1::int + $2::int", @[3.toPgParam, 4.toPgParam])
      doAssert row.isSome
      doAssert row.get.getStr(0) == "7"
      await conn.close()

    waitFor t()

  test "query Row survives subsequent queries (lifetime bug)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr1 = await conn.query("SELECT 'x'")
      let qr2 = await conn.query("SELECT 'y'")
      doAssert qr1.rowCount == 1
      doAssert qr2.rowCount == 1
      let row1 = initRow(qr1.data, 0)
      let row2 = initRow(qr2.data, 0)
      doAssert row1.getStr(0) == "x", "qr1 data was invalidated by qr2"
      doAssert row2.getStr(0) == "y"
      await conn.close()

    waitFor t()

  test "pool queryRowOpt":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let row = await pool.queryRowOpt("SELECT 'pooled'")
      doAssert row.isSome
      doAssert row.get.getStr(0) == "pooled"
      await pool.close()

    waitFor t()

  test "pool queryRow":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let row = await pool.queryRow("SELECT 'pooled' AS v")
      doAssert row.getStr("v") == "pooled"
      await pool.close()

    waitFor t()

  test "pool queryRow raises on no rows":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      var raised = false
      try:
        discard await pool.queryRow("SELECT 1 WHERE false")
      except PgNoRowsError:
        raised = true
      doAssert raised
      await pool.close()

    waitFor t()

  test "pool queryValue":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val = await pool.queryValue("SELECT 99")
      doAssert val == "99"
      await pool.close()

    waitFor t()

  test "pool queryValue raises on no rows":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      var raised = false
      try:
        discard await pool.queryValue("SELECT 1 WHERE false")
      except PgNoRowsError:
        raised = true
      doAssert raised
      await pool.close()

    waitFor t()

  test "pool queryValue raises on NULL":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      var raised = false
      try:
        discard await pool.queryValue("SELECT NULL::text")
      except PgNullError:
        raised = true
      doAssert raised
      await pool.close()

    waitFor t()

  test "pool queryExists":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      doAssert (await pool.queryExists("SELECT 1"))
      doAssert not (await pool.queryExists("SELECT 1 WHERE false"))
      await pool.close()

    waitFor t()

  test "pool exec().affectedRows":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      try:
        # Not TEMP: consecutive pool calls may land on different connections.
        discard await pool.exec("DROP TABLE IF EXISTS pool_ea2")
        discard await pool.exec("CREATE TABLE pool_ea2 (id int)")
        try:
          discard await pool.exec("INSERT INTO pool_ea2 VALUES (1), (2)")
          let cr = await pool.exec("DELETE FROM pool_ea2")
          doAssert cr.affectedRows == 2
        finally:
          discard await pool.exec("DROP TABLE IF EXISTS pool_ea2")
      finally:
        await pool.close()

    waitFor t()

  test "pool queryColumn":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let vals = await pool.queryColumn("SELECT generate_series(10,12)::text")
      doAssert vals == @["10", "11", "12"]
      await pool.close()

    waitFor t()

  test "pool queryValueOrDefault":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val = await pool.queryValueOrDefault("SELECT 1 WHERE false", default = "x")
      doAssert val == "x"
      let val2 = await pool.queryValueOrDefault("SELECT 'ok'")
      doAssert val2 == "ok"
      await pool.close()

    waitFor t()

  test "pool queryValue with typedesc":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val = await pool.queryValue(int64, "SELECT 123")
      doAssert val == 123'i64
      await pool.close()

    waitFor t()

  test "pool queryValue with typedesc raises on no rows":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      var raised = false
      try:
        discard await pool.queryValue(int32, "SELECT 1 WHERE false")
      except PgNoRowsError:
        raised = true
      doAssert raised
      await pool.close()

    waitFor t()

  test "pool queryValue with typedesc raises on NULL":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      var raised = false
      try:
        discard await pool.queryValue(int64, "SELECT NULL::int8")
      except PgNullError:
        raised = true
      doAssert raised
      await pool.close()

    waitFor t()

  test "pool queryValueOrDefault with typedesc":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val =
        await pool.queryValueOrDefault(int32, "SELECT 1 WHERE false", default = -1'i32)
      doAssert val == -1'i32
      let val2 = await pool.queryValueOrDefault(int32, "SELECT 7", default = 0'i32)
      doAssert val2 == 7'i32
      await pool.close()

    waitFor t()

  test "pool queryValueOrDefault infers type from default":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val = await pool.queryValueOrDefault("SELECT 1 WHERE false", default = -1'i32)
      doAssert val == -1'i32
      let val2 = await pool.queryValueOrDefault("SELECT 7", default = 0'i32)
      doAssert val2 == 7'i32
      await pool.close()

    waitFor t()

  test "pool queryValueOpt":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val = await pool.queryValueOpt("SELECT 'ok'")
      doAssert val == some("ok")
      let none_val = await pool.queryValueOpt("SELECT 1 WHERE false")
      doAssert none_val.isNone
      await pool.close()

    waitFor t()

  test "pool queryValueOpt with typedesc":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 2))
      let val = await pool.queryValueOpt(int64, "SELECT 123")
      doAssert val == some(123'i64)
      let none_val = await pool.queryValueOpt(int32, "SELECT 1 WHERE false")
      doAssert none_val.isNone
      await pool.close()

    waitFor t()

  test "stmt cache: repeated query uses cache":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      doAssert conn.stmtCacheCapacity == 256
      doAssert conn.stmtCache.len == 0

      # First call: cache miss -> populates cache
      let r1 = await conn.query("SELECT 1 AS v")
      doAssert r1.rows[0].getStr(0) == "1"
      doAssert conn.stmtCache.len == 1

      # Second call: cache hit
      let r2 = await conn.query("SELECT 1 AS v")
      doAssert r2.rows[0].getStr(0) == "1"
      doAssert conn.stmtCache.len == 1 # no new entry

      await conn.close()

    waitFor t()

  test "stmt cache: repeated exec uses cache":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      discard await conn.exec("SELECT 1")
      doAssert conn.stmtCache.len == 1

      discard await conn.exec("SELECT 1")
      doAssert conn.stmtCache.len == 1

      # Different SQL gets its own entry
      discard await conn.exec("SELECT 2")
      doAssert conn.stmtCache.len == 2

      await conn.close()

    waitFor t()

  test "stmt cache: query with params":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query(
        "SELECT $1::int + $2::int AS sum", @[toPgParam("1"), toPgParam("2")]
      )
      doAssert r1.rows[0].getStr(0) == "3"
      doAssert conn.stmtCache.len == 1

      # Same SQL, different params: cache hit
      let r2 = await conn.query(
        "SELECT $1::int + $2::int AS sum", @[toPgParam("3"), toPgParam("4")]
      )
      doAssert r2.rows[0].getStr(0) == "7"
      doAssert conn.stmtCache.len == 1

      await conn.close()

    waitFor t()

  test "stmt cache: binary result format works with cache":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query("SELECT 42::int4", resultFormat = rfBinary)
      doAssert r1.rows[0].getInt(0) == 42
      doAssert conn.stmtCache.len == 1

      # Cache hit with binary format
      let r2 = await conn.query("SELECT 42::int4", resultFormat = rfBinary)
      doAssert r2.rows[0].getInt(0) == 42

      await conn.close()

    waitFor t()

  test "stmt cache: switching result format on cache hit decodes correctly":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # Cache the statement in binary format first.
      let rBin = await conn.query("SELECT 42::int4 AS v", resultFormat = rfBinary)
      doAssert rBin.rows[0].getInt(0) == 42
      doAssert conn.stmtCache.len == 1

      # Cache hit, but now request text. The decoder must follow the text wire
      # format this Bind requested, not the binary format cached at first Parse;
      # otherwise the ASCII bytes are reinterpreted as a big-endian int.
      let rText = await conn.query("SELECT 42::int4 AS v", resultFormat = rfText)
      doAssert conn.stmtCache.len == 1 # still a hit, no re-parse
      doAssert rText.rows[0].getStr(0) == "42"
      doAssert rText.rows[0].getInt(0) == 42

      # Switch back to binary on the same cached statement.
      let rBin2 = await conn.query("SELECT 42::int4 AS v", resultFormat = rfBinary)
      doAssert conn.stmtCache.len == 1
      doAssert rBin2.rows[0].getInt(0) == 42

      await conn.close()

    waitFor t()

  test "stmt cache: queryEach follows requested format on cache hit":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # Cache the statement in binary format via query.
      let rBin = await conn.query("SELECT 7::int4 AS v", resultFormat = rfBinary)
      doAssert rBin.rows[0].getInt(0) == 7
      doAssert conn.stmtCache.len == 1

      # Cache hit through queryEach with text: rows must decode as text.
      var values: seq[string]
      let rowCount = await conn.queryEach(
        "SELECT 7::int4 AS v",
        resultFormat = rfText,
        callback = proc(row: Row) =
          values.add(row.getStr(0)),
      )
      doAssert conn.stmtCache.len == 1
      doAssert rowCount == 1
      doAssert values == @["7"]

      await conn.close()

    waitFor t()

  test "queryEach records ParameterStatus into serverParams":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # queryEach dispatches messages through nextMessage, so GUC_REPORT
      # ParameterStatus updates (e.g. application_name) must reach serverParams.
      const newName = "queryeach_param_status_test"
      doAssert conn.serverParams.getOrDefault("application_name", "") != newName
      let rowCount = await conn.queryEach(
        "SET application_name = '" & newName & "'",
        callback = proc(row: Row) =
          discard,
      )
      doAssert rowCount == 0
      doAssert conn.serverParams.getOrDefault("application_name", "") == newName

      await conn.close()

    waitFor t()

  test "stmt cache: format switches do not mutate cached field metadata":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 42::int4 AS v"

      # First call populates the cache.
      let rBin = await conn.query(sql, resultFormat = rfBinary)
      doAssert rBin.rows[0].getInt(0) == 42
      doAssert conn.stmtCache.len == 1
      let cached = conn.stmtCache[sql]
      # Cached metadata must stay in the Describe(Statement) canonical form
      # (formatCode = text/0); the per-call format belongs in resultFormats/colFmts.
      doAssert cached.fields.len == 1
      doAssert cached.fields[0].formatCode == 0

      # QueryResult reflects the actual binary decode format.
      doAssert rBin.fields[0].formatCode == 1

      # Cache hit with a different format must not rewrite cached.fields.
      let rText = await conn.query(sql, resultFormat = rfText)
      doAssert conn.stmtCache.len == 1
      doAssert cached.fields[0].formatCode == 0
      doAssert rText.fields[0].formatCode == 0
      doAssert rText.rows[0].getStr(0) == "42"

      # Switch back to binary; cache metadata is still untouched.
      let rBin2 = await conn.query(sql, resultFormat = rfBinary)
      doAssert conn.stmtCache.len == 1
      doAssert cached.fields[0].formatCode == 0
      doAssert rBin2.fields[0].formatCode == 1
      doAssert rBin2.rows[0].getInt(0) == 42

      await conn.close()

    waitFor t()

  test "stmt cache: pipeline follows requested format on cache hit":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 42::int4 AS v"

      # Populate the cache via query. The cached column formats are binary for
      # int4 (a binary-safe type), independent of the format this call asked for.
      let rBin = await conn.query(sql, resultFormat = rfBinary)
      doAssert rBin.rows[0].getInt(0) == 42
      doAssert conn.stmtCache.len == 1

      # Cache hit through a pipeline requesting text: rows must decode as text,
      # following this op's Bind rather than the cached binary format.
      let p = newPipeline(conn)
      p.addQuery(sql, resultFormat = rfText)
      let rText = await p.execute()
      doAssert conn.stmtCache.len == 1 # still a hit, no re-parse
      doAssert rText[0].queryResult.rows[0].getStr(0) == "42"
      doAssert rText[0].queryResult.rows[0].getInt(0) == 42

      # Cache hit through a pipeline requesting binary still decodes correctly.
      let p2 = newPipeline(conn)
      p2.addQuery(sql, resultFormat = rfBinary)
      let rBin2 = await p2.execute()
      doAssert conn.stmtCache.len == 1
      doAssert rBin2[0].queryResult.rows[0].getInt(0) == 42

      await conn.close()

    waitFor t()

  test "stmt cache: pipeline format switch keeps cached metadata and honors no-override":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 42::int4 AS v"

      # Cache the statement (binary-preferred formats for int4).
      let rBin = await conn.query(sql, resultFormat = rfBinary)
      doAssert rBin.rows[0].getInt(0) == 42
      doAssert conn.stmtCache.len == 1
      let cached = conn.stmtCache[sql]
      # Cached metadata stays in the Describe(Statement) canonical form (text/0).
      doAssert cached.fields[0].formatCode == 0

      # Pipeline cache hit switching to text must not rewrite cached.fields, and
      # the returned QueryResult must reflect the actual text decode format.
      let p = newPipeline(conn)
      p.addQuery(sql, resultFormat = rfText)
      let rText = await p.execute()
      doAssert conn.stmtCache.len == 1
      doAssert cached.fields[0].formatCode == 0
      doAssert rText[0].queryResult.fields[0].formatCode == 0
      doAssert rText[0].queryResult.rows[0].getStr(0) == "42"

      # Pipeline cache hit with NO override (rfAuto) replays the cached
      # binary-preferred format: rows decode as binary and the returned metadata
      # reflects it, without the op freezing into a resolved format.
      let p2 = newPipeline(conn)
      p2.addQuery(sql)
      let rAuto = await p2.execute()
      doAssert conn.stmtCache.len == 1
      doAssert cached.fields[0].formatCode == 0
      doAssert rAuto[0].queryResult.fields[0].formatCode == 1
      doAssert rAuto[0].queryResult.rows[0].getInt(0) == 42

      await conn.close()

    waitFor t()

  test "stmt cache: zero-column rows on cache hit":
    # A hit gets no RowDescription, so its RowData must exist up front even
    # with no columns, or queryValue reads a nil `qr.data`.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT FROM generate_series(1, 3)"

      for _ in 0 .. 1: # miss, then hit
        let qr = await conn.query(sql)
        doAssert qr.rowCount == 3
        doAssert qr.data != nil and qr.data.numCols == 0
        var raised = false
        try:
          discard await conn.queryValue(sql)
        except PgTypeError:
          raised = true
        doAssert raised
      doAssert conn.stmtCache.len == 1

      let p = newPipeline(conn)
      p.addQuery(sql)
      let pr = await p.execute()
      doAssert pr[0].queryResult.rowCount == 3
      doAssert pr[0].queryResult.data != nil
      doAssert pr[0].queryResult.data.numCols == 0

      await conn.close()

    waitFor t()

  test "typed, Opt, and OrDefault queryValue reject zero-column rows":
    # A row is there, so none of the no-rows/NULL fallbacks may answer for it.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT FROM generate_series(1, 1)"

      template expectNoColumns(call: untyped) =
        block:
          var raised = false
          try:
            discard await call
          except PgTypeError:
            raised = true
          doAssert raised, astToStr(call)

      expectNoColumns(conn.queryValue(int32, sql))
      expectNoColumns(conn.queryValueOpt(sql))
      expectNoColumns(conn.queryValueOpt(int32, sql))
      expectNoColumns(conn.queryValueOrDefault(sql, default = "d"))
      expectNoColumns(conn.queryValueOrDefault(int32, sql, default = 0'i32))
      expectNoColumns(conn.queryValueOrDefault(sql, default = 0'i32))
      doAssert conn.state == csReady

      await conn.close()

    waitFor t()

  test "prepared statement: zero-column rows":
    # Execute gets no RowDescription either, so the RowData comes from prepare.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let stmt = await conn.prepare("zero_cols", "SELECT FROM generate_series(1, 3)")
      let qr = await stmt.execute()
      doAssert qr.rowCount == 3
      doAssert qr.data != nil and qr.data.numCols == 0
      doAssert qr.rows.len == 3
      await stmt.close()
      await conn.close()

    waitFor t()

  test "stmt cache: a statement without rows has no RowData on hit either":
    # NoData and zero columns both cache no fields; only the latter has rows.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("CREATE TEMP TABLE nodata_hit (id int)")
      let sql = "INSERT INTO nodata_hit VALUES (1)"

      for _ in 0 .. 1: # miss, then hit
        let qr = await conn.query(sql)
        doAssert qr.commandTag == "INSERT 0 1"
        doAssert qr.data == nil and qr.fields.len == 0
        doAssert qr.rows.len == 0
        doAssert conn.stmtCache[sql].noData

      let n = await conn.queryEach(
        sql,
        callback = proc(row: Row) =
          discard,
      )
      doAssert n == 0
      let dqr = await conn.queryDirect(sql)
      doAssert dqr.commandTag == "INSERT 0 1"
      doAssert dqr.data == nil

      let p = newPipeline(conn)
      p.addQuery(sql)
      let pr = await p.execute()
      doAssert pr[0].queryResult.commandTag == "INSERT 0 1"
      doAssert pr[0].queryResult.data == nil

      let stmt = await conn.prepare("nodata_ins", sql)
      let sqr = await stmt.execute()
      doAssert sqr.commandTag == "INSERT 0 1"
      doAssert sqr.data == nil
      await stmt.close()

      await conn.close()

    waitFor t()

  test "stmt cache: cached entry retains resultFormats/colFmts/colOids after miss":
    # If empty, no-override cache hits lose per-OID default formats and
    # binary decode metadata.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 42::int4 AS a, 'hi'::text AS b, 3.14::float8 AS c"

      discard await conn.query(sql, resultFormat = rfBinary)
      doAssert conn.stmtCache.hasKey(sql)
      let cached = conn.stmtCache[sql]
      doAssert cached.fields.len == 3
      doAssert cached.resultFormats.len == 3
      doAssert cached.colFmts.len == 3
      doAssert cached.colOids.len == 3
      for i in 0 ..< cached.fields.len:
        doAssert cached.colOids[i] == cached.fields[i].typeOid
        doAssert cached.colFmts[i] == cached.resultFormats[i]

      await conn.close()

    waitFor t()

  test "stmt cache: no-override cache hit after rfBinary decodes correctly":
    # rfAuto after rfBinary must not silently degrade binary-safe columns.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 12345::int4 AS a, 6789::int8 AS b"

      let r1 = await conn.query(sql, resultFormat = rfBinary)
      doAssert r1.rows[0].getInt(0) == 12345
      doAssert r1.rows[0].getInt64(1) == 6789
      doAssert conn.stmtCache.len == 1

      let r2 = await conn.query(sql) # rfAuto, cache hit
      doAssert conn.stmtCache.len == 1
      doAssert r2.fields[0].formatCode == 1
      doAssert r2.fields[1].formatCode == 1
      doAssert r2.rows[0].getInt(0) == 12345
      doAssert r2.rows[0].getInt64(1) == 6789

      await conn.close()

    waitFor t()

  test "stmt cache: queryDirect cache hit uses cached decode metadata":
    # queryDirect has no resultFormat arg, so seed the cache via query(rfBinary)
    # to exercise the cache-hit decode path with binary metadata.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 12345::int4"

      let r1 = await conn.query(sql, resultFormat = rfBinary)
      doAssert r1.rows[0].getInt(0) == 12345
      doAssert conn.stmtCache.len == 1

      let r2 = await conn.queryDirect(sql) # cache hit
      doAssert conn.stmtCache.len == 1
      doAssert r2.fields[0].formatCode == 1
      doAssert r2.rows[0].getInt(0) == 12345

      await conn.close()

    waitFor t()

  test "stmt cache: pipeline no-override cache hit after rfBinary decodes correctly":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 987654::int4 AS v"

      let rBin = await conn.query(sql, resultFormat = rfBinary)
      doAssert rBin.rows[0].getInt(0) == 987654
      doAssert conn.stmtCache.len == 1

      let p = newPipeline(conn)
      p.addQuery(sql) # rfAuto
      let rAuto = await p.execute()
      doAssert conn.stmtCache.len == 1
      doAssert rAuto[0].queryResult.fields[0].formatCode == 1
      doAssert rAuto[0].queryResult.rows[0].getInt(0) == 987654

      await conn.close()

    waitFor t()

  test "stmt cache: pipeline execute with capacity=0 decodes binary results":
    # scsUncached emits Describe(Portal); the recv loop must mirror
    # msg.fields' formatCode/typeOid into RowData or binary results decode as
    # text and return wrong values.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 0

      let p = newPipeline(conn)
      p.addQuery("SELECT 987654::int4 AS v", resultFormat = rfBinary)
      let r = await p.execute()
      doAssert conn.stmtCache.len == 0
      doAssert r[0].queryResult.fields[0].formatCode == 1
      doAssert r[0].queryResult.rows[0].getInt(0) == 987654

      await conn.close()

    waitFor t()

  test "stmt cache: pipeline executeIsolated with capacity=0 decodes binary results":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 0

      let p = newPipeline(conn)
      p.addQuery("SELECT 12345::int4 AS a", resultFormat = rfBinary)
      p.addQuery("SELECT 6789::int8 AS b", resultFormat = rfBinary)
      let ir = await p.executeIsolated()
      doAssert conn.stmtCache.len == 0
      doAssert ir.errors[0] == nil
      doAssert ir.errors[1] == nil
      doAssert ir.results[0].queryResult.fields[0].formatCode == 1
      doAssert ir.results[0].queryResult.rows[0].getInt(0) == 12345
      doAssert ir.results[1].queryResult.fields[0].formatCode == 1
      doAssert ir.results[1].queryResult.rows[0].getInt64(0) == 6789

      await conn.close()

    waitFor t()

  test "stmt cache: query and queryEach with capacity=0 decode binary results":
    # Same Describe(Portal) mirroring on the single-statement recv loops.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 0

      let r = await conn.query("SELECT 987654::int4 AS v", resultFormat = rfBinary)
      doAssert conn.stmtCache.len == 0
      doAssert r.fields[0].formatCode == 1
      doAssert r.rows[0].isBinaryCol(0)
      doAssert r.rows[0].getInt(0) == 987654

      var values: seq[int64]
      var binary: seq[bool]
      let rowCount = await conn.queryEach(
        "SELECT 6789::int8 AS v",
        resultFormat = rfBinary,
        callback = proc(row: Row) =
          binary.add(row.isBinaryCol(0))
          values.add(row.getInt64(0)),
      )
      doAssert conn.stmtCache.len == 0
      doAssert rowCount == 1
      doAssert binary == @[true]
      doAssert values == @[6789'i64]

      await conn.close()

    waitFor t()

  test "stmt cache: exec then query on same SQL preserves cached decode metadata":
    # exec's addStmtCache path must populate decode metadata for a later query hit.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT 42::int4 AS v"

      discard await conn.exec(sql)
      doAssert conn.stmtCache.hasKey(sql)
      let cached = conn.stmtCache[sql]
      doAssert cached.resultFormats.len == 1
      doAssert cached.colFmts.len == 1
      doAssert cached.colOids.len == 1

      let r = await conn.query(sql) # rfAuto cache hit
      doAssert r.fields[0].formatCode == 1
      doAssert r.rows[0].getInt(0) == 42

      await conn.close()

    waitFor t()

  test "stmt cache: clearStmtCache works":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      discard await conn.query("SELECT 1")
      discard await conn.query("SELECT 2")
      doAssert conn.stmtCache.len == 2

      conn.clearStmtCache()
      doAssert conn.stmtCache.len == 0

      # After clear, queries still work (cache miss path)
      let r = await conn.query("SELECT 3")
      doAssert r.rows[0].getStr(0) == "3"
      doAssert conn.stmtCache.len == 1

      await conn.close()

    waitFor t()

  test "stmt cache: disabled when capacity=0":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 0

      discard await conn.query("SELECT 1")
      doAssert conn.stmtCache.len == 0

      discard await conn.exec("SELECT 1")
      doAssert conn.stmtCache.len == 0

      await conn.close()

    waitFor t()

  test "stmt cache: queryDirect and execDirect with capacity=0":
    # The uncached path parses the unnamed statement and needs Describe(Portal)
    # for the row metadata a cache hit or miss would have supplied.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 0

      for _ in 0 .. 1:
        let qr = await conn.queryDirect(
          "SELECT $1::int4 + 1 AS n, $2::text AS s", 41'i32, "direct"
        )
        doAssert conn.stmtCache.len == 0
        doAssert qr.fields.len == 2
        doAssert qr.fields[0].name == "n"
        doAssert qr.fields[0].typeOid == OidInt4
        doAssert qr.rows.len == 1
        doAssert qr.rows[0].getInt(0) == 42
        doAssert qr.rows[0].getStr(1) == "direct"

        let tag = await conn.execDirect("SELECT $1::int4", 1'i32)
        doAssert tag == "SELECT 1"
        doAssert conn.stmtCache.len == 0

      let named = await conn.query("SELECT count(*)::int4 FROM pg_prepared_statements")
      doAssert named.rows[0].getInt(0) == 0

      await conn.close()

    waitFor t()

  test "stmt cache: full cache evicts LRU entry":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      discard await conn.query("SELECT 1")
      discard await conn.query("SELECT 2")
      doAssert conn.stmtCache.len == 2

      # Cache full, LRU entry ("SELECT 1") is evicted
      let r = await conn.query("SELECT 3")
      doAssert r.rows[0].getStr(0) == "3"
      doAssert conn.stmtCache.len == 2
      doAssert not conn.stmtCache.hasKey("SELECT 1") # evicted
      doAssert conn.stmtCache.hasKey("SELECT 2")
      doAssert conn.stmtCache.hasKey("SELECT 3") # newly cached

      # Access "SELECT 2" to make it most recent, then add new
      discard await conn.query("SELECT 2")
      discard await conn.query("SELECT 4")
      doAssert conn.stmtCache.len == 2
      doAssert not conn.stmtCache.hasKey("SELECT 3") # evicted (was LRU)
      doAssert conn.stmtCache.hasKey("SELECT 2") # kept (was accessed)
      doAssert conn.stmtCache.hasKey("SELECT 4") # newly cached

      await conn.close()

    waitFor t()

  test "stmt cache: addStmtCache evicts when full (defensive guard)":
    # If a caller ever skips the pre-eviction step before calling
    # addStmtCache, the new entry must still be inserted (the cache must
    # not silently drop it, which would leak the corresponding server-side
    # prepared statement). The evicted name is queued in pendingStmtCloses
    # so the next Extended Query operation sends its server-side Close.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      conn.addStmtCache("A", CachedStmt(name: "s1"))
      conn.addStmtCache("B", CachedStmt(name: "s2"))
      doAssert conn.stmtCache.len == 2
      doAssert conn.pendingStmtCloses.len == 0

      # Bypass the caller-side eviction and add a third entry directly.
      conn.addStmtCache("C", CachedStmt(name: "s3"))
      doAssert conn.stmtCache.len == 2
      doAssert not conn.stmtCache.hasKey("A") # LRU evicted
      doAssert conn.stmtCache.hasKey("B")
      doAssert conn.stmtCache.hasKey("C") # newly inserted, not dropped
      doAssert conn.pendingStmtCloses == @["s1"] # queued for next op

      await conn.close()

    waitFor t()

  test "stmt cache: shrinking capacity evicts the LRU excess at once":
    # The setter drains the cache down to the new capacity itself and queues
    # every evicted name, so reclaiming them does not wait for a cache miss.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 4

      conn.addStmtCache("A", CachedStmt(name: "s1"))
      conn.addStmtCache("B", CachedStmt(name: "s2"))
      conn.addStmtCache("C", CachedStmt(name: "s3"))
      conn.addStmtCache("D", CachedStmt(name: "s4"))
      doAssert conn.stmtCache.len == 4

      # privateAccess turns `conn.stmtCacheCapacity = n` into a raw field
      # write; call the setter by name.
      `stmtCacheCapacity=`(conn, 2)
      doAssert conn.stmtCache.len == 2
      doAssert conn.stmtCache.hasKey("C")
      doAssert conn.stmtCache.hasKey("D")
      doAssert conn.pendingStmtCloses == @["s1", "s2"]

      conn.addStmtCache("E", CachedStmt(name: "s5"))
      doAssert conn.stmtCache.len == 2
      doAssert conn.stmtCache.hasKey("D") # most-recent kept
      doAssert conn.stmtCache.hasKey("E") # newly inserted
      doAssert conn.pendingStmtCloses == @["s1", "s2", "s3"] # all queued

      await conn.close()

    waitFor t()

  test "stmt cache: next operation drains pending closes":
    # The pending Close queue from defensive eviction is flushed at the
    # start of the next Extended Query send phase. Postgres treats Close
    # on a non-existent prepared statement as a no-op (returns
    # CloseComplete), so using synthetic names here is safe.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      conn.addStmtCache("A", CachedStmt(name: "s1"))
      conn.addStmtCache("B", CachedStmt(name: "s2"))
      conn.addStmtCache("C", CachedStmt(name: "s3")) # evicts A
      doAssert conn.pendingStmtCloses.len == 1

      # Any Extended Query operation drains the queue.
      let r = await conn.query("SELECT 42")
      doAssert r.rows[0].getInt(0) == 42
      doAssert conn.pendingStmtCloses.len == 0

      await conn.close()

    waitFor t()

  test "stmt cache: shrink drains entire pending queue in one op":
    # After a large shrink, multiple pending closes are batched into the
    # next operation's Sync round-trip.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 4

      conn.addStmtCache("A", CachedStmt(name: "s1"))
      conn.addStmtCache("B", CachedStmt(name: "s2"))
      conn.addStmtCache("C", CachedStmt(name: "s3"))
      conn.addStmtCache("D", CachedStmt(name: "s4"))

      conn.stmtCacheCapacity = 2
      conn.addStmtCache("E", CachedStmt(name: "s5"))
      doAssert conn.pendingStmtCloses.len == 3

      discard await conn.query("SELECT 1")
      doAssert conn.pendingStmtCloses.len == 0

      await conn.close()

    waitFor t()

  test "stmt cache: openCursor flushes pending closes":
    # Cursor send paths used to use a local batch buffer that bypassed
    # ``conn.sendBuf``, so any closes queued in ``pendingStmtCloses`` would
    # sit there until the next non-cursor Extended Query op. The cursor
    # batch now drains the queue first.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      conn.addStmtCache("A", CachedStmt(name: "s1"))
      conn.addStmtCache("B", CachedStmt(name: "s2"))
      conn.addStmtCache("C", CachedStmt(name: "s3")) # evicts A, queues s1
      doAssert conn.pendingStmtCloses.len == 1

      let cursor = await conn.openCursor("SELECT generate_series(1,3)", chunkSize = 10)
      doAssert conn.pendingStmtCloses.len == 0
      discard await cursor.fetchNext()
      await cursor.close()

      await conn.close()

    waitFor t()

  test "stmt cache: fetchNext flushes pending closes":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      let cursor = await conn.openCursor("SELECT generate_series(1,30)", chunkSize = 10)
      # The first chunk was buffered inside openCursor; this fetchNext
      # returns that buffer without touching fetchNextImpl.
      let first = await cursor.fetchNext()
      doAssert first.len == 10

      # Inject a pending close mid-cursor and verify the *next* fetchNext
      # (which actually goes through fetchNextImpl) drains the queue.
      conn.pendingStmtCloses.add("nonexistent_stmt_1")
      doAssert conn.pendingStmtCloses.len == 1

      let second = await cursor.fetchNext()
      doAssert second.len == 10
      doAssert conn.pendingStmtCloses.len == 0

      await cursor.close()
      await conn.close()

    waitFor t()

  test "stmt cache: closeCursor flushes pending closes":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      let cursor = await conn.openCursor("SELECT generate_series(1,30)", chunkSize = 5)
      discard await cursor.fetchNext() # not exhausted (30 rows, chunk 5)

      conn.pendingStmtCloses.add("nonexistent_stmt_2")
      doAssert conn.pendingStmtCloses.len == 1

      await cursor.close()
      doAssert conn.pendingStmtCloses.len == 0

      await conn.close()

    waitFor t()

  test "stmt cache: clearStmtCache also clears pendingStmtCloses":
    # ``clearStmtCache`` documents that it does not close server-side
    # statements; that intent extends to any closes queued in
    # ``pendingStmtCloses`` from defensive eviction — they are dropped on
    # the assumption the caller will reset the session externally.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      conn.stmtCacheCapacity = 2

      conn.addStmtCache("A", CachedStmt(name: "s1"))
      conn.addStmtCache("B", CachedStmt(name: "s2"))
      conn.addStmtCache("C", CachedStmt(name: "s3")) # evicts A, queues s1
      doAssert conn.stmtCache.len == 2
      doAssert conn.pendingStmtCloses.len == 1

      conn.clearStmtCache()
      doAssert conn.stmtCache.len == 0
      doAssert conn.pendingStmtCloses.len == 0

      await conn.close()

    waitFor t()

  test "stmt cache: works with pool":
    proc t() {.async.} =
      let pool = await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))

      # First query populates cache on the pooled connection
      let r1 = await pool.query("SELECT 'cached'")
      doAssert r1.rows[0].getStr(0) == "cached"

      # Second query should hit cache
      let r2 = await pool.query("SELECT 'cached'")
      doAssert r2.rows[0].getStr(0) == "cached"

      await pool.close()

    waitFor t()

  test "stmt cache: paramOids saved from ParameterDescription":
    # The cache-miss path captures the server's ParameterDescription so the
    # cache hit path can validate that a follow-up call binds compatible
    # parameter types. Without this, the server would interpret bind bytes
    # under the original parse-time OIDs even when the caller intended a
    # different type, silently corrupting results.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r = await conn.query("SELECT $1::int8 AS v", @[toPgParam(123'i64)])
      doAssert r.rows[0].getInt64(0) == 123
      doAssert conn.stmtCache.len == 1
      let cached = conn.stmtCache["SELECT $1::int8 AS v"]
      doAssert cached.paramOids == @[OidInt8]

      await conn.close()

    waitFor t()

  test "stmt cache: identical OIDs reuse cached statement":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query("SELECT $1::int8", @[toPgParam(1'i64)])
      doAssert r1.rows[0].getInt64(0) == 1
      let firstName = conn.stmtCache["SELECT $1::int8"].name

      # Same OID set → cache hit, same server-side statement reused.
      let r2 = await conn.query("SELECT $1::int8", @[toPgParam(2'i64)])
      doAssert r2.rows[0].getInt64(0) == 2
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache["SELECT $1::int8"].name == firstName

      await conn.close()

    waitFor t()

  test "stmt cache: mismatched OIDs invalidate and re-parse":
    # Reproduces the silent-corruption pathway: same SQL text bound first
    # with int8 and then with int4. Without invalidation, the server would
    # treat the int4 4-byte payload as part of an int8 statement (or fail
    # on length mismatch). With invalidation, the stale entry's server-side
    # statement is queued for Close and a fresh Parse runs under the new
    # types.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query("SELECT $1 AS v", @[toPgParam(123'i64)])
      doAssert r1.rows[0].getInt64(0) == 123
      let firstName = conn.stmtCache["SELECT $1 AS v"].name
      doAssert conn.stmtCache["SELECT $1 AS v"].paramOids == @[OidInt8]

      # Same SQL, different OID (int4 instead of int8). The cache entry
      # for int8 must be evicted and a new statement parsed for int4.
      let r2 = await conn.query("SELECT $1 AS v", @[toPgParam(7'i32)])
      doAssert r2.rows[0].getInt(0) == 7
      doAssert conn.stmtCache.len == 1
      let entry = conn.stmtCache["SELECT $1 AS v"]
      doAssert entry.paramOids == @[OidInt4]
      doAssert entry.name != firstName # fresh server-side statement

      await conn.close()

    waitFor t()

  test "stmt cache: pending close drain removes statement server-side":
    # End-to-end verification of the eviction → flushPendingStmtCloses path
    # against ``pg_prepared_statements``. An OID-mismatch invalidation
    # queues the cached statement's server name in ``pendingStmtCloses``;
    # the immediate cache-miss send drains the queue, so the Close has to
    # take effect server-side before the second query returns.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query("SELECT $1 AS v", @[toPgParam(1'i64)])
      doAssert r1.rows[0].getInt64(0) == 1
      let firstName = conn.stmtCache["SELECT $1 AS v"].name

      let pre = await conn.query(
        "SELECT count(*)::int FROM pg_prepared_statements WHERE name = $1",
        @[toPgParam(firstName)],
      )
      doAssert pre.rows[0].getInt(0) == 1

      # Same SQL, different parameter OID → invalidateIfOidMismatch queues
      # ``firstName`` into pendingStmtCloses, then the cache-miss path
      # drains it via flushPendingStmtCloses before re-parsing under a
      # new statement name.
      let r2 = await conn.query("SELECT $1 AS v", @[toPgParam(2'i32)])
      doAssert r2.rows[0].getInt(0) == 2
      doAssert conn.pendingStmtCloses.len == 0 # drained in this op
      let secondName = conn.stmtCache["SELECT $1 AS v"].name
      doAssert secondName != firstName

      # Server must have processed the Close: the old name is gone and
      # only the freshly parsed statement remains.
      let post = await conn.query(
        "SELECT name FROM pg_prepared_statements WHERE name IN ($1, $2) ORDER BY name",
        @[toPgParam(firstName), toPgParam(secondName)],
      )
      doAssert post.rows.len == 1
      doAssert post.rows[0].getStr(0) == secondName

      await conn.close()

    waitFor t()

  test "stmt cache: disabling the cache closes its statements server-side":
    # Capacity 0 turns lookups off, so entries left behind would never be hit
    # or evicted again: their statements would stay until the session ends.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      discard await conn.query("SELECT 1")
      discard await conn.exec("SELECT 2")
      let n1 = conn.stmtCache["SELECT 1"].name
      let n2 = conn.stmtCache["SELECT 2"].name

      `stmtCacheCapacity=`(conn, 0) # the setter, not the field (privateAccess)
      doAssert conn.stmtCache.len == 0
      doAssert conn.pendingStmtCloses.len == 2

      # The Closes ride ahead of this op's own Parse, so it sees them applied.
      let r = await conn.query(
        "SELECT count(*)::int FROM pg_prepared_statements WHERE name IN ($1, $2)",
        @[toPgParam(n1), toPgParam(n2)],
      )
      doAssert r.rows[0].getInt(0) == 0
      doAssert conn.pendingStmtCloses.len == 0

      await conn.close()

    waitFor t()

  test "stmt cache: DISCARD ALL and DEALLOCATE ALL drop the cache":
    # Left in place, every cached statement would cost a 26000 and a re-issue,
    # and a repeated exec of the reset would Bind the statement its first run
    # dropped.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      proc serverStmts(): Future[int] {.async.} =
        (await conn.simpleQuery("SELECT count(*)::int FROM pg_prepared_statements"))[0].rows[
          0
        ].getInt(0)

      for sql in ["DISCARD ALL", "DEALLOCATE ALL"]:
        for viaSimple in [false, true]:
          discard await conn.query("SELECT 1")
          doAssert conn.stmtCache.len > 0
          for _ in 0 ..< 2:
            if viaSimple:
              discard await conn.simpleExec(sql)
            else:
              discard await conn.exec(sql)
          doAssert conn.stmtCache.len == 0
          doAssert (await serverStmts()) == 0
          doAssert (await conn.query("SELECT 1")).rows[0].getInt(0) == 1

      await conn.close()

    waitFor t()

  test "stmt cache: statements dropped with no reset tag retry once":
    # A DEALLOCATE ALL inside a DO block reports DO, so only a hit's 26000
    # tells. That one failure drops every entry and the hit is re-issued from
    # Parse; left at that one entry, every other entry would fail once too.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let queries = ["SELECT 1", "SELECT 2", "SELECT 3"]
      for sql in queries:
        discard await conn.query(sql)
      let firstName = conn.stmtCache["SELECT 1"].name
      discard await conn.simpleExec("DO $$ BEGIN EXECUTE 'DEALLOCATE ALL'; END $$")

      doAssert (await conn.query("SELECT 1")).rows[0].getInt(0) == 1
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache["SELECT 1"].name != firstName
      for _ in 0 ..< 2:
        for i, sql in queries:
          doAssert (await conn.query(sql)).rows[0].getInt(0) == int32(i + 1)
      let server = (
        await conn.simpleQuery("SELECT count(*)::int FROM pg_prepared_statements")
      )[0].rows[0].getInt(0)
      doAssert server == conn.stmtCache.len

      await conn.close()

    waitFor t()

  test "stmt cache: a pipeline keeps only the misses Parsed after DEALLOCATE ALL":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      proc serverStmts(): Future[int] {.async.} =
        (await conn.simpleQuery("SELECT count(*)::int FROM pg_prepared_statements"))[0].rows[
          0
        ].getInt(0)

      for isolated in [false, true]:
        let before = "SELECT 'before' -- " & $isolated
        let after = "SELECT 'after' -- " & $isolated
        let p = newPipeline(conn)
        p.addQuery(before)
        p.addExec("DEALLOCATE ALL")
        p.addQuery(after)
        if isolated:
          discard await p.executeIsolated()
        else:
          discard await p.execute()
        doAssert before notin conn.stmtCache
        doAssert after in conn.stmtCache
        doAssert (await serverStmts()) == conn.stmtCache.len
        doAssert (await conn.query(before)).rows[0].getStr(0) == "before"
        doAssert (await conn.query(after)).rows[0].getStr(0) == "after"

      await conn.close()

    waitFor t()

  test "stmt cache: a cache miss failing at Execute is cached on every path":
    # Parse and Describe succeeded, so the statement is kept rather than
    # Closed: a repeat Binds it again instead of Parsing a new one. Each path
    # gets its own SQL so each one takes the miss branch.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      proc serverCount(sql: string): Future[int] {.async.} =
        (
          await conn.simpleQuery(
            "SELECT count(*)::int FROM pg_prepared_statements WHERE statement = '" & sql &
              "'"
          )
        )[0].rows[0].getInt(0)

      template expectCached(path: string, call: untyped) =
        block:
          let sql {.inject.} = "SELECT 1 / $1::int -- " & path
          var name = ""
          for i in 0 ..< 2:
            var raised = false
            try:
              call
            except PgQueryError:
              raised = true
            doAssert raised, path & " did not fail"
            doAssert conn.stmtCache.hasKey(sql), path & " did not cache the statement"
            if i == 0:
              name = conn.stmtCache[sql].name
            doAssert conn.stmtCache[sql].name == name, path & " re-Parsed on a repeat"
            doAssert conn.pendingStmtCloses.len == 0, path & " queued a Close"
            doAssert (await serverCount(sql)) == 1, path & " left an extra statement"

      expectCached "query":
        discard await conn.query(sql, @[toPgParam(0'i32)])
      expectCached "queryEach":
        discard await conn.queryEach(
          sql,
          @[toPgParam(0'i32)],
          callback = proc(row: Row) =
            discard,
        )
      expectCached "exec":
        discard await conn.exec(sql, @[toPgParam(0'i32)])
      expectCached "queryDirect":
        discard await conn.queryDirect(sql, 0'i32)
      expectCached "execDirect":
        discard await conn.execDirect(sql, 0'i32)

      await conn.close()

    waitFor t()

  test "stmt cache: a cache miss whose Parse fails queues no Close":
    # Nothing was created, and a Close for the name could drop someone else's.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      for path in ["query", "exec"]:
        var state = ""
        try:
          if path == "query":
            discard await conn.query("SELEC 1")
          else:
            discard await conn.exec("SELEC 1")
        except PgQueryError as e:
          state = e.sqlState
        doAssert state == "42601", path
        doAssert conn.stmtCache.len == 0, path
        doAssert conn.pendingStmtCloses.len == 0, path
      await conn.close()

    waitFor t()

  test "stmt cache: a name taken by SQL PREPARE is not Closed by the cache":
    # SQL PREPARE bypasses `prepare`'s reserved-name check. The cache's Parse
    # then fails with 42P05, and must leave the application's statement alone.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let taken = "_sc_" & $(conn.stmtCounter + 1)
      discard await conn.simpleExec("PREPARE " & taken & " AS SELECT 'mine'::text")

      var state = ""
      try:
        discard await conn.query("SELECT 2")
      except PgQueryError as e:
        state = e.sqlState
      doAssert state == "42P05"
      doAssert conn.pendingStmtCloses.len == 0

      # The next miss takes a fresh name, and the application's statement survives it.
      doAssert (await conn.query("SELECT 2")).rows[0].getStr(0) == "2"
      let mine = await conn.simpleQuery("EXECUTE " & taken)
      doAssert mine[0].rows[0].getStr(0) == "mine"
      await conn.close()

    waitFor t()

  test "stmt cache: queryEach callback failure still caches the statement":
    # The server ran the statement to completion; only the caller's callback
    # failed, so the freshly Parsed statement is kept rather than orphaned.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT generate_series(1, 3) AS v"

      var raised = false
      try:
        discard await conn.queryEach(
          sql,
          callback = proc(row: Row) =
            raise newException(ValueError, "callback failed"),
        )
      except ValueError:
        raised = true
      doAssert raised
      doAssert conn.stmtCache.hasKey(sql)
      doAssert conn.pendingStmtCloses.len == 0
      let name = conn.stmtCache[sql].name

      let r = await conn.query(sql)
      doAssert r.rows.len == 3
      doAssert conn.stmtCache[sql].name == name # hit, not a fresh Parse

      await conn.close()

    waitFor t()

  test "stmt cache: mismatched OIDs work across many type swaps":
    # Stress the invalidation path: repeatedly swap parameter type for the
    # same SQL text. Each swap evicts and re-parses; the cache must stay at
    # size 1 (the SQL key is the same) and results must reflect the new
    # type, not be silently reinterpreted under a stale plan.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query("SELECT $1 AS v", @[toPgParam(1'i32)])
      doAssert r1.rows[0].getInt(0) == 1
      let r2 = await conn.query("SELECT $1 AS v", @[toPgParam(2'i64)])
      doAssert r2.rows[0].getInt64(0) == 2
      let r3 = await conn.query("SELECT $1 AS v", @[toPgParam("hello")])
      doAssert r3.rows[0].getStr(0) == "hello"
      let r4 = await conn.query("SELECT $1 AS v", @[toPgParam(3'i32)])
      doAssert r4.rows[0].getInt(0) == 3
      doAssert conn.stmtCache.len == 1

      await conn.close()

    waitFor t()

  test "stmt cache: exec invalidates on OID mismatch":
    # exec discards rows, so we can swap parameter types without worrying
    # about column compatibility. The point is that the cached server-side
    # statement is replaced when OIDs change — same SQL key, new stmtName.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      discard await conn.exec("SELECT $1", @[toPgParam(1'i32)])
      let sql = "SELECT $1"
      let firstName = conn.stmtCache[sql].name
      doAssert conn.stmtCache[sql].paramOids == @[OidInt4]

      discard await conn.exec(sql, @[toPgParam("hello")])
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidText]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "stmt cache: caller OID 0 is wildcard against cached known OID":
    # ``OidUnknown`` (0) means "let the server infer the type". When the
    # caller leaves the OID unset, ``paramOidsMatch`` must treat it as a
    # wildcard so a previously cached prepared statement (with a concrete
    # parse-time OID) is reused instead of being needlessly evicted and
    # re-parsed.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # First call: explicit OidInt4 → cache stores paramOids=[OidInt4].
      discard await conn.query("SELECT $1::int + 1", @[toPgParam(1'i32)])
      doAssert conn.stmtCache.len == 1
      let firstName = conn.stmtCache["SELECT $1::int + 1"].name
      doAssert conn.stmtCache["SELECT $1::int + 1"].paramOids == @[OidInt4]

      # Second call: caller leaves OID unset (0). The wildcard branch of
      # ``paramOidsMatch`` (``n == 0``) must keep the entry alive.
      let untypedParam = PgParam(oid: 0'i32, format: 0, value: some(toBytes("2")))
      discard await conn.query("SELECT $1::int + 1", @[untypedParam])
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache["SELECT $1::int + 1"].name == firstName

      await conn.close()

    waitFor t()

  test "stmt cache: execInline saves paramOids and invalidates on mismatch":
    # ``execInlineImpl`` has its own recv loop (not the shared template), so
    # it must independently capture ParameterDescription and feed it into
    # ``CachedStmt.paramOids``. Without that, ``invalidateIfOidMismatch``
    # sees an empty cached OID list, length-mismatches against any non-empty
    # caller OIDs, and silently re-parses on every call — defeating the
    # cache. This test pins both halves: the first call stores OIDs, the
    # second call (different OID) replaces the entry.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      discard await conn.exec("SELECT $1", @[toPgParamInline(1'i32)])
      let sql = "SELECT $1"
      let firstName = conn.stmtCache[sql].name
      doAssert conn.stmtCache[sql].paramOids == @[OidInt4]

      # Same OIDs → cache hit, same server-side statement reused.
      discard await conn.exec(sql, @[toPgParamInline(2'i32)])
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache[sql].name == firstName

      # Different OID → cache evicted and re-parsed.
      discard await conn.exec(sql, @[toPgParamInline("hello")])
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidText]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "stmt cache: queryInline saves paramOids and invalidates on mismatch":
    # ``queryInlineImpl`` reuses ``queryRecvLoop``, so this is mostly a sanity
    # check that the inline parameter path threads OIDs through Parse and
    # the recv-loop captures them. Pairs with the execInline test above.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.query("SELECT $1 AS v", @[toPgParamInline(1'i32)])
      doAssert r1.rows[0].getInt(0) == 1
      let sql = "SELECT $1 AS v"
      let firstName = conn.stmtCache[sql].name
      doAssert conn.stmtCache[sql].paramOids == @[OidInt4]

      let r2 = await conn.query(sql, @[toPgParamInline("hello")])
      doAssert r2.rows[0].getStr(0) == "hello"
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidText]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "paramOidsMatch: length mismatch and wildcard branches":
    # Unit-style coverage for the matcher itself, separate from the
    # round-trip e2e cases above. Exercises every branch:
    #   - equal length, all matching
    #   - length mismatch → false
    #   - wildcard on either side → true
    #   - genuine mismatch → false
    #   - empty vs empty (parameter-less SQL) → true
    doAssert paramOidsMatch([OidInt4, OidText], [OidInt4, OidText])
    doAssert not paramOidsMatch([OidInt4], [OidInt4, OidText])
    doAssert not paramOidsMatch([OidInt4, OidText], [OidInt4])
    doAssert paramOidsMatch([0'i32], [OidInt4])
    doAssert paramOidsMatch([OidInt4], [0'i32])
    doAssert paramOidsMatch([OidInt4, 0'i32], [0'i32, OidText])
    doAssert not paramOidsMatch([OidInt4], [OidText])
    doAssert not paramOidsMatch([OidInt4, OidText], [OidInt4, OidInt8])
    let emptyOids: seq[int32] = @[]
    doAssert paramOidsMatch(emptyOids, emptyOids)

  test "paramOidsMatch (PgParam overload): reads .oid in place":
    # Pin the ``openArray[PgParam]`` overload added so the ``query``/``exec``
    # cache-hit path can avoid the ``seq[int32]`` projection. Same branches
    # as the int32-vs-int32 case above, just driven through PgParam values.
    proc p(oid: int32): PgParam =
      PgParam(oid: oid, format: 0, value: none(seq[byte]))

    doAssert paramOidsMatch([OidInt4, OidText], [p(OidInt4), p(OidText)])
    doAssert not paramOidsMatch([OidInt4], [p(OidInt4), p(OidText)])
    doAssert not paramOidsMatch([OidInt4, OidText], [p(OidInt4)])
    doAssert paramOidsMatch([0'i32], [p(OidInt4)])
    doAssert paramOidsMatch([OidInt4], [p(0'i32)])
    doAssert not paramOidsMatch([OidInt4], [p(OidText)])
    let emptyParams: seq[PgParam] = @[]
    let emptyOids: seq[int32] = @[]
    doAssert paramOidsMatch(emptyOids, emptyParams)

  test "queryValue force rfText: cache-hit timestamp stays textual":
    # Regression: rfAuto cache-hit binary Bind + getStr = raw bytes for
    # timestamp/date/uuid/... . rfText override keeps the string helpers safe.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT '2000-01-01 00:00:00'::timestamp"

      let v1 = await conn.queryValue(sql)
      doAssert v1 == "2000-01-01 00:00:00", "first call: " & v1
      doAssert conn.stmtCache.len == 1

      let v2 = await conn.queryValue(sql)
      doAssert v2 == "2000-01-01 00:00:00", "cache-hit call: " & v2

      await conn.close()

    waitFor t()

  test "queryValueOpt / queryValueOrDefault / queryColumn force rfText on cache hit":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let uuidSql = "SELECT '00000000-0000-0000-0000-000000000001'::uuid"
      discard await conn.queryValue(uuidSql)
      let uOpt = await conn.queryValueOpt(uuidSql)
      doAssert uOpt.isSome
      doAssert uOpt.get == "00000000-0000-0000-0000-000000000001"

      let dateSql = "SELECT '2020-06-15'::date"
      discard await conn.queryValue(dateSql)
      let d = await conn.queryValueOrDefault(dateSql, default = "fallback")
      doAssert d == "2020-06-15"

      let jsonSql = "SELECT * FROM (VALUES ('{\"a\":1}'::jsonb), ('[2,3]'::jsonb)) v"
      discard await conn.queryColumn(jsonSql)
      let col = await conn.queryColumn(jsonSql)
      doAssert col == @["{\"a\": 1}", "[2, 3]"]

      await conn.close()

    waitFor t()

  test "typed queryValue[string] / *Opt / *OrDefault force rfText on cache hit":
    # T=string routes through row.get(0, string) = row.getStr — same gap.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let tsSql = "SELECT '2000-01-01 00:00:00'::timestamp"
      discard await conn.queryValue(string, tsSql)
      let v = await conn.queryValue(string, tsSql)
      doAssert v == "2000-01-01 00:00:00"

      let uuidSql = "SELECT '00000000-0000-0000-0000-000000000042'::uuid"
      discard await conn.queryValueOpt(string, uuidSql)
      let uo = await conn.queryValueOpt(string, uuidSql)
      doAssert uo == some("00000000-0000-0000-0000-000000000042")

      let dateSql = "SELECT '2021-12-31'::date"
      discard await conn.queryValueOrDefault(string, dateSql, default = "x")
      let d1 = await conn.queryValueOrDefault(string, dateSql, default = "x")
      doAssert d1 == "2021-12-31"
      # A plain string default binds the non-generic overload (query.nim:385).
      let d2 = await conn.queryValueOrDefault(dateSql, default = "x")
      doAssert d2 == "2021-12-31"
      # Explicit [string] (function-call form; method syntax cannot take an
      # explicit generic here) pins the inferred-T overload (query.nim:422),
      # whose `when T is string` branch must force rfText on cache hit too.
      let d3 = await queryValueOrDefault[string](conn, dateSql, default = "x")
      doAssert d3 == "2021-12-31"

      await conn.close()

    waitFor t()

  test "getStr raises PgTypeError on binary-format column it cannot render":
    # Loud-fail: unsupported binary-safe OID must not silently raw-copy.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let sql = "SELECT '2000-01-01 00:00:00'::timestamp"

      # Seed cache in binary so the rfAuto follow-up hits and replays binary.
      let rBin = await conn.query(sql, resultFormat = rfBinary)
      doAssert rBin.rows[0].isBinaryCol(0)
      doAssert conn.stmtCache.len == 1

      let r = await conn.query(sql) # rfAuto cache hit -> binary
      doAssert r.rows[0].isBinaryCol(0)

      var raised = false
      try:
        discard r.rows[0].getStr(0)
      except PgTypeError:
        raised = true
      doAssert raised, "getStr should reject unsupported binary OID"

      await conn.close()

    waitFor t()

suite "E2E: simpleExec":
  test "simpleExec returns command tag":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_simpleexec")
      discard await conn.exec(
        "CREATE TABLE test_simpleexec (id serial PRIMARY KEY, val text)"
      )

      let tag = await conn.simpleExec("INSERT INTO test_simpleexec (val) VALUES ('a')")
      doAssert tag == "INSERT 0 1"

      let tag2 =
        await conn.simpleExec("INSERT INTO test_simpleexec (val) VALUES ('b'), ('c')")
      doAssert tag2 == "INSERT 0 2"

      discard await conn.exec("DROP TABLE test_simpleexec")
      await conn.close()

    waitFor t()

  test "simpleExec raises on error":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        discard await conn.simpleExec("SELECT * FROM nonexistent_table_xyz")
      except PgError:
        raised = true
      doAssert raised
      doAssert conn.state == csReady
      await conn.close()

    waitFor t()

  test "pool.simpleExec":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      let tag = await pool.simpleExec("SELECT 1")
      doAssert tag == "SELECT 1"
      await pool.close()

    waitFor t()

suite "E2E: sqlParams / sql":
  test "a placeholder right after LIMIT binds the limit":
    # Unspaced, ``LIMIT$1`` aliases the function and every row comes back.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let n = 2'i32
      let res = await conn.query(
        "SELECT * FROM generate_series(1, 5) LIMIT?".sqlParams, pgParams(n)
      )
      doAssert res.rows.len == 2
      let res2 = await conn.query(sql"SELECT * FROM generate_series(1, 5) LIMIT{n}")
      doAssert res2.rows.len == 2
      await conn.close()

    waitFor t()

suite "E2E: queryDirect / execDirect":
  test "queryDirect with int32 param":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT $1::int4 + 10", 5'i32)
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getInt(0) == 15
      await conn.close()

    waitFor t()

  test "queryDirect with string param":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT $1::text || ' world'", "hello")
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getStr(0) == "hello world"
      await conn.close()

    waitFor t()

  test "queryDirect with seq[byte] bytea param roundtrip":
    # Regression: writeParamFormat(seq[byte]) formerly declared format=0 (text)
    # while writeParamValue wrote raw bytes, so PG rejected any payload that
    # was not valid text-format bytea (0xFF, backslash-prefixed patterns, ...).
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let cases: seq[seq[byte]] = @[
        @[0x00'u8, 0xDE, 0xAD, 0xBE, 0xEF, 0xFF],
        @[0x5C'u8, 0x5C], # backslash escapes
        @[0x5C'u8, 0x78, 0x61, 0x62], # \xab pattern
        @[], # empty
      ]
      for input in cases:
        let qr = await conn.queryDirect("SELECT $1::bytea", input)
        doAssert qr.rowCount == 1
        doAssert qr.rows[0].getBytes(0) == input
      await conn.close()

    waitFor t()

  test "queryDirect with multiple params":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect(
        "SELECT $1::int4 + $2::int4, $3::text", 10'i32, 20'i32, "abc"
      )
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getInt(0) == 30
      doAssert qr.rows[0].getStr(1) == "abc"
      await conn.close()

    waitFor t()

  test "queryDirect cache hit on repeated call":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      for i in 0 ..< 5:
        let qr = await conn.queryDirect("SELECT $1::int4 * 2", int32(i))
        doAssert qr.rows[0].getInt(0) == int32(i * 2)
      await conn.close()

    waitFor t()

  test "queryDirect no params":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT 42 AS answer")
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getInt(0) == 42
      await conn.close()

    waitFor t()

  test "queryDirect Row survives subsequent queries (lifetime bug)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr1 = await conn.queryDirect("SELECT $1::text", "x")
      let qr2 = await conn.queryDirect("SELECT $1::text", "y")
      doAssert qr1.rowCount == 1
      doAssert qr2.rowCount == 1
      let row1 = initRow(qr1.data, 0)
      let row2 = initRow(qr2.data, 0)
      doAssert row1.getStr(0) == "x", "qr1 data was invalidated by qr2"
      doAssert row2.getStr(0) == "y"
      await conn.close()

    waitFor t()

  test "execDirect INSERT and UPDATE":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_exec_direct")
      discard await conn.exec(
        "CREATE TABLE test_exec_direct (id serial PRIMARY KEY, val int NOT NULL)"
      )

      let tag1 =
        await conn.execDirect("INSERT INTO test_exec_direct (val) VALUES ($1)", 100'i32)
      doAssert "INSERT" in tag1

      let tag2 = await conn.execDirect(
        "UPDATE test_exec_direct SET val = $1 WHERE val = $2", 200'i32, 100'i32
      )
      doAssert "UPDATE 1" in tag2

      let qr = await conn.queryDirect(
        "SELECT val FROM test_exec_direct WHERE val = $1", 200'i32
      )
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getInt(0) == 200

      discard await conn.exec("DROP TABLE test_exec_direct")
      await conn.close()

    waitFor t()

  test "execDirect cache hit on repeated call":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_exec_direct2")
      discard await conn.exec(
        "CREATE TABLE test_exec_direct2 (id serial PRIMARY KEY, val int NOT NULL)"
      )

      for i in 0 ..< 5:
        discard await conn.execDirect(
          "INSERT INTO test_exec_direct2 (val) VALUES ($1)", int32(i)
        )

      let qr = await conn.query("SELECT count(*) FROM test_exec_direct2")
      doAssert qr.rows[0].getInt64(0) == 5

      discard await conn.exec("DROP TABLE test_exec_direct2")
      await conn.close()

    waitFor t()

  test "execDirect with bool param":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT $1::bool", true)
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getBool(0) == true
      await conn.close()

    waitFor t()

  test "execDirect with int64 param":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT $1::int8 + 1", 9223372036854775806'i64)
      doAssert qr.rowCount == 1
      doAssert qr.rows[0].getInt64(0) == 9223372036854775807'i64
      await conn.close()

    waitFor t()

  test "execDirect with float64 param":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT $1::float8 + 0.5", 1.25'f64)
      doAssert qr.rowCount == 1
      doAssert abs(qr.rows[0].getFloat(0) - 1.75) < 1e-10
      await conn.close()

    waitFor t()

  test "queryDirect timeout=Zero behaves as no-timeout (regression)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let qr = await conn.queryDirect("SELECT $1::int4", 7'i32, timeout = ZeroDuration)
      doAssert qr.rows[0].getInt(0) == 7
      await conn.close()

    waitFor t()

  test "execDirect timeout=Zero behaves as no-timeout (regression)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_exec_direct_to_zero")
      discard await conn.exec(
        "CREATE TABLE test_exec_direct_to_zero (id serial PRIMARY KEY, val int NOT NULL)"
      )
      let tag = await conn.execDirect(
        "INSERT INTO test_exec_direct_to_zero (val) VALUES ($1)",
        42'i32,
        timeout = ZeroDuration,
      )
      doAssert "INSERT" in tag
      discard await conn.exec("DROP TABLE test_exec_direct_to_zero")
      await conn.close()

    waitFor t()

  test "queryDirect timeout raises PgTimeoutError":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var caught = false
      try:
        discard await conn.queryDirect(
          "SELECT pg_sleep($1)", 10'f64, timeout = milliseconds(50)
        )
      except PgTimeoutError:
        caught = true
      except PgError:
        discard
      doAssert caught
      doAssert conn.state == csClosed

    waitFor t()

  test "execDirect timeout raises PgTimeoutError":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var caught = false
      try:
        discard await conn.execDirect(
          "SELECT pg_sleep($1)", 10'f64, timeout = milliseconds(50)
        )
      except PgTimeoutError:
        caught = true
      except PgError:
        discard
      doAssert caught
      doAssert conn.state == csClosed

    waitFor t()

  test "queryDirect: mismatched OIDs invalidate and re-parse":
    # ``queryDirect`` synthesizes the parameter OID array at macro-expansion
    # time, so this is a regression guard for the AST builder: hitting the
    # same SQL with two literal types must invalidate the cached prepared
    # statement and produce a fresh server-side ``Parse`` for the new type,
    # not silently bind the new bytes under the old plan.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.queryDirect("SELECT $1 AS v", 123'i64)
      doAssert r1.rows[0].getInt64(0) == 123
      let sql = "SELECT $1 AS v"
      doAssert conn.stmtCache[sql].paramOids == @[OidInt8]
      let firstName = conn.stmtCache[sql].name

      let r2 = await conn.queryDirect("SELECT $1 AS v", 7'i32)
      doAssert r2.rows[0].getInt(0) == 7
      doAssert conn.stmtCache.len == 1
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidInt4]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "execDirect: mismatched OIDs invalidate and re-parse":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      discard await conn.execDirect("SELECT $1", 1'i32)
      let sql = "SELECT $1"
      doAssert conn.stmtCache[sql].paramOids == @[OidInt4]
      let firstName = conn.stmtCache[sql].name

      discard await conn.execDirect("SELECT $1", "hello")
      let entry = conn.stmtCache[sql]
      doAssert entry.paramOids == @[OidText]
      doAssert entry.name != firstName

      await conn.close()

    waitFor t()

  test "queryDirect: identical OIDs reuse cached statement":
    # Pair with the mismatch test above: same literal type across two calls
    # must keep the cached entry and its server-side ``stmtName``. This pins
    # that ``invalidateIfOidMismatch`` does not over-invalidate when OIDs
    # agree.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.queryDirect("SELECT $1::int8", 1'i64)
      doAssert r1.rows[0].getInt64(0) == 1
      let sql = "SELECT $1::int8"
      let firstName = conn.stmtCache[sql].name

      let r2 = await conn.queryDirect("SELECT $1::int8", 2'i64)
      doAssert r2.rows[0].getInt64(0) == 2
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache[sql].name == firstName

      await conn.close()

    waitFor t()

  test "queryDirect: no-param SQL skips OID-mismatch check":
    # Parameter-less ``queryDirect`` exercises the
    # ``positional.len == 0`` short-circuit in ``buildInvalidateOnOidMismatchStmt``.
    # The cached statement must be reused across repeated calls; both calls
    # must succeed and hit the same server-side statement.
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let r1 = await conn.queryDirect("SELECT 42 AS answer")
      doAssert r1.rows[0].getInt(0) == 42
      let sql = "SELECT 42 AS answer"
      let firstName = conn.stmtCache[sql].name
      doAssert conn.stmtCache[sql].paramOids.len == 0

      let r2 = await conn.queryDirect("SELECT 42 AS answer")
      doAssert r2.rows[0].getInt(0) == 42
      doAssert conn.stmtCache.len == 1
      doAssert conn.stmtCache[sql].name == firstName

      await conn.close()

    waitFor t()

suite "Compile-time: queryDirect / execDirect arity":
  # ---- positive cases ----

  test "queryDirect: matching arity (single param)":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $1::int4", 1'i32)

    )

  test "queryDirect: matching arity (multiple params)":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect(
            "SELECT $1::int4 + $2::int4, $3::text", 1'i32, 2'i32, "x"
          )

    )

  test "queryDirect: repeated placeholder reference":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard
            await conn.queryDirect("SELECT $1::text, $1::text, $2::text", "x", "y")

    )

  test "queryDirect: zero args + no placeholders":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 42 AS answer")

    )

  test "queryDirect: $1 inside single-quoted string is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT '$1 here' AS s")

    )

  test "queryDirect: $1 inside dollar-quoted block is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $tag$$1$tag$ AS s")

    )

  test "queryDirect: $1 inside $$..$$ dollar-quoted block is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $$$1$$ AS s")

    )

  test "queryDirect: $1 inside double-quoted identifier is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 1 AS \"$1\"")

    )

  test "queryDirect: $5 inside -- line comment is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 1 -- $5 unused\n")

    )

  test "queryDirect: $1 after a line comment ended by a lone CR is counted":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 1 -- unused\r, $1::int4", 1'i32)

    )

  test "queryDirect: $5 inside /* */ block comment is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 1 /* $5 unused */")

    )

  test "queryDirect: nested block comment skips inner $N":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 1 /* /* $5 */ still in comment */")

    )

  test "queryDirect: non-literal SQL skips compile-time check":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          let s = "SELECT $1"
          # Arity mismatch is intentional: validator must silently skip when
          # sql is not a string literal (runtime will catch it).
          discard await conn.queryDirect(s)

    )

  test "execDirect: matching arity":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.execDirect(
            "UPDATE t SET a=$1, b=$2 WHERE c=$3", 1'i32, 2'i32, 3'i32
          )

    )

  # ---- negative cases ----

  test "queryDirect: rejects too few args":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $1::int4, $2::int4", 1'i32)

    )

  test "queryDirect: rejects too many args":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $1::int4", 1'i32, 2'i32)

    )

  test "queryDirect: rejects gap in numbering":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard
            await conn.queryDirect("SELECT $1::int4, $3::int4", 1'i32, 2'i32, 3'i32)

    )

  test "queryDirect: rejects $0":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $0::int4", 1'i32)

    )

  test "queryDirect: rejects $N when no args were passed":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $1::int4")

    )

  test "execDirect: rejects too few args":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard
            await conn.execDirect("UPDATE t SET a=$1, b=$2 WHERE c=$3", 1'i32, 2'i32)

    )

  test "queryDirect: timeout kwarg does not inflate arity":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard
            await conn.queryDirect("SELECT $1::int4", 1'i32, timeout = ZeroDuration)

    )

  test "queryDirect: $1 inside E'...' string is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT E'\\n$1' AS s")

    )

  test "queryDirect: $1 inside E'...' with backslash-escaped $ is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT E'$1\\$2' AS s")

    )

  test "queryDirect: $1 inside '' (doubled-quote escape) is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 'it''s $1' AS s")

    )

  test "queryDirect: doubled-quote inside string then placeholder outside":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT 'a''b' || $1::text", "x")

    )

  test "queryDirect: $ inside an identifier is neither a quote nor a placeholder":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect(
            "SELECT price$usd$x, x1$2 FROM t WHERE id = $1::int4", 1'i32
          )

    )

  test "queryDirect: $2 inside a dollar quote with a non-ASCII tag is ignored":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT $é$ $2 $é$, $1::int4", 1'i32)

    )

  test "queryDirect: E after $ in an identifier does not start an E-string":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect("SELECT a$e'\\', $1::int4", 1'i32)

    )

  test "queryDirect: const SQL with matching arity":
    doAssert compiles(
      block:
        const SQL_OK = "SELECT $1::int4, $2::int4"
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect(SQL_OK, 1'i32, 2'i32)

    )

  test "queryDirect: const SQL with mismatched arity is rejected":
    doAssert not compiles(
      block:
        const SQL_BAD = "SELECT $1::int4, $2::int4"
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.queryDirect(SQL_BAD, 1'i32)

    )

  test "execDirect: const SQL with mismatched arity is rejected":
    doAssert not compiles(
      block:
        const SQL_BAD_EXEC = "UPDATE t SET a=$1, b=$2 WHERE c=$3"
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          discard await conn.execDirect(SQL_BAD_EXEC, 1'i32, 2'i32)

    )

  test "queryDirect evaluates side-effecting args exactly once per call":
    # The direct macros fan the arg out to paramOidOf / writeParamOid /
    # writeParamFormat / writeParamValue (3-4 sites depending on cache state).
    # Without a single let-binding upfront each site would re-run the source
    # expression, so a counter-bumping arg would advance 3-4× per call.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var evalCount = 0
      proc nextParam(): int32 =
        inc evalCount
        int32(evalCount)

      # First call: cache-miss path (paramOidOf + writeParamOid + Format + Value).
      let r1 = await conn.queryDirect("SELECT $1::int4 AS v", nextParam())
      doAssert evalCount == 1
      doAssert r1.rows[0].getInt(0) == 1

      # Second call: cache-hit path (paramOidOf + Format + Value).
      let r2 = await conn.queryDirect("SELECT $1::int4 AS v", nextParam())
      doAssert evalCount == 2
      doAssert r2.rows[0].getInt(0) == 2

      await conn.close()

    waitFor t()

  test "execDirect evaluates side-effecting args exactly once per call":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_direct_singleeval")
      discard await conn.exec(
        "CREATE TABLE test_direct_singleeval (id serial PRIMARY KEY, val int NOT NULL)"
      )
      var evalCount = 0
      proc nextParam(): int32 =
        inc evalCount
        int32(evalCount * 10)

      discard await conn.execDirect(
        "INSERT INTO test_direct_singleeval (val) VALUES ($1)", nextParam()
      )
      doAssert evalCount == 1

      discard await conn.execDirect(
        "INSERT INTO test_direct_singleeval (val) VALUES ($1)", nextParam()
      )
      doAssert evalCount == 2

      let qr = await conn.query("SELECT val FROM test_direct_singleeval ORDER BY id")
      doAssert qr.rowCount == 2
      doAssert qr.rows[0].getInt(0) == 10
      doAssert qr.rows[1].getInt(0) == 20

      discard await conn.exec("DROP TABLE test_direct_singleeval")
      await conn.close()

    waitFor t()
