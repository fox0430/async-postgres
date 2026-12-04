## Helpers shared by the pgoutput E2E tests.

import std/strutils

import ../async_postgres/[async_backend, pg_connection, pg_replication]
import ../async_postgres/pg_connection/simple_query

proc exec*(conn: PgConnection, sql: string) {.async.} =
  discard await conn.simpleQuery(sql, seconds(10))

proc insertedId*(m: PgOutputMessage): int =
  parseInt(m.insert.newTuple[0].toString())

proc setupTable*(
    writer: PgConnection, name: string, columns = "id int PRIMARY KEY"
) {.async.} =
  ## Table `name` and publication `name`_pub for it, recreated empty.
  await writer.exec("DROP PUBLICATION IF EXISTS " & name & "_pub")
  await writer.exec("DROP TABLE IF EXISTS " & name)
  await writer.exec("CREATE TABLE " & name & " (" & columns & ")")
  await writer.exec("CREATE PUBLICATION " & name & "_pub FOR TABLE " & name)

proc dropTable*(writer: PgConnection, name: string) {.async.} =
  await writer.exec("DROP PUBLICATION " & name & "_pub")
  await writer.exec("DROP TABLE " & name)

proc dropSlotIfExists*(writer: PgConnection, slot: string) {.async.} =
  await writer.exec(
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots " &
      "WHERE slot_name = '" & slot & "'"
  )
