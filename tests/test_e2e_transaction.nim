import std/[unittest, strutils, importutils, macros]

import
  ../async_postgres/[
    async_backend, pg_protocol, pg_types, pg_client, pg_pool, pg_pool_cluster,
    pg_connection,
  ]

import ../async_postgres/pg_client/transaction {.all.}
import ../async_postgres/pg_connection/simple_query

import e2e_common

privateAccess(PgConnection)

type CleanupSkippedRec = object
  kind: CleanupKind
  reason: CleanupSkipReason

proc cleanupSkippedTracer(): (PgTracer, ref seq[CleanupSkippedRec]) =
  ## Build a tracer that records `onCleanupSkipped` events (kind + reason)
  ## for the cleanup-exactly-once regression tests. Wire the tracer into the
  ## `ConnConfig` passed to `connect`; read the recorded events from the
  ## returned log afterwards.
  let log = new seq[CleanupSkippedRec]
  let tracer = PgTracer()
  tracer.onCleanupSkipped = proc(data: TraceCleanupSkippedData) {.gcsafe, raises: [].} =
    log[].add(CleanupSkippedRec(kind: data.kind, reason: data.reason))
  (tracer, log)

proc rollbackTracer(): (PgTracer, ref seq[string]) =
  ## Build a tracer recording `onQueryStart` events for the ROLLBACK issued by
  ## the transaction macros' cleanup, to observe ROLLBACK execution directly
  ## in the pool Defect tests. Wire it into the `ConnConfig` passed to
  ## `newPool`; read the recorded SQL from the returned log.
  let log = new seq[string]
  let tracer = PgTracer()
  tracer.onQueryStart = proc(
      conn: PgConnection, data: TraceQueryStartData
  ): TraceContext {.gcsafe, raises: [].} =
    if data.sql == "ROLLBACK":
      log[].add(data.sql)
    return nil
  (tracer, log)

const slowResetQuery = "SELECT pg_sleep(1)"

proc resetStartTracer(): (PgTracer, ref Moment, ref bool) =
  ## Records when the pool's resetQuery (`slowResetQuery`) starts — the
  ## release is the only path that runs it.
  let startedAt = new Moment
  let started = new bool
  let tracer = PgTracer()
  tracer.onQueryStart = proc(
      conn: PgConnection, data: TraceQueryStartData
  ): TraceContext {.gcsafe, raises: [].} =
    if data.sql == slowResetQuery:
      started[] = true
      startedAt[] = Moment.now()
    return nil
  (tracer, startedAt, started)

proc drains(pool: PgPool, within = seconds(5)): Future[bool] {.async.} =
  ## Whether `activeCount` reaches 0 within `within`: a release resets in the
  ## background before it frees the slot.
  let deadline = Moment.now() + within
  while pool.activeCount != 0 and Moment.now() < deadline:
    await sleepAsync(milliseconds(5))
  return pool.activeCount == 0

suite "E2E: Transaction":
  test "withTransaction commits on success":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx")
      discard await conn.exec("CREATE TABLE test_tx (id serial PRIMARY KEY, val text)")

      conn.withTransaction:
        discard await conn.exec(
          "INSERT INTO test_tx (val) VALUES ($1)", @[toPgParam("committed")]
        )

      let res = await conn.query("SELECT val FROM test_tx")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "committed"

      discard await conn.exec("DROP TABLE test_tx")
      await conn.close()

    waitFor t()

  test "withTransaction runs COMMIT after an unlabeled break inside a body block":
    # Regression: a body-local `block:` binds the unlabeled break (UnnamedBreak
    # in Nim >= 2.2), so the COMMIT must still run and the row be committed.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_blockbreak")
      discard await conn.exec(
        "CREATE TABLE test_tx_blockbreak (id serial PRIMARY KEY, val text)"
      )

      {.push warning[UnnamedBreak]: off.}
      conn.withTransaction:
        block:
          if true:
            break
        discard await conn.exec(
          "INSERT INTO test_tx_blockbreak (val) VALUES ($1)", @[toPgParam("bb")]
        )
      {.pop.}

      let res = await conn.query("SELECT val FROM test_tx_blockbreak")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "bb"

      discard await conn.exec("DROP TABLE test_tx_blockbreak")
      await conn.close()

    waitFor t()

  test "withTransaction rolls back on exception":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_rb")
      discard
        await conn.exec("CREATE TABLE test_tx_rb (id serial PRIMARY KEY, val text)")

      var raised = false
      var shouldRaise = true
      try:
        conn.withTransaction:
          discard await conn.exec(
            "INSERT INTO test_tx_rb (val) VALUES ($1)", @[toPgParam("rollback_me")]
          )
          if shouldRaise:
            raise newException(ValueError, "intentional error")
      except ValueError:
        raised = true

      doAssert raised
      let res = await conn.query("SELECT val FROM test_tx_rb")
      doAssert res.rows.len == 0

      discard await conn.exec("DROP TABLE test_tx_rb")
      await conn.close()

    waitFor t()

  test "withTransaction rolls back on body Defect":
    # Regression: a Defect raised in the body must still ROLLBACK server-side
    # and re-raise, not leave the transaction open holding locks.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_rb_defect")
      discard await conn.exec(
        "CREATE TABLE test_tx_rb_defect (id serial PRIMARY KEY, val text)"
      )

      var caught = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransaction:
          discard await conn.exec(
            "INSERT INTO test_tx_rb_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "boom")
        {.pop.}
      except Defect:
        caught = true

      doAssert caught, "body Defect must propagate"
      let res = await conn.query("SELECT val FROM test_tx_rb_defect")
      doAssert res.rows.len == 0, "ROLLBACK must have run"

      discard await conn.exec("DROP TABLE test_tx_rb_defect")
      await conn.close()

    waitFor t()

  test "withTransactionRetry retries on serialization failure then commits":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_retry")
      discard
        await conn.exec("CREATE TABLE test_tx_retry (id serial PRIMARY KEY, val text)")

      var attempts = 0
      conn.withTransactionRetry(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false)
      ):
        inc attempts
        discard await conn.exec(
          "INSERT INTO test_tx_retry (val) VALUES ($1)", @[toPgParam("retried")]
        )
        if attempts < 3:
          raise (ref PgQueryError)(
            msg: "synthetic serialization failure", sqlState: "40001"
          )

      doAssert attempts == 3
      # Only the committed (3rd) attempt's INSERT must survive; the first two
      # were rolled back.
      let res = await conn.query("SELECT val FROM test_tx_retry")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "retried"

      discard await conn.exec("DROP TABLE test_tx_retry")
      await conn.close()

    waitFor t()

  test "withTransactionRetry does not retry a non-retryable error":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var attempts = 0
      var raised = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionRetry(RetryOptions(maxAttempts: 5, baseDelayMs: 1)):
          inc attempts
          raise (ref PgQueryError)(msg: "unique violation", sqlState: "23505")
        {.pop.}
      except PgQueryError as e:
        raised = true
        doAssert e.sqlState == "23505"

      doAssert raised
      doAssert attempts == 1

      await conn.close()

    waitFor t()

  test "withTransactionRetry exhausts maxAttempts and raises the last error":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var attempts = 0
      var raised = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionRetry(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false)
        ):
          inc attempts
          raise (ref PgQueryError)(msg: "deadlock", sqlState: "40P01")
        {.pop.}
      except PgQueryError as e:
        raised = true
        doAssert e.sqlState == "40P01"

      doAssert raised
      doAssert attempts == 3

      await conn.close()

    waitFor t()

  test "withTransactionRetry does not retry a body Defect":
    # A Defect must ROLLBACK the attempt, re-raise (never retry), and leave
    # the connection usable. The retry loop is spliced inline into the
    # caller's frame, so the Defect propagates as-is on both backends.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_retry_defect")
      discard await conn.exec(
        "CREATE TABLE test_tx_retry_defect (id serial PRIMARY KEY, val text)"
      )

      var attempts = 0
      var caught = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionRetry(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false)
        ):
          inc attempts
          discard await conn.exec(
            "INSERT INTO test_tx_retry_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "retry boom")
        {.pop.}
      except Defect:
        caught = true

      doAssert caught, "body Defect must propagate"
      doAssert attempts == 1, "a Defect must not be retried"
      let res = await conn.query("SELECT val FROM test_tx_retry_defect")
      doAssert res.rows.len == 0, "ROLLBACK must have run"
      doAssert conn.txStatus == tsIdle

      discard await conn.exec("DROP TABLE test_tx_retry_defect")
      await conn.close()

    waitFor t()

  test "withTransactionRetry rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            return

    )

  test "isRetryableTxError / backoffDelayMs unit behavior":
    let opts = RetryOptions()
    # default retryable states
    doAssert isRetryableTxError(
      (ref PgQueryError)(sqlState: "40001"), opts.retryableStates
    )
    doAssert isRetryableTxError(
      (ref PgQueryError)(sqlState: "40P01"), opts.retryableStates
    )
    doAssert not isRetryableTxError(
      (ref PgQueryError)(sqlState: "23505"), opts.retryableStates
    )
    # non-PgQueryError is never retryable
    doAssert not isRetryableTxError((ref ValueError)(msg: "x"), opts.retryableStates)
    # a 25P02 is judged by the error that aborted the transaction (its parent)
    doAssert isRetryableTxError(
      (ref PgQueryError)(
        sqlState: "25P02", parent: (ref PgQueryError)(sqlState: "40001")
      ),
      opts.retryableStates,
    )
    doAssert not isRetryableTxError(
      (ref PgQueryError)(
        sqlState: "25P02", parent: (ref PgQueryError)(sqlState: "22012")
      ),
      opts.retryableStates,
    )
    doAssert not isRetryableTxError(
      (ref PgQueryError)(sqlState: "25P02"), opts.retryableStates
    )
    doAssert not isRetryableTxError(
      (ref PgQueryError)(
        sqlState: "23505", parent: (ref PgQueryError)(sqlState: "40001")
      ),
      opts.retryableStates,
    )
    # exponential growth, capped, jitter off => deterministic
    let g =
      RetryOptions(baseDelayMs: 10, maxDelayMs: 100, multiplier: 2.0, jitter: false)
    doAssert backoffDelayMs(g, 1) == 10
    doAssert backoffDelayMs(g, 2) == 20
    doAssert backoffDelayMs(g, 3) == 40
    doAssert backoffDelayMs(g, 10) == 100 # capped at maxDelayMs

  test "pool.withTransactionRetry retries on serialization failure then commits":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 2))
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_retry")
      discard await pool.exec(
        "CREATE TABLE test_pool_retry (id serial PRIMARY KEY, val text)"
      )

      var attempts = 0
      pool.withTransactionRetry(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), conn
      ):
        inc attempts
        discard await conn.exec(
          "INSERT INTO test_pool_retry (val) VALUES ($1)", @[toPgParam("ok")]
        )
        if attempts < 3:
          raise (ref PgQueryError)(msg: "synthetic", sqlState: "40001")

      doAssert attempts == 3
      let res = await pool.query("SELECT val FROM test_pool_retry")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "ok"

      discard await pool.exec("DROP TABLE test_pool_retry")
      await pool.close()

    waitFor t()

  test "pool.withTransactionRetry exhausts maxAttempts and raises":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 2))
      var attempts = 0
      var raised = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        pool.withTransactionRetry(
          RetryOptions(maxAttempts: 2, baseDelayMs: 1, jitter: false), conn
        ):
          inc attempts
          raise (ref PgQueryError)(msg: "deadlock", sqlState: "40P01")
        {.pop.}
      except PgQueryError as e:
        raised = true
        doAssert e.sqlState == "40P01"

      doAssert raised
      doAssert attempts == 2
      await pool.close()

    waitFor t()

  test "pool.withTransactionRetry rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 1))
          pool.withTransactionRetry(RetryOptions(), conn):
            return

    )

  test "pool.withTransactionRetry does not leak a connection when retryOpts raises":
    proc raisingRetryOpts(): RetryOptions =
      raise newException(ValueError, "compute retryOpts failed")

    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 0, maxSize: 1))

      var raised = false
      try:
        pool.withTransactionRetry(raisingRetryOpts(), conn):
          discard await conn.exec("SELECT 1")
      except ValueError:
        raised = true

      doAssert raised
      doAssert pool.activeCount == 0
      # A leaked slot would starve this acquire on a maxSize=1 pool.
      let c = await pool.acquire()
      c.release()
      await pool.close()

    waitFor t()

  test "cluster.withTransactionRetry retries on serialization failure then commits":
    proc t() {.async.} =
      # Point both primary and replica at the local server. Set tsaReadWrite
      # explicitly so newPoolCluster does not override the replica with
      # tsaPreferStandby (which the single standalone server would reject).
      var cfg = plainConfig()
      cfg.targetSessionAttrs = tsaReadWrite
      let cluster = await newPoolCluster(
        PoolConfig(connConfig: cfg, minSize: 1, maxSize: 2),
        PoolConfig(connConfig: cfg, minSize: 1, maxSize: 2),
      )
      discard await cluster.primaryPool.exec("DROP TABLE IF EXISTS test_cluster_retry")
      discard await cluster.primaryPool.exec(
        "CREATE TABLE test_cluster_retry (id serial PRIMARY KEY, val text)"
      )

      var attempts = 0
      cluster.withTransactionRetry(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), conn
      ):
        inc attempts
        discard await conn.exec(
          "INSERT INTO test_cluster_retry (val) VALUES ($1)", @[toPgParam("ok")]
        )
        if attempts < 3:
          raise (ref PgQueryError)(msg: "synthetic", sqlState: "40001")

      doAssert attempts == 3
      let res = await cluster.primaryPool.query("SELECT val FROM test_cluster_retry")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "ok"

      discard await cluster.primaryPool.exec("DROP TABLE test_cluster_retry")
      await cluster.close()

    waitFor t()

  test "cluster.withTransactionRetry rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          var cfg = plainConfig()
          cfg.targetSessionAttrs = tsaReadWrite
          let cluster = await newPoolCluster(
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
          )
          cluster.withTransactionRetry(RetryOptions(), conn):
            return

    )

  test "cluster.withTransactionRetry does not leak a connection when retryOpts raises":
    proc raisingRetryOpts(): RetryOptions =
      raise newException(ValueError, "compute retryOpts failed")

    proc t() {.async.} =
      var cfg = plainConfig()
      cfg.targetSessionAttrs = tsaReadWrite
      let cluster = await newPoolCluster(
        PoolConfig(connConfig: cfg, minSize: 0, maxSize: 1),
        PoolConfig(connConfig: cfg, minSize: 0, maxSize: 1),
      )

      var raised = false
      try:
        cluster.withTransactionRetry(raisingRetryOpts(), conn):
          discard await conn.exec("SELECT 1")
      except ValueError:
        raised = true

      doAssert raised
      doAssert cluster.primaryPool.activeCount == 0
      let c = await cluster.primaryPool.acquire()
      c.release()
      await cluster.close()

    waitFor t()

  test "pool.withTransaction commits on success":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptx")
      discard await pool.exec("CREATE TABLE test_ptx (id serial PRIMARY KEY, val text)")

      pool.withTransaction(conn):
        discard await conn.exec(
          "INSERT INTO test_ptx (val) VALUES ($1)", @[toPgParam("pool_commit")]
        )

      let res = await pool.query("SELECT val FROM test_ptx")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pool_commit"

      discard await pool.exec("DROP TABLE test_ptx")
      await pool.close()

    waitFor t()

  test "pool.withTransaction rolls back on exception":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptx_rb")
      discard
        await pool.exec("CREATE TABLE test_ptx_rb (id serial PRIMARY KEY, val text)")

      var raised = false
      var shouldRaise = true
      try:
        pool.withTransaction(conn):
          discard await conn.exec(
            "INSERT INTO test_ptx_rb (val) VALUES ($1)", @[toPgParam("pool_rollback")]
          )
          if shouldRaise:
            raise newException(ValueError, "intentional error")
      except ValueError:
        raised = true

      doAssert raised
      let res = await pool.query("SELECT val FROM test_ptx_rb")
      doAssert res.rows.len == 0

      discard await pool.exec("DROP TABLE test_ptx_rb")
      await pool.close()

    waitFor t()

  test "withTransaction propagates original exception when ROLLBACK fails":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      let killer = await connect(plainConfig())

      var raised = false
      var shouldRaise = true
      try:
        conn.withTransaction:
          let pidRes = await conn.query("SELECT pg_backend_pid()")
          let pid = pidRes.rows[0].getStr(0)
          # Kill the connection from another session
          discard await killer.query(
            "SELECT pg_terminate_backend($1)", @[toPgParam(parseInt(pid).int32)]
          )
          # Give the server a moment to terminate the backend
          await sleepAsync(milliseconds(100))
          if shouldRaise:
            raise newException(ValueError, "original error")
      except ValueError as e:
        raised = true
        doAssert e.msg == "original error"

      doAssert raised
      await killer.close()

    waitFor t()

  test "pool.withTransaction propagates original exception when ROLLBACK fails":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      let killer = await connect(plainConfig())

      var raised = false
      var shouldRaise = true
      try:
        pool.withTransaction(conn):
          let pidRes = await conn.query("SELECT pg_backend_pid()")
          let pid = pidRes.rows[0].getStr(0)
          discard await killer.query(
            "SELECT pg_terminate_backend($1)", @[toPgParam(parseInt(pid).int32)]
          )
          await sleepAsync(milliseconds(100))
          if shouldRaise:
            raise newException(ValueError, "original error")
      except ValueError as e:
        raised = true
        doAssert e.msg == "original error"

      doAssert raised
      await killer.close()
      await pool.close()

    waitFor t()

  test "withTransaction with timeout only":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_timeout")
      discard await conn.exec(
        "CREATE TABLE test_tx_timeout (id serial PRIMARY KEY, val text)"
      )

      conn.withTransaction(seconds(5)):
        discard await conn.exec(
          "INSERT INTO test_tx_timeout (val) VALUES ($1)", @[toPgParam("timeout_only")]
        )

      let res = await conn.query("SELECT val FROM test_tx_timeout")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "timeout_only"

      discard await conn.exec("DROP TABLE test_tx_timeout")
      await conn.close()

    waitFor t()

  test "withTransaction with isolation level commits":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_iso")
      discard
        await conn.exec("CREATE TABLE test_tx_iso (id serial PRIMARY KEY, val text)")

      conn.withTransaction(TransactionOptions(isolation: ilSerializable)):
        discard await conn.exec(
          "INSERT INTO test_tx_iso (val) VALUES ($1)", @[toPgParam("serializable")]
        )

      let res = await conn.query("SELECT val FROM test_tx_iso")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "serializable"

      discard await conn.exec("DROP TABLE test_tx_iso")
      await conn.close()

    waitFor t()

  test "withTransaction with READ ONLY rejects writes":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_ro")
      discard
        await conn.exec("CREATE TABLE test_tx_ro (id serial PRIMARY KEY, val text)")

      var raised = false
      try:
        conn.withTransaction(TransactionOptions(access: amReadOnly)):
          discard await conn.exec(
            "INSERT INTO test_tx_ro (val) VALUES ($1)", @[toPgParam("nope")]
          )
      except PgError:
        raised = true

      doAssert raised

      discard await conn.exec("DROP TABLE test_tx_ro")
      await conn.close()

    waitFor t()

  test "withTransaction with all options":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      conn.withTransaction(
        TransactionOptions(
          isolation: ilSerializable, access: amReadOnly, deferrable: dmDeferrable
        )
      ):
        let res = await conn.query("SELECT 1")
        doAssert res.rows.len == 1

      await conn.close()

    waitFor t()

  test "pool.withTransaction with options":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptx_opts")
      discard
        await pool.exec("CREATE TABLE test_ptx_opts (id serial PRIMARY KEY, val text)")

      pool.withTransaction(conn, TransactionOptions(isolation: ilRepeatableRead)):
        discard await conn.exec(
          "INSERT INTO test_ptx_opts (val) VALUES ($1)", @[toPgParam("pool_opts")]
        )

      let res = await pool.query("SELECT val FROM test_ptx_opts")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pool_opts"

      discard await pool.exec("DROP TABLE test_ptx_opts")
      await pool.close()

    waitFor t()

  test "pool.withTransaction with timeout only":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptx_timeout")
      discard await pool.exec(
        "CREATE TABLE test_ptx_timeout (id serial PRIMARY KEY, val text)"
      )

      pool.withTransaction(conn, seconds(5)):
        discard await conn.exec(
          "INSERT INTO test_ptx_timeout (val) VALUES ($1)", @[toPgParam("pool_timeout")]
        )

      let res = await pool.query("SELECT val FROM test_ptx_timeout")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pool_timeout"

      discard await pool.exec("DROP TABLE test_ptx_timeout")
      await pool.close()

    waitFor t()

  test "withTransaction with TransactionOptions variable":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_opts_var")
      discard await conn.exec(
        "CREATE TABLE test_tx_opts_var (id serial PRIMARY KEY, val text)"
      )

      let opts = TransactionOptions(isolation: ilSerializable)
      conn.withTransaction(opts):
        discard await conn.exec(
          "INSERT INTO test_tx_opts_var (val) VALUES ($1)", @[toPgParam("opts_var")]
        )

      let res = await conn.query("SELECT val FROM test_tx_opts_var")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "opts_var"

      discard await conn.exec("DROP TABLE test_tx_opts_var")
      await conn.close()

    waitFor t()

  test "withTransaction with Duration variable":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_dur_var")
      discard await conn.exec(
        "CREATE TABLE test_tx_dur_var (id serial PRIMARY KEY, val text)"
      )

      let timeout = seconds(5)
      conn.withTransaction(timeout):
        discard await conn.exec(
          "INSERT INTO test_tx_dur_var (val) VALUES ($1)", @[toPgParam("dur_var")]
        )

      let res = await conn.query("SELECT val FROM test_tx_dur_var")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "dur_var"

      discard await conn.exec("DROP TABLE test_tx_dur_var")
      await conn.close()

    waitFor t()

  test "pool.withTransaction with TransactionOptions variable":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptx_opts_var")
      discard await pool.exec(
        "CREATE TABLE test_ptx_opts_var (id serial PRIMARY KEY, val text)"
      )

      let opts = TransactionOptions(isolation: ilRepeatableRead)
      pool.withTransaction(conn, opts):
        discard await conn.exec(
          "INSERT INTO test_ptx_opts_var (val) VALUES ($1)",
          @[toPgParam("pool_opts_var")],
        )

      let res = await pool.query("SELECT val FROM test_ptx_opts_var")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pool_opts_var"

      discard await pool.exec("DROP TABLE test_ptx_opts_var")
      await pool.close()

    waitFor t()

  test "pool.withTransaction with Duration variable":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptx_dur_var")
      discard await pool.exec(
        "CREATE TABLE test_ptx_dur_var (id serial PRIMARY KEY, val text)"
      )

      let timeout = seconds(5)
      pool.withTransaction(conn, timeout):
        discard await conn.exec(
          "INSERT INTO test_ptx_dur_var (val) VALUES ($1)", @[toPgParam("pool_dur_var")]
        )

      let res = await pool.query("SELECT val FROM test_ptx_dur_var")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pool_dur_var"

      discard await pool.exec("DROP TABLE test_ptx_dur_var")
      await pool.close()

    waitFor t()

  test "withSavepoint releases on success":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp")
      discard await conn.exec("CREATE TABLE test_sp (id serial PRIMARY KEY, val text)")

      conn.withTransaction:
        conn.withSavepoint:
          discard await conn.exec(
            "INSERT INTO test_sp (val) VALUES ($1)", @[toPgParam("saved")]
          )

      let res = await conn.query("SELECT val FROM test_sp")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "saved"

      discard await conn.exec("DROP TABLE test_sp")
      await conn.close()

    waitFor t()

  test "withSavepoint rolls back on exception":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp_rb")
      discard
        await conn.exec("CREATE TABLE test_sp_rb (id serial PRIMARY KEY, val text)")

      var shouldRaise = true
      conn.withTransaction:
        discard await conn.exec(
          "INSERT INTO test_sp_rb (val) VALUES ($1)", @[toPgParam("before")]
        )
        try:
          conn.withSavepoint:
            discard await conn.exec(
              "INSERT INTO test_sp_rb (val) VALUES ($1)", @[toPgParam("inner")]
            )
            if shouldRaise:
              raise newException(ValueError, "savepoint error")
        except ValueError:
          discard

      let res = await conn.query("SELECT val FROM test_sp_rb ORDER BY id")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "before"

      discard await conn.exec("DROP TABLE test_sp_rb")
      await conn.close()

    waitFor t()

  test "withSavepoint rolls back on body Defect":
    # A Defect raised in the savepoint body must still ROLLBACK TO SAVEPOINT
    # and re-raise, leaving the outer transaction's work intact. The
    # savepoint block is spliced inline, so the Defect propagates as-is.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp_defect")
      discard
        await conn.exec("CREATE TABLE test_sp_defect (id serial PRIMARY KEY, val text)")

      var caught = false
      conn.withTransaction:
        discard await conn.exec(
          "INSERT INTO test_sp_defect (val) VALUES ($1)", @[toPgParam("outer")]
        )
        try:
          {.push warning[UnreachableCode]: off.} # body always raises
          conn.withSavepoint:
            discard await conn.exec(
              "INSERT INTO test_sp_defect (val) VALUES ($1)", @[toPgParam("inner")]
            )
            raise newException(AssertionDefect, "sp boom")
          {.pop.}
        except Defect:
          caught = true

      doAssert caught, "body Defect must propagate"
      let res = await conn.query("SELECT val FROM test_sp_defect ORDER BY id")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "outer", "savepoint work must be rolled back"

      discard await conn.exec("DROP TABLE test_sp_defect")
      await conn.close()

    waitFor t()

  test "nested withSavepoint":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp_nest")
      discard
        await conn.exec("CREATE TABLE test_sp_nest (id serial PRIMARY KEY, val text)")

      var shouldRaise = true
      conn.withTransaction:
        conn.withSavepoint:
          discard await conn.exec(
            "INSERT INTO test_sp_nest (val) VALUES ($1)", @[toPgParam("outer")]
          )
          try:
            conn.withSavepoint:
              discard await conn.exec(
                "INSERT INTO test_sp_nest (val) VALUES ($1)", @[toPgParam("inner")]
              )
              if shouldRaise:
                raise newException(ValueError, "inner error")
          except ValueError:
            discard

      let res = await conn.query("SELECT val FROM test_sp_nest ORDER BY id")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "outer"

      discard await conn.exec("DROP TABLE test_sp_nest")
      await conn.close()

    waitFor t()

  test "withSavepoint with named savepoint":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp_named")
      discard
        await conn.exec("CREATE TABLE test_sp_named (id serial PRIMARY KEY, val text)")

      conn.withTransaction:
        conn.withSavepoint("my_sp"):
          discard await conn.exec(
            "INSERT INTO test_sp_named (val) VALUES ($1)", @[toPgParam("named")]
          )

      let res = await conn.query("SELECT val FROM test_sp_named")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "named"

      discard await conn.exec("DROP TABLE test_sp_named")
      await conn.close()

    waitFor t()

  test "withSavepoint with timeout and name":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp_timeout_name")
      discard await conn.exec(
        "CREATE TABLE test_sp_timeout_name (id serial PRIMARY KEY, val text)"
      )

      conn.withTransaction:
        conn.withSavepoint("my_sp_tn", seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_sp_timeout_name (val) VALUES ($1)",
            @[toPgParam("timeout_name")],
          )

      let res = await conn.query("SELECT val FROM test_sp_timeout_name")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "timeout_name"

      discard await conn.exec("DROP TABLE test_sp_timeout_name")
      await conn.close()

    waitFor t()

  test "withSavepoint accepts raw and triple-quoted string literal names":
    # Regression: the two-arg overload used to match only nnkStrLit, so raw
    # and triple-quoted names fell into the (timeout, body) branch and failed
    # to compile.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_sp_lit_kinds")
      discard await conn.exec(
        "CREATE TABLE test_sp_lit_kinds (id serial PRIMARY KEY, val text)"
      )

      conn.withTransaction:
        conn.withSavepoint(r"sp_raw"):
          discard await conn.exec(
            "INSERT INTO test_sp_lit_kinds (val) VALUES ($1)", @[toPgParam("raw")]
          )
        conn.withSavepoint("""sp_triple"""):
          discard await conn.exec(
            "INSERT INTO test_sp_lit_kinds (val) VALUES ($1)", @[toPgParam("triple")]
          )

      let res = await conn.query("SELECT val FROM test_sp_lit_kinds ORDER BY id")
      doAssert res.rows.len == 2
      doAssert res.rows[0].getStr(0) == "raw"
      doAssert res.rows[1].getStr(0) == "triple"

      discard await conn.exec("DROP TABLE test_sp_lit_kinds")
      await conn.close()

    waitFor t()

  template txBailOutTemplate(): untyped =
    ## `return` inside a template: invisible to the unexpanded escape walk,
    ## must be caught by the post-expansion re-check.
    if true:
      return

  template txBailOutBreak(): untyped =
    ## `break` inside a template: invisible to the unexpanded escape walk,
    ## must be caught by the post-expansion re-check.
    break

  test "withTransaction rejects return hidden inside a template":
    # A `return` inside a template called from the body would skip
    # COMMIT/ROLLBACK; the typed re-check (checkNoBodyEscapePost) must reject it.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            txBailOutTemplate()

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionDeadline(seconds(5)):
            txBailOutTemplate()

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withConnection(conn):
            txBailOutTemplate()

    )

  test "withTransaction rejects break hidden inside a template":
    # A `break` escaping to a caller-side loop via a template would skip
    # COMMIT/ROLLBACK (or the connection release); the post-expansion
    # re-check must reject it.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withTransaction:
              txBailOutBreak()

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          for i in 0 ..< 3:
            pool.withConnection(conn):
              txBailOutBreak()

    )

  test "withTransaction rejects break/continue passed to a loop template":
    # The unexpanded walk can't see the loop a template wraps around its
    # argument, so it rejects a `break`/`continue` passed to one even when that
    # loop would capture it. The check errs on the side of rejecting.
    template txEachN(n: int, body: untyped) =
      var i = 0
      while i < n:
        inc i
        body

    # Control: the same shape compiles once the escape is removed.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            txEachN(3):
              discard

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            txEachN(3):
              if conn.pid == 0:
                break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withSavepoint:
              txEachN(3):
                continue

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionDeadline(seconds(5)):
            txEachN(3):
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          for i in 0 ..< 3:
            pool.withConnection(conn):
              txEachN(3):
                break

    )

  test "scoped bodies accept variables of a type declared in the body":
    # Regression: splicing the type-checked body back in type-checks it a
    # second time, which Nim rejects for a variable of a body-local object or
    # enum type ("inconsistent typing for reintroduced symbol").
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            type TxLocal = object
              a: int

            let v = TxLocal(a: 1)
            doAssert v.a == 1
            conn.withSavepoint:
              type SpLocal = enum
                spA
                spB

              var e = spA
              doAssert e != spB

    )
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            type RetryLocal = object
              a: int

            let v = RetryLocal(a: 1)
            doAssert v.a == 1

    )
    doAssert compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withTransactionDeadline(conn, seconds(5)):
            type PoolLocal = object
              a: int

            let v = PoolLocal(a: 1)
            doAssert v.a == 1
          pool.withConnection(conn):
            type ConnLocal = enum
              clA
              clB

            var e = clA
            doAssert e != clB

    )

  test "withTransaction rejects break escaping through a template argument":
    # A template that runs its body argument without a loop of its own leaves
    # the `break` bound to the caller's loop.
    template txTwice(body: untyped) =
      body
      body

    # Control: the same shape compiles once the escape is removed.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withTransaction:
              txTwice:
                discard

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withTransaction:
              txTwice:
                break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          for i in 0 ..< 3:
            pool.withConnection(conn):
              txTwice:
                continue

    )

  test "retry/pipeline/cluster scopes reject break passed to a loop template":
    # The unexpanded walk can't see the loop a template wraps around its
    # argument, so it rejects a `break`/`continue` passed to one even when that
    # loop would capture it. The check errs on the side of rejecting.
    template txEachN(n: int, body: untyped) =
      var i = 0
      while i < n:
        inc i
        body

    # Control: the same shape compiles once the escape is removed.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            txEachN(3):
              discard

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            txEachN(3):
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetryDeadline(RetryOptions(), seconds(5)):
            txEachN(3):
              continue

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withTransactionRetry(RetryOptions(), conn):
            txEachN(3):
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withTransactionRetryDeadline(RetryOptions(), conn, seconds(5)):
            txEachN(3):
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          for i in 0 ..< 3:
            pool.withPipeline(p):
              txEachN(3):
                break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          var cfg = plainConfig()
          cfg.targetSessionAttrs = tsaReadWrite
          let cluster = await newPoolCluster(
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
          )
          for i in 0 ..< 3:
            cluster.withReadConnection(c):
              txEachN(3):
                break
            cluster.withWriteConnection(c):
              txEachN(3):
                continue
          cluster.withTransactionRetry(RetryOptions(), conn):
            txEachN(3):
              break

    )

  test "retry/pipeline/cluster scopes reject break escaping through a template":
    template txTwice(body: untyped) =
      body
      body

    # Control: the same shape compiles once the escape is removed.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            txTwice:
              discard

    )
    # No caller loop: the `break`/`continue` would bind to the retry loop.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            txTwice:
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetryDeadline(RetryOptions(), seconds(5)):
            txTwice:
              continue

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withTransactionRetry(RetryOptions(), conn):
            txTwice:
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withTransactionRetryDeadline(RetryOptions(), conn, seconds(5)):
            txTwice:
              break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          for i in 0 ..< 3:
            pool.withPipeline(p):
              txTwice:
                break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          var cfg = plainConfig()
          cfg.targetSessionAttrs = tsaReadWrite
          let cluster = await newPoolCluster(
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
          )
          for i in 0 ..< 3:
            cluster.withReadConnection(c):
              txTwice:
                break

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          var cfg = plainConfig()
          cfg.targetSessionAttrs = tsaReadWrite
          let cluster = await newPoolCluster(
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
          )
          for i in 0 ..< 3:
            cluster.withWriteConnection(c):
              txTwice:
                continue

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          var cfg = plainConfig()
          cfg.targetSessionAttrs = tsaReadWrite
          let cluster = await newPoolCluster(
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
            PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
          )
          cluster.withTransactionRetry(RetryOptions(), conn):
            txTwice:
              break

    )

  test "withTransaction rejects labeled break through a loop template":
    # The template's loop captures only unlabeled `break`s; `break outer` still
    # leaves the body unless the body itself defines `outer`.
    template txEachN(n: int, body: untyped) =
      var i = 0
      while i < n:
        inc i
        body

    template txLabeled(body: untyped) =
      block outer:
        body

    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            block outer:
              txEachN(3):
                break outer
              txLabeled:
                break outer

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          block outer:
            conn.withTransaction:
              txEachN(3):
                break outer

    )
    # A template's own `block outer:` must not hide an escape to the caller's
    # `outer`: its label is gensym'd, so the user's `break outer` still binds
    # to the enclosing block.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          block outer:
            conn.withTransaction:
              txLabeled:
                break outer

    )

  test "withSavepoint rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withSavepoint:
            return

    )

  test "withSavepoint (named) rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withSavepoint("sp"):
            return

    )

  test "pool.withTransaction rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          pool.withTransaction(conn):
            return

    )

  test "return inside nested proc is allowed in withTransaction":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            let inner = proc() =
              return
            inner()

    )

  test "withTransaction rejects break escaping to an enclosing loop":
    # Without the guard the `break` binds to the caller's `for` and skips COMMIT.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withTransaction:
              break

    )

  test "withTransaction allows unlabeled break inside a local block":
    # An unlabeled `break` binds to the innermost enclosing loop or `block:`
    # (UnnamedBreak in Nim >= 2.2), so a body-local `block:` captures it and
    # the COMMIT still runs. Only a `break` with no body-local loop/`block`
    # (line 884 above) can reach a caller-side breakable and is rejected.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withTransaction:
              block:
                if i == 2:
                  break

    )

  test "withTransaction rejects continue escaping to an enclosing loop":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withTransaction:
              continue

    )

  test "pool.withTransaction rejects break escaping to an enclosing loop":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let pool =
            await newPool(initPoolConfig(plainConfig(), minSize = 1, maxSize = 1))
          for i in 0 ..< 3:
            pool.withTransaction(conn):
              break

    )

  test "withTransactionRetry rejects break at compile time":
    # The retry loop is a `while true` the macro owns; a body `break` would bind
    # to it and skip COMMIT even without a caller loop.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            break

    )

  test "withTransactionRetry rejects continue at compile time":
    # A body `continue` would re-run BEGIN on the existing transaction.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetry(RetryOptions()):
            continue

    )

  test "withSavepoint rejects break escaping to an enclosing loop":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for i in 0 ..< 3:
            conn.withSavepoint:
              break

    )

  test "withTransaction accepts break in a while condition":
    # Nim evaluates the condition inside the loop, so an unlabeled `break`
    # there leaves only the `while` and COMMIT still runs.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for j in 0 ..< 2:
            conn.withTransaction:
              while (if j == 0: break ; false):
                discard

    )

  test "withTransaction rejects break in a for iterable":
    # The iterable is evaluated before the loop is entered, so the `break`
    # leaves the body.
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          for j in 0 ..< 2:
            conn.withTransaction:
              for x in (if j == 0: break ; @[1]):
                discard x

    )

  test "withTransaction rejects return in a template defined in the body":
    template txLater(body: untyped) =
      let fn = proc() {.async.} =
        body
      asyncSpawn fn()

    # Control: the same shape compiles once the escape is removed.
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            template bail() =
              txLater:
                discard

            bail()

    )
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            template bail() =
              txLater:
                return

            bail()

    )

  test "break/continue inside a nested loop is allowed in withTransaction":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            for i in 0 ..< 3:
              if i == 1:
                continue
              if i == 2:
                break
              discard i

    )

  test "break inside a nested block is allowed in withTransaction":
    doAssert compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransaction:
            block inner:
              break inner

    )

  test "withTransaction skips ROLLBACK when COMMIT fails":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_commit_fail")
      discard await conn.exec(
        """
        CREATE TABLE test_tx_commit_fail (
          id int PRIMARY KEY,
          ref_id int REFERENCES test_tx_commit_fail(id)
            DEFERRABLE INITIALLY DEFERRED
        )
        """
      )

      var queries = newSeq[string]()
      let tracer = PgTracer()
      tracer.onQueryStart = proc(
          c: PgConnection, data: TraceQueryStartData
      ): TraceContext {.gcsafe, raises: [].} =
        {.cast(gcsafe).}:
          queries.add(data.sql)
        return nil
      conn.tracer = tracer

      var raised = false
      try:
        conn.withTransaction:
          discard await conn.exec("INSERT INTO test_tx_commit_fail VALUES (1, 999)")
      except PgQueryError:
        raised = true

      doAssert raised
      doAssert "COMMIT" in queries
      doAssert "ROLLBACK" notin queries
      doAssert conn.txStatus == tsIdle

      conn.tracer = nil
      discard await conn.exec("DROP TABLE test_tx_commit_fail")
      await conn.close()

    waitFor t()

  test "withSavepoint skips ROLLBACK TO SAVEPOINT when outer transaction has ended":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var queries = newSeq[string]()
      let tracer = PgTracer()
      tracer.onQueryStart = proc(
          c: PgConnection, data: TraceQueryStartData
      ): TraceContext {.gcsafe, raises: [].} =
        {.cast(gcsafe).}:
          queries.add(data.sql)
        return nil
      conn.tracer = tracer

      discard await conn.exec("BEGIN")
      var raised = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withSavepoint("sp_outer_done"):
          # End the outer transaction from inside the savepoint, so the
          # savepoint no longer exists by the time we raise.
          discard await conn.exec("ROLLBACK")
          raise newException(ValueError, "boom")
        {.pop.}
      except ValueError:
        raised = true

      doAssert raised
      doAssert "SAVEPOINT \"sp_outer_done\"" in queries
      var hasRollbackToSp = false
      for q in queries:
        if q.startsWith("ROLLBACK TO SAVEPOINT"):
          hasRollbackToSp = true
          break
      doAssert not hasRollbackToSp
      doAssert conn.txStatus == tsIdle

      conn.tracer = nil
      await conn.close()

    waitFor t()

  test "withSavepoint quotes savepoint name (SQL injection guard)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS sp_injection_probe2")
      discard
        await conn.exec("CREATE TABLE sp_injection_probe2 (id serial PRIMARY KEY)")

      var queries = newSeq[string]()
      let tracer = PgTracer()
      tracer.onQueryStart = proc(
          c: PgConnection, data: TraceQueryStartData
      ): TraceContext {.gcsafe, raises: [].} =
        {.cast(gcsafe).}:
          queries.add(data.sql)
        return nil
      conn.tracer = tracer

      # withSavepoint requires a string-literal name; still worth verifying it
      # is emitted quoted so identifier-legal characters (e.g. dashes) round-trip.
      conn.withTransaction:
        conn.withSavepoint("odd-name"):
          discard await conn.exec("SELECT 1")

      var sawSavepoint = false
      var sawRelease = false
      for q in queries:
        if q == "SAVEPOINT \"odd-name\"":
          sawSavepoint = true
        elif q == "RELEASE SAVEPOINT \"odd-name\"":
          sawRelease = true
      doAssert sawSavepoint
      doAssert sawRelease

      conn.tracer = nil
      discard await conn.exec("DROP TABLE sp_injection_probe2")
      await conn.close()

    waitFor t()

  when hasChronos:
    test "a timed-out withSavepoint does not let the outer COMMIT keep its writes":
      # The cancel lands while the savepoint body sleeps, between statements.
      # The caller catches the timeout and goes on, so an open connection would
      # commit the savepoint's INSERT with the outer transaction.
      proc t() {.async.} =
        let admin = await connect(plainConfig())
        discard await admin.exec("DROP TABLE IF EXISTS test_sp_cancel")
        discard await admin.exec("CREATE TABLE test_sp_cancel (val text)")

        let conn = await connect(plainConfig())
        proc savepointBody() {.async.} =
          conn.withSavepoint("sp"):
            discard await conn.exec("INSERT INTO test_sp_cancel VALUES ('sp')")
            await sleepAsync(seconds(5))

        var outerErr = false
        try:
          conn.withTransaction:
            try:
              await savepointBody().wait(milliseconds(200))
            except AsyncTimeoutError:
              discard
            discard await conn.exec("INSERT INTO test_sp_cancel VALUES ('outer')")
        except CatchableError:
          outerErr = true
        doAssert outerErr, "the outer transaction must fail, not commit"
        doAssert conn.state == csClosed, "got " & $conn.state
        await conn.close()

        let res = await admin.query("SELECT count(*) FROM test_sp_cancel")
        doAssert res.rows[0].getInt64(0) == 0, "rows were committed"

        discard await admin.exec("DROP TABLE test_sp_cancel")
        await admin.close()

      waitFor t()

suite "E2E: Deadline-bounded Transaction":
  test "withTransactionDeadline commits on success":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_txd")
      discard await conn.exec("CREATE TABLE test_txd (id serial PRIMARY KEY, val text)")

      conn.withTransactionDeadline(seconds(5)):
        discard await conn.exec(
          "INSERT INTO test_txd (val) VALUES ($1)", @[toPgParam("deadline_commit")]
        )

      let res = await conn.query("SELECT val FROM test_txd")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "deadline_commit"
      doAssert conn.txStatus == tsIdle

      discard await conn.exec("DROP TABLE test_txd")
      await conn.close()

    waitFor t()

  test "withTransactionDeadline rolls back on body exception":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_txd_rb")
      discard
        await conn.exec("CREATE TABLE test_txd_rb (id serial PRIMARY KEY, val text)")

      var raised = false
      var shouldRaise = true
      try:
        conn.withTransactionDeadline(seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_txd_rb (val) VALUES ($1)", @[toPgParam("nope")]
          )
          if shouldRaise:
            raise newException(ValueError, "intentional")
      except ValueError:
        raised = true

      doAssert raised
      let res = await conn.query("SELECT val FROM test_txd_rb")
      doAssert res.rows.len == 0
      doAssert conn.txStatus == tsIdle

      discard await conn.exec("DROP TABLE test_txd_rb")
      await conn.close()

    waitFor t()

  test "withTransactionDeadline rolls back on body Defect":
    # A Defect raised in the body runs ROLLBACK but surfaces as `PgError`
    # (the Defect is the `parent`): the body runs in a separate async frame,
    # where chronos's async macro re-raises a raw Defect eagerly and crashes
    # the process instead of delivering it to the caller's await.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_txd_defect")
      discard await conn.exec(
        "CREATE TABLE test_txd_defect (id serial PRIMARY KEY, val text)"
      )

      var caught: ref PgError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionDeadline(seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_txd_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "deadline boom")
        {.pop.}
      except PgError as e:
        caught = e

      doAssert caught != nil, "body Defect must surface as PgError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      let res = await conn.query("SELECT val FROM test_txd_defect")
      doAssert res.rows.len == 0, "ROLLBACK must have run"
      doAssert conn.txStatus == tsIdle

      discard await conn.exec("DROP TABLE test_txd_defect")
      await conn.close()

    waitFor t()

  test "withTransactionDeadline Defect runs the ROLLBACK cleanup exactly once":
    # Regression: the Defect arm must not run the ROLLBACK cleanup a second
    # time (a `csClosed` conn makes each run observable as one
    # `csrConnInvalidated` event).
    proc t() {.async.} =
      var cfg = plainConfig()
      let (tracer, skipped) = cleanupSkippedTracer()
      cfg.tracer = tracer
      let conn = await connect(cfg)

      var caught: ref PgError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionDeadline(seconds(5)):
          conn.state = csClosed
          raise newException(AssertionDefect, "txd cleanup once boom")
        {.pop.}
      except PgError as e:
        caught = e

      doAssert caught != nil, "body Defect must surface as PgError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert skipped[].len == 1,
        "the ROLLBACK cleanup must run exactly once, not once per frame (was " &
          $skipped[].len & ")"
      doAssert skipped[][0].kind == ckTxRollback
      doAssert skipped[][0].reason == csrConnInvalidated

      await conn.close()

    waitFor t()

  test "withTransactionDeadline raises PgTimeoutError when body exceeds deadline":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var raised = false
      try:
        conn.withTransactionDeadline(milliseconds(300)):
          # pg_sleep blocks server-side for 2s — exceeds the 300ms deadline.
          discard await conn.query("SELECT pg_sleep(2)")
      except PgTimeoutError:
        raised = true

      doAssert raised
      # Connection is invalidated; not safe to reuse.
      doAssert conn.state == csClosed

      await conn.close()

    waitFor t()

  test "withTransactionDeadline never hands back a reusable connection in a transaction":
    # The deadline expiring between statements leaves a clean wire, so nothing
    # about the connection says the scope failed — but the server is still in
    # the transaction, holding its locks. Whoever the connection is handed to
    # next must not inherit that, so the scope either rolls back and keeps the
    # connection (the body unwound) or retires it (the body could not be
    # cancelled and still owns it). Retirement does not roll back: on the
    # retiring arm the server-side transaction ends with the close below.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_txd_idle")
      discard await conn.exec("CREATE TABLE test_txd_idle (val text)")

      var raised = false
      try:
        conn.withTransactionDeadline(milliseconds(300)):
          discard await conn.exec(
            "INSERT INTO test_txd_idle (val) VALUES ($1)", @[toPgParam("orphan")]
          )
          # The deadline expires here, with the wire idle and the server
          # transaction open.
          await sleepAsync(seconds(3))
      except PgTimeoutError:
        raised = true

      doAssert raised
      doAssert conn.state == csClosed or conn.txStatus == tsIdle,
        "a reusable connection must not carry an open transaction; state=" & $conn.state &
          " tx=" & $conn.txStatus

      await conn.close()
      let checker = await connect(plainConfig())
      let res = await checker.query("SELECT val FROM test_txd_idle")
      doAssert res.rows.len == 0, "the timed-out transaction must not have committed"
      discard await checker.exec("DROP TABLE test_txd_idle")
      await checker.close()

    waitFor t()

  test "withTransactionDeadline with TransactionOptions commits":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      conn.withTransactionDeadline(
        TransactionOptions(isolation: ilSerializable), seconds(5)
      ):
        let res = await conn.query("SELECT 1")
        doAssert res.rows.len == 1

      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "withSavepointDeadline releases on success":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_spd")
      discard await conn.exec("CREATE TABLE test_spd (id serial PRIMARY KEY, val text)")

      conn.withTransaction:
        conn.withSavepointDeadline(seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_spd (val) VALUES ($1)", @[toPgParam("sp_deadline")]
          )

      let res = await conn.query("SELECT val FROM test_spd")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "sp_deadline"

      discard await conn.exec("DROP TABLE test_spd")
      await conn.close()

    waitFor t()

  test "withSavepointDeadline rolls back to savepoint on body exception":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_spd_rb")
      discard
        await conn.exec("CREATE TABLE test_spd_rb (id serial PRIMARY KEY, val text)")

      var shouldRaise = true
      conn.withTransaction:
        discard await conn.exec(
          "INSERT INTO test_spd_rb (val) VALUES ($1)", @[toPgParam("outer")]
        )
        try:
          conn.withSavepointDeadline("sp1", seconds(5)):
            discard await conn.exec(
              "INSERT INTO test_spd_rb (val) VALUES ($1)", @[toPgParam("inner")]
            )
            if shouldRaise:
              raise newException(ValueError, "sp error")
        except ValueError:
          discard

      let res = await conn.query("SELECT val FROM test_spd_rb ORDER BY id")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "outer"

      discard await conn.exec("DROP TABLE test_spd_rb")
      await conn.close()

    waitFor t()

  test "withSavepointDeadline rolls back on body Defect":
    # Like the non-deadline variant, but the body runs in a separate async
    # frame, so the Defect surfaces as `PgError` (parent = Defect) instead of
    # crashing the process on chronos.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_spd_defect")
      discard await conn.exec(
        "CREATE TABLE test_spd_defect (id serial PRIMARY KEY, val text)"
      )

      var caught: ref PgError = nil
      conn.withTransaction:
        discard await conn.exec(
          "INSERT INTO test_spd_defect (val) VALUES ($1)", @[toPgParam("outer")]
        )
        try:
          {.push warning[UnreachableCode]: off.} # body always raises
          conn.withSavepointDeadline("sp1", seconds(5)):
            discard await conn.exec(
              "INSERT INTO test_spd_defect (val) VALUES ($1)", @[toPgParam("inner")]
            )
            raise newException(AssertionDefect, "spd boom")
          {.pop.}
        except PgError as e:
          caught = e

      doAssert caught != nil, "body Defect must surface as PgError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      let res = await conn.query("SELECT val FROM test_spd_defect ORDER BY id")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "outer", "savepoint work must be rolled back"

      discard await conn.exec("DROP TABLE test_spd_defect")
      await conn.close()

    waitFor t()

  test "withSavepointDeadline Defect runs the ROLLBACK TO SAVEPOINT cleanup exactly once":
    # Regression: the Defect arm must not run the ROLLBACK TO SAVEPOINT
    # cleanup a second time (a duplicate would be issued instead of skipped).
    # Only `ckSavepointRollback` events are counted — the outer
    # withTransaction fires its own `ckTxRollback` skip on the same
    # `csClosed` conn.
    proc t() {.async.} =
      var cfg = plainConfig()
      let (tracer, skipped) = cleanupSkippedTracer()
      cfg.tracer = tracer
      let conn = await connect(cfg)

      var caught: ref PgError = nil
      try:
        conn.withTransaction:
          try:
            {.push warning[UnreachableCode]: off.} # body always raises
            conn.withSavepointDeadline("sp1", seconds(5)):
              conn.state = csClosed
              raise newException(AssertionDefect, "spd cleanup once boom")
            {.pop.}
          except PgError as e:
            caught = e
      except PgError:
        discard

      doAssert caught != nil, "body Defect must surface as PgError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      var spSkips = 0
      for rec in skipped[]:
        if rec.kind == ckSavepointRollback:
          inc spSkips
      doAssert spSkips == 1,
        "the ROLLBACK TO SAVEPOINT cleanup must run exactly once, not once per " &
          "frame (was " & $spSkips & ")"

      await conn.close()

    waitFor t()

  test "pool.withTransactionDeadline commits on success":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptxd")
      discard
        await pool.exec("CREATE TABLE test_ptxd (id serial PRIMARY KEY, val text)")

      pool.withTransactionDeadline(conn, seconds(5)):
        discard await conn.exec(
          "INSERT INTO test_ptxd (val) VALUES ($1)", @[toPgParam("pool_deadline")]
        )

      let res = await pool.query("SELECT val FROM test_ptxd")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pool_deadline"

      discard await pool.exec("DROP TABLE test_ptxd")
      await pool.close()

    waitFor t()

  test "pool.withTransactionDeadline rolls back on body Defect":
    # The pool variant's bodyFn is a separate async frame; the Defect must
    # ROLLBACK, release the connection, and surface as `PgPoolError` (parent =
    # Defect) instead of crashing the process on chronos.
    proc t() {.async.} =
      var cfg = plainConfig()
      let (tracer, rollbacks) = rollbackTracer()
      cfg.tracer = tracer
      let pool = await newPool(PoolConfig(connConfig: cfg, minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptxd_defect")
      discard await pool.exec(
        "CREATE TABLE test_ptxd_defect (id serial PRIMARY KEY, val text)"
      )

      let closesBefore = pool.metrics.closeCount
      var caught: ref PgPoolError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        pool.withTransactionDeadline(conn, seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_ptxd_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "pool deadline boom")
        {.pop.}
      except PgPoolError as e:
        caught = e

      doAssert caught != nil, "body Defect must surface as PgPoolError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert await pool.drains(), "connection must be released"
      # The tracer records the ROLLBACK the Defect arm's cleanup issues, so
      # ROLLBACK execution is observed directly. `idleCount` would be
      # indirect: a skipped ROLLBACK discards the conn, but the maintenance
      # loop could replenish to minSize and fake the idle slot.
      doAssert rollbacks[].len == 1,
        "the ROLLBACK cleanup must have run exactly once (was " & $rollbacks[].len & ")"
      doAssert pool.metrics.closeCount == closesBefore,
        "connection must be reusable after ROLLBACK"
      let res = await pool.query("SELECT val FROM test_ptxd_defect")
      doAssert res.rows.len == 0, "ROLLBACK must have run"

      discard await pool.exec("DROP TABLE test_ptxd_defect")
      await pool.close()

    waitFor t()

  test "pool.withTransactionDeadline returns at COMMIT, before a slow reset ends":
    # The reset runs in the background, so the deadline cannot fire in it: a
    # PgTimeoutError for the committed transaction would invite a retry that
    # commits it again. The pg_sleep(1) resetQuery outlasts the 300ms deadline.
    proc t() {.async.} =
      let admin = await connect(plainConfig())
      defer:
        await admin.close()
      discard await admin.exec("DROP TABLE IF EXISTS test_ptxd_reset")
      discard await admin.exec("CREATE TABLE test_ptxd_reset (id int)")
      var cfg = plainConfig()
      let (tracer, resetStartedAt, resetStarted) = resetStartTracer()
      cfg.tracer = tracer
      let pool = await newPool(
        initPoolConfig(cfg, minSize = 1, maxSize = 3, resetQuery = slowResetQuery)
      )
      defer:
        await pool.close()

      let startedAt = Moment.now()
      pool.withTransactionDeadline(conn, milliseconds(300)):
        discard await conn.exec("INSERT INTO test_ptxd_reset VALUES (1)")
      let returnedAt = Moment.now()

      doAssert resetStarted[], "the reset must have started before the call returned"
      doAssert resetStartedAt[] < returnedAt
      doAssert returnedAt - startedAt < seconds(1)
      doAssert pool.activeCount == 1, "the call must return while the reset runs"
      let res = await admin.query("SELECT count(*) FROM test_ptxd_reset")
      doAssert res.rows[0].getStr(0) == "1"
      # 20s bound so slow CI does not flake.
      doAssert await pool.drains(seconds(20)),
        "release must complete within the poll window"

      discard await admin.exec("DROP TABLE test_ptxd_reset")

    waitFor t()

  test "pool.withTransactionRetryDeadline returns at COMMIT, before a slow reset ends":
    # Same construction as the withTransactionDeadline variant above.
    proc t() {.async.} =
      let admin = await connect(plainConfig())
      defer:
        await admin.close()
      discard await admin.exec("DROP TABLE IF EXISTS test_ptxrd_reset")
      discard await admin.exec("CREATE TABLE test_ptxrd_reset (id int)")
      var cfg = plainConfig()
      let (tracer, resetStartedAt, resetStarted) = resetStartTracer()
      cfg.tracer = tracer
      let pool = await newPool(
        initPoolConfig(cfg, minSize = 1, maxSize = 3, resetQuery = slowResetQuery)
      )
      defer:
        await pool.close()

      var runs = 0
      let startedAt = Moment.now()
      pool.withTransactionRetryDeadline(
        RetryOptions(maxAttempts: 3), conn, milliseconds(300)
      ):
        inc runs
        discard await conn.exec("INSERT INTO test_ptxrd_reset VALUES (1)")
      let returnedAt = Moment.now()

      doAssert runs == 1
      doAssert resetStarted[], "the reset must have started before the call returned"
      doAssert resetStartedAt[] < returnedAt
      doAssert returnedAt - startedAt < seconds(1)
      doAssert pool.activeCount == 1, "the call must return while the reset runs"
      let res = await admin.query("SELECT count(*) FROM test_ptxrd_reset")
      doAssert res.rows[0].getStr(0) == "1"
      doAssert await pool.drains(seconds(20)),
        "release must complete within the poll window"

      discard await admin.exec("DROP TABLE test_ptxrd_reset")

    waitFor t()

  test "withTransactionRetryDeadline retries within budget then commits":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_txrd")
      discard
        await conn.exec("CREATE TABLE test_txrd (id serial PRIMARY KEY, val text)")

      var attempts = 0
      conn.withTransactionRetryDeadline(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), seconds(10)
      ):
        inc attempts
        discard
          await conn.exec("INSERT INTO test_txrd (val) VALUES ($1)", @[toPgParam("rd")])
        if attempts < 3:
          raise (ref PgQueryError)(msg: "synthetic", sqlState: "40001")

      doAssert attempts == 3
      let res = await conn.query("SELECT val FROM test_txrd")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "rd"

      discard await conn.exec("DROP TABLE test_txrd")
      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline raises PgTimeoutError when body exceeds deadline":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      try:
        conn.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 5), milliseconds(300)
        ):
          discard await conn.exec("SELECT pg_sleep(2)")
      except PgTimeoutError:
        raised = true
      doAssert raised
      # Connection invalidated on timeout; close it.
      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline never hands back a reusable connection in a transaction":
    # The retry macro owes the same thing the single-attempt one does: a
    # deadline that expires between statements leaves a clean wire, and a
    # settled wire is not a reason to hand back a connection whose server-side
    # transaction is still open holding its locks.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_txrd_idle")
      discard await conn.exec("CREATE TABLE test_txrd_idle (val text)")

      var raised = false
      try:
        conn.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 5), milliseconds(300)
        ):
          discard await conn.exec(
            "INSERT INTO test_txrd_idle (val) VALUES ($1)", @[toPgParam("orphan")]
          )
          # The deadline expires here, with the wire idle and the server
          # transaction open.
          await sleepAsync(seconds(3))
      except PgTimeoutError:
        raised = true

      doAssert raised
      doAssert conn.state == csClosed or conn.txStatus == tsIdle,
        "a reusable connection must not carry an open transaction; state=" & $conn.state &
          " tx=" & $conn.txStatus

      await conn.close()
      let checker = await connect(plainConfig())
      let res = await checker.query("SELECT val FROM test_txrd_idle")
      doAssert res.rows.len == 0, "the timed-out transaction must not have committed"
      discard await checker.exec("DROP TABLE test_txrd_idle")
      await checker.close()

    waitFor t()

  test "withTransactionRetryDeadline exhausts retries and raises the last error":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var attempts = 0
      var raised = false
      try:
        # Long deadline so the loop ends by exhausting maxAttempts (a retryable
        # error every time), not by running out of budget.
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), seconds(10)
        ):
          inc attempts
          raise (ref PgQueryError)(msg: "deadlock", sqlState: "40P01")
        {.pop.}
      except PgQueryError as e:
        raised = true
        doAssert e.sqlState == "40P01"

      doAssert raised
      doAssert attempts == 3

      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline rolls back on body Defect without retrying":
    # The body's Defect runs ROLLBACK and surfaces as `PgError` (parent =
    # Defect); it is never retried.
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_trd_defect")
      discard await conn.exec(
        "CREATE TABLE test_trd_defect (id serial PRIMARY KEY, val text)"
      )

      var attempts = 0
      var caught: ref PgError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), seconds(10)
        ):
          inc attempts
          discard await conn.exec(
            "INSERT INTO test_trd_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "trd boom")
        {.pop.}
      except PgError as e:
        caught = e

      doAssert caught != nil, "body Defect must surface as PgError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert attempts == 1, "a Defect must not be retried"
      let res = await conn.query("SELECT val FROM test_trd_defect")
      doAssert res.rows.len == 0, "ROLLBACK must have run"
      doAssert conn.txStatus == tsIdle

      discard await conn.exec("DROP TABLE test_trd_defect")
      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline Defect runs the ROLLBACK cleanup exactly once":
    # Regression: the Defect arm must not run the ROLLBACK cleanup a second
    # time in the retry loop (a `csClosed` conn makes each run observable as
    # one `csrConnInvalidated` event).
    proc t() {.async.} =
      var cfg = plainConfig()
      let (tracer, skipped) = cleanupSkippedTracer()
      cfg.tracer = tracer
      let conn = await connect(cfg)

      var attempts = 0
      var caught: ref PgError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        conn.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), seconds(10)
        ):
          inc attempts
          conn.state = csClosed
          raise newException(AssertionDefect, "trd cleanup once boom")
        {.pop.}
      except PgError as e:
        caught = e

      doAssert caught != nil, "body Defect must surface as PgError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert attempts == 1, "a Defect must not be retried"
      doAssert skipped[].len == 1,
        "the ROLLBACK cleanup must run exactly once, not once per frame (was " &
          $skipped[].len & ")"
      doAssert skipped[][0].kind == ckTxRollback
      doAssert skipped[][0].reason == csrConnInvalidated

      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline rejects return at compile time":
    doAssert not compiles(
      block:
        proc t() {.async.} =
          let conn = await connect(plainConfig())
          conn.withTransactionRetryDeadline(RetryOptions(), seconds(5)):
            return

    )

  test "pool.withTransactionRetryDeadline retries within budget then commits":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptxrd")
      discard
        await pool.exec("CREATE TABLE test_ptxrd (id serial PRIMARY KEY, val text)")

      var attempts = 0
      pool.withTransactionRetryDeadline(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), conn, seconds(10)
      ):
        inc attempts
        discard await conn.exec(
          "INSERT INTO test_ptxrd (val) VALUES ($1)", @[toPgParam("prd")]
        )
        if attempts < 3:
          raise (ref PgQueryError)(msg: "synthetic", sqlState: "40001")

      doAssert attempts == 3
      let res = await pool.query("SELECT val FROM test_ptxrd")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "prd"

      discard await pool.exec("DROP TABLE test_ptxrd")
      await pool.close()

    waitFor t()

  test "pool.withTransactionRetryDeadline exhausts retries and raises the last error":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))

      var attempts = 0
      var raised = false
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        pool.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), conn, seconds(10)
        ):
          inc attempts
          raise (ref PgQueryError)(msg: "deadlock", sqlState: "40P01")
        {.pop.}
      except PgQueryError as e:
        raised = true
        doAssert e.sqlState == "40P01"

      doAssert raised
      doAssert attempts == 3

      # Pool still usable after exhausting retries (each attempt released its
      # connection cleanly via the per-attempt finally).
      let res = await pool.query("SELECT 1::int")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getInt(0) == 1'i32

      await pool.close()

    waitFor t()

  test "pool.withTransactionRetryDeadline rolls back on body Defect without retrying":
    # The pool variant's bodyFn is a separate async frame; the Defect must
    # ROLLBACK, release, surface as `PgPoolError` (parent = Defect), and never
    # be retried.
    proc t() {.async.} =
      var cfg = plainConfig()
      let (tracer, rollbacks) = rollbackTracer()
      cfg.tracer = tracer
      let pool = await newPool(PoolConfig(connConfig: cfg, minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_ptrd_defect")
      discard await pool.exec(
        "CREATE TABLE test_ptrd_defect (id serial PRIMARY KEY, val text)"
      )

      let closesBefore = pool.metrics.closeCount
      var attempts = 0
      var caught: ref PgPoolError = nil
      try:
        {.push warning[UnreachableCode]: off.} # body always raises
        pool.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1, jitter: false), conn, seconds(10)
        ):
          inc attempts
          discard await conn.exec(
            "INSERT INTO test_ptrd_defect (val) VALUES ($1)", @[toPgParam("leak")]
          )
          raise newException(AssertionDefect, "pool trd boom")
        {.pop.}
      except PgPoolError as e:
        caught = e

      doAssert caught != nil, "body Defect must surface as PgPoolError"
      doAssert caught.parent of Defect,
        "the original Defect must be preserved as parent"
      doAssert attempts == 1, "a Defect must not be retried"
      doAssert await pool.drains(), "connection must be released"
      # See the pool.withTransactionDeadline Defect test: the tracer observes
      # the ROLLBACK the Defect arm's cleanup issues directly, while
      # `idleCount` could be faked by a maintenance-loop replenishment.
      doAssert rollbacks[].len == 1,
        "the ROLLBACK cleanup must have run exactly once (was " & $rollbacks[].len & ")"
      doAssert pool.metrics.closeCount == closesBefore,
        "connection must be reusable after ROLLBACK"
      let res = await pool.query("SELECT val FROM test_ptrd_defect")
      doAssert res.rows.len == 0, "ROLLBACK must have run"

      discard await pool.exec("DROP TABLE test_ptrd_defect")
      await pool.close()

    waitFor t()

  test "pool.withTransactionRetryDeadline drops invalidated connection on deadline":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))

      var raised = false
      try:
        # The body overruns the deadline: the in-flight connection is
        # invalidated (timeoutElse) and PgTimeoutError raised — never retried.
        pool.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 5), conn, milliseconds(300)
        ):
          discard await conn.query("SELECT pg_sleep(2)")
      except PgTimeoutError:
        raised = true

      doAssert raised
      # The bad connection is dropped, not stuck — subsequent pool ops work.
      let res = await pool.query("SELECT 1::int")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getInt(0) == 1'i32

      await pool.close()

    waitFor t()

  when hasChronos:
    # Same handoff-poisoning regression guard as the withTransactionDeadline
    # version above; the retry variant's timeoutElse branches identically on
    # `releasedSym`, so a clean unwind must hand a healthy conn to the waiter.
    test "pool.withTransactionRetryDeadline hands off healthy conn when body unwinds cleanly on deadline":
      proc t() {.async.} =
        let pool =
          await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 1))
        let blocker = await pool.acquire()

        var raised = false
        proc macroTask() {.async.} =
          try:
            pool.withTransactionRetryDeadline(
              RetryOptions(maxAttempts: 5), conn, milliseconds(200)
            ):
              # BEGIN completes well within the deadline, leaving the conn
              # csReady. The cancellation arrives at the sleepAsync await with
              # the conn idle, so bodyFn's `except CancelledError` leaves it
              # untouched and finally's resetSession + release hands a healthy
              # conn to the queued waiter.
              await sleepAsync(seconds(1))
          except PgTimeoutError:
            raised = true

        let macroFut = macroTask()
        # Yield so macroTask queues its acquire before the waiter.
        await sleepAsync(milliseconds(5))

        var waiterOk = false
        proc waiterTask() {.async.} =
          let c = await pool.acquire()
          # A poisoned (csClosed) conn handed via FIFO would fail here.
          let res = await c.query("SELECT 1::int")
          waiterOk = res.rows.len == 1 and res.rows[0].getInt(0) == 1'i32
          c.release()

        let waiterFut = waiterTask()

        # Release blocker: conn goes to macroTask (FIFO head), waiter queued.
        blocker.release()

        await macroFut
        doAssert raised, "deadline should have raised PgTimeoutError"

        # macroTask released a healthy conn; waiter should complete with a
        # usable connection rather than a poisoned one.
        await waiterFut
        doAssert waiterOk, "waiter should have received a usable connection"

        await pool.close()

      waitFor t()

  test "pool.withTransactionDeadline drops invalidated connection on deadline":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))

      var raised = false
      try:
        pool.withTransactionDeadline(conn, milliseconds(300)):
          discard await conn.query("SELECT pg_sleep(2)")
      except PgTimeoutError:
        raised = true

      doAssert raised
      # Subsequent pool ops still work — the bad connection is dropped, not stuck.
      let res = await pool.query("SELECT 1::int")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getInt(0) == 1'i32

      await pool.close()

    waitFor t()

  test "pool.withTransactionDeadline never hands on a connection in a transaction":
    # The pool counterpart of the conn invariant: a deadline that expires
    # between statements leaves a clean wire and an open server-side
    # transaction. `maxSize = 1` forces the next borrower onto whatever the
    # scope left behind, so an inherited transaction shows up as the orphaned
    # row being visible to it.
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 1))
      defer:
        await pool.close()
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_txd_idle")
      discard await pool.exec("CREATE TABLE test_pool_txd_idle (val text)")

      # Holds the body past the deadline; let go right after it, since the
      # asyncdispatch body cannot be cancelled and keeps the only connection.
      let hold = newFuture[void]("hold")
      var raised = false
      try:
        pool.withTransactionDeadline(conn, milliseconds(300)):
          discard await conn.exec(
            "INSERT INTO test_pool_txd_idle (val) VALUES ($1)", @[toPgParam("orphan")]
          )
          await hold.wait(seconds(3))
      except PgTimeoutError:
        raised = true
      if not hold.finished:
        hold.complete()
      doAssert raised

      let next = await pool.acquire()
      doAssert next.txStatus == tsIdle,
        "the next borrower must not inherit an open transaction; tx=" & $next.txStatus
      let res = await next.query("SELECT val FROM test_pool_txd_idle")
      doAssert res.rows.len == 0, "the timed-out transaction must not have committed"
      discard await next.exec("DROP TABLE test_pool_txd_idle")
      next.release()

    waitFor t()

  test "pool.withTransactionRetryDeadline never hands on a connection in a transaction":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 1))
      defer:
        await pool.close()
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_txrd_idle")
      discard await pool.exec("CREATE TABLE test_pool_txrd_idle (val text)")

      # Holds the body past the deadline; let go right after it, since the
      # asyncdispatch body cannot be cancelled and keeps the only connection.
      let hold = newFuture[void]("hold")
      var raised = false
      try:
        pool.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 5), conn, milliseconds(300)
        ):
          discard await conn.exec(
            "INSERT INTO test_pool_txrd_idle (val) VALUES ($1)", @[toPgParam("orphan")]
          )
          await hold.wait(seconds(3))
      except PgTimeoutError:
        raised = true
      if not hold.finished:
        hold.complete()
      doAssert raised

      let next = await pool.acquire()
      doAssert next.txStatus == tsIdle,
        "the next borrower must not inherit an open transaction; tx=" & $next.txStatus
      let res = await next.query("SELECT val FROM test_pool_txrd_idle")
      doAssert res.rows.len == 0, "the timed-out transaction must not have committed"
      discard await next.exec("DROP TABLE test_pool_txrd_idle")
      next.release()

    waitFor t()

  when hasChronos:
    # Under chronos, wait() cancels bodyFn and runs its finally (release)
    # before the timeout handler runs. When the body unwinds cleanly (conn
    # csReady), release() FIFO-hands a healthy connection to a queued waiter,
    # skipping the health check. The handler must NOT then invalidate that
    # already-handed-off connection — a regression that unconditionally calls
    # invalidateOnTimeout would mark it csClosed *after* the handoff, leaving
    # the waiter with a poisoned connection.
    test "pool.withTransactionDeadline hands off healthy conn when body unwinds cleanly on deadline":
      proc t() {.async.} =
        let pool =
          await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 1))
        let blocker = await pool.acquire()

        var raised = false
        proc macroTask() {.async.} =
          try:
            pool.withTransactionDeadline(conn, milliseconds(200)):
              # BEGIN completes well within the deadline, leaving the conn
              # csReady. The cancellation arrives at the sleepAsync await with
              # the conn idle, so bodyFn's `except CancelledError` leaves it
              # untouched and finally's resetSession + release hands a healthy
              # conn to the queued waiter.
              await sleepAsync(seconds(1))
          except PgTimeoutError:
            raised = true

        let macroFut = macroTask()
        # Yield so macroTask queues its acquire before the waiter.
        await sleepAsync(milliseconds(5))

        var waiterOk = false
        proc waiterTask() {.async.} =
          let c = await pool.acquire()
          # A poisoned (csClosed) conn handed via FIFO would fail here.
          let res = await c.query("SELECT 1::int")
          waiterOk = res.rows.len == 1 and res.rows[0].getInt(0) == 1'i32
          c.release()

        let waiterFut = waiterTask()

        # Release blocker: conn goes to macroTask (FIFO head), waiter queued.
        blocker.release()

        await macroFut
        doAssert raised, "deadline should have raised PgTimeoutError"

        # macroTask released a healthy conn; waiter should complete with a
        # usable connection rather than a poisoned one.
        await waiterFut
        doAssert waiterOk, "waiter should have received a usable connection"

        await pool.close()

      waitFor t()

  test "pool.withTransactionDeadline raises PgTimeoutError when acquire times out":
    proc t() {.async.} =
      # maxSize=1: a single held connection forces the next acquire to queue.
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 1))
      let blocker = await pool.acquire()

      var bodyRan = false
      var raised = false
      try:
        pool.withTransactionDeadline(conn, milliseconds(300)):
          # Should never run — acquire must time out before BEGIN.
          bodyRan = true
          discard await conn.exec("SELECT 1")
      except PgTimeoutError:
        raised = true

      doAssert raised
      doAssert not bodyRan

      # Release blocker so any background-queued acquire (asyncdispatch) can
      # settle, then poll until its bodyFn finishes BEGIN/COMMIT and releases
      # the connection (activeCount returns to 0) before pool.close() runs.
      # Bounded by a generous wall-clock cap to avoid hangs on regressions.
      blocker.release()
      let drainDeadline = Moment.now() + seconds(5)
      while pool.activeCount > 0 and Moment.now() < drainDeadline:
        await sleepAsync(milliseconds(10))
      doAssert pool.activeCount == 0,
        "background acquire did not drain within 5s (activeCount=" & $pool.activeCount &
          ")"

      # Pool should still be usable after the timeout.
      let res = await pool.query("SELECT 1::int")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getInt(0) == 1'i32

      await pool.close()

    waitFor t()

  test "withSavepointDeadline raises PgTimeoutError when body exceeds deadline":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var raised = false
      try:
        # Interaction note: the inner deadline fires and invalidates the
        # connection (csClosed) before raising PgTimeoutError. The outer
        # withTransaction's `except CatchableError` then tries ROLLBACK on
        # the closed connection — that simpleExec fails immediately, but
        # withTransaction's inner try/except swallows the cleanup error and
        # re-raises the original PgTimeoutError, which is what we catch here.
        conn.withTransaction:
          conn.withSavepointDeadline(milliseconds(300)):
            # pg_sleep blocks server-side for 2s — exceeds the 300ms deadline.
            discard await conn.query("SELECT pg_sleep(2)")
      except PgTimeoutError:
        raised = true

      doAssert raised
      # Connection is invalidated; not safe to reuse.
      doAssert conn.state == csClosed

      await conn.close()

    waitFor t()

  when hasChronos:
    test "an expired withSavepointDeadline keeps the outer transaction committable":
      # The deadline lands while the body sleeps between statements, so the body
      # unwinds and the savepoint is rolled back on a connection that stays open.
      proc t() {.async.} =
        let conn = await connect(plainConfig())
        discard await conn.exec("DROP TABLE IF EXISTS test_spd_expired")
        discard await conn.exec(
          "CREATE TABLE test_spd_expired (id serial PRIMARY KEY, val text)"
        )

        var raised = false
        conn.withTransaction:
          discard
            await conn.exec("INSERT INTO test_spd_expired (val) VALUES ('before')")
          try:
            conn.withSavepointDeadline("sp1", milliseconds(200)):
              discard
                await conn.exec("INSERT INTO test_spd_expired (val) VALUES ('sp')")
              await sleepAsync(seconds(5))
          except PgTimeoutError:
            raised = true
          doAssert conn.state == csReady, "got " & $conn.state
          doAssert conn.txStatus == tsInTransaction, "got " & $conn.txStatus
          discard await conn.exec("INSERT INTO test_spd_expired (val) VALUES ('after')")

        doAssert raised
        doAssert conn.state == csReady, "got " & $conn.state
        doAssert conn.txStatus == tsIdle, "got " & $conn.txStatus
        let res = await conn.query("SELECT val FROM test_spd_expired ORDER BY id")
        var vals: seq[string]
        for row in res.rows:
          vals.add row.getStr(0)
        doAssert vals == @["before", "after"], "got " & $vals

        discard await conn.exec("DROP TABLE test_spd_expired")
        await conn.close()

      waitFor t()

  test "withSavepointDeadline with auto-generated name round-trips":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_spd_auto")
      discard
        await conn.exec("CREATE TABLE test_spd_auto (id serial PRIMARY KEY, val text)")

      conn.withTransaction:
        # No name argument — macro generates "_sp_<portalCounter>".
        conn.withSavepointDeadline(seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_spd_auto (val) VALUES ($1)", @[toPgParam("auto1")]
          )
        # Second auto-named savepoint in the same tx must get a distinct name.
        conn.withSavepointDeadline(seconds(5)):
          discard await conn.exec(
            "INSERT INTO test_spd_auto (val) VALUES ($1)", @[toPgParam("auto2")]
          )

      let res = await conn.query("SELECT val FROM test_spd_auto ORDER BY id")
      doAssert res.rows.len == 2
      doAssert res.rows[0].getStr(0) == "auto1"
      doAssert res.rows[1].getStr(0) == "auto2"

      discard await conn.exec("DROP TABLE test_spd_auto")
      await conn.close()

    waitFor t()

  test "withSavepointDeadline quotes savepoint name (SQL injection guard)":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS sp_injection_probe")
      discard await conn.exec("CREATE TABLE sp_injection_probe (id serial PRIMARY KEY)")

      # Name containing ';' and embedded '"' — if concatenated unquoted into
      # simpleExec it would execute the trailing DROP TABLE via the simple
      # query protocol's multi-statement support.
      let hostileName = "sp\"; DROP TABLE sp_injection_probe; --"

      var queries = newSeq[string]()
      let tracer = PgTracer()
      tracer.onQueryStart = proc(
          c: PgConnection, data: TraceQueryStartData
      ): TraceContext {.gcsafe, raises: [].} =
        {.cast(gcsafe).}:
          queries.add(data.sql)
        return nil
      conn.tracer = tracer

      conn.withTransaction:
        conn.withSavepointDeadline(hostileName, seconds(5)):
          discard await conn.exec("SELECT 1")

      # Probe table must survive — injection payload never executed.
      let res = await conn.query(
        "SELECT 1 FROM information_schema.tables WHERE table_name = 'sp_injection_probe'"
      )
      doAssert res.rows.len == 1

      # Quoted-identifier form: embedded '"' doubled per SQL rules.
      let quoted = "\"sp\"\"; DROP TABLE sp_injection_probe; --\""
      var sawSavepoint = false
      var sawRelease = false
      for q in queries:
        if q == "SAVEPOINT " & quoted:
          sawSavepoint = true
        elif q == "RELEASE SAVEPOINT " & quoted:
          sawRelease = true
      doAssert sawSavepoint
      doAssert sawRelease

      conn.tracer = nil
      discard await conn.exec("DROP TABLE sp_injection_probe")
      await conn.close()

    waitFor t()

proc swallowQueryError(conn: PgConnection) {.async.} =
  ## Fail a statement and swallow the error, leaving the transaction aborted.
  try:
    discard await conn.exec("SELECT 1/0")
  except PgQueryError:
    discard

const serializationFailureSql =
  "DO $$BEGIN RAISE EXCEPTION 'conflict' USING ERRCODE = 'serialization_failure'; END$$"

proc swallowSerializationFailure(conn: PgConnection) {.async.} =
  ## Like `swallowQueryError`, with a retryable 40001.
  try:
    discard await conn.exec(serializationFailureSql)
  except PgQueryError:
    discard

proc causeState(e: ref PgQueryError): string =
  ## SQLSTATE of the error a synthesized 25P02 names as its parent.
  doAssert e.parent != nil and e.parent of PgQueryError
  (ref PgQueryError)(e.parent).sqlState

proc newRollbackTracedPool(): Future[(PgPool, ref seq[string])] {.async.} =
  ## A single-connection pool recording every ROLLBACK it sends.
  var cfg = plainConfig()
  let (tracer, rollbacks) = rollbackTracer()
  cfg.tracer = tracer
  let pool = await newPool(PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1))
  return (pool, rollbacks)

proc checkKeptWithoutRollback(
    pool: PgPool, used: PgConnection, rollbacks: ref seq[string]
) {.async.} =
  ## After a 25P02 the server has already ended the transaction: no ROLLBACK is
  ## sent and the same connection goes back to the pool ready. With `maxSize: 1`
  ## a discarded connection would come back as a different ref.
  doAssert used != nil
  doAssert rollbacks[].len == 0, "ROLLBACK sent " & $rollbacks[].len & " time(s)"
  doAssert await pool.drains()
  let c = await pool.acquire()
  doAssert c == used, "the connection must be reused, not replaced"
  doAssert c.state == csReady
  doAssert c.txStatus == tsIdle
  c.release()

suite "E2E: COMMIT answered with ROLLBACK":
  test "withTransaction raises 25P02 and skips ROLLBACK":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_commit_rb")
      discard await conn.exec("CREATE TABLE test_commit_rb (val text)")

      var queries = newSeq[string]()
      let tracer = PgTracer()
      tracer.onQueryStart = proc(
          c: PgConnection, data: TraceQueryStartData
      ): TraceContext {.gcsafe, raises: [].} =
        {.cast(gcsafe).}:
          queries.add(data.sql)
        return nil
      var lastEnd: TraceQueryEndData
      tracer.onQueryEnd = proc(
          ctx: TraceContext, c: PgConnection, data: TraceQueryEndData
      ) {.gcsafe, raises: [].} =
        {.cast(gcsafe).}:
          lastEnd = data
      conn.tracer = tracer

      var err: ref PgQueryError = nil
      try:
        conn.withTransaction:
          discard await conn.exec("INSERT INTO test_commit_rb VALUES ('lost')")
          await conn.swallowQueryError()
      except PgQueryError as e:
        err = e

      doAssert err != nil
      doAssert err.sqlState == SqlStateInFailedSqlTransaction
      doAssert err.errorField('C') == SqlStateInFailedSqlTransaction
      doAssert err.severity == "ERROR"
      doAssert err.hint.len > 0
      doAssert err.msg.startsWith("ERROR: COMMIT rolled back")
      doAssert err.causeState == "22012"
      doAssert err.detail == "Aborted by: division by zero (SQLSTATE 22012)"
      doAssert retryAdvice(err) == raUnclear
      # Taken by the COMMIT, not left on the connection.
      doAssert conn.txAbortFields.len == 0
      doAssert "COMMIT" in queries
      doAssert "ROLLBACK" notin queries
      # COMMIT is the last traced statement; its end hook sees the failure.
      doAssert queries[^1] == "COMMIT"
      doAssert lastEnd.err of PgQueryError
      doAssert (ref PgQueryError)(lastEnd.err).sqlState == SqlStateInFailedSqlTransaction
      doAssert conn.txStatus == tsIdle
      conn.tracer = nil
      let res = await conn.query("SELECT val FROM test_commit_rb")
      doAssert res.rows.len == 0

      discard await conn.exec("DROP TABLE test_commit_rb")
      await conn.close()

    waitFor t()

  test "25P02 names the error that aborted the transaction":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var err: ref PgQueryError = nil
      try:
        conn.withTransaction:
          # Recovered by the savepoint, so it did not abort the transaction.
          try:
            conn.withSavepoint:
              discard await conn.exec("SELECT 'x'::int")
          except PgQueryError:
            discard
          await conn.swallowQueryError()
          # Rejected with the server's own 25P02, which must not replace the cause.
          await conn.swallowQueryError()
      except PgQueryError as e:
        err = e

      doAssert err != nil
      doAssert err.sqlState == SqlStateInFailedSqlTransaction
      doAssert err.causeState == "22012"

      await conn.close()

    waitFor t()

  test "25P02 names the cause when BEGIN was batched with the failing statement":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var err: ref PgQueryError = nil
      try:
        conn.withTransaction:
          # A cause from an earlier block that must not be reported.
          await conn.swallowSerializationFailure()
          discard await conn.simpleExec("ROLLBACK")
          # Fails a new block straight from idle.
          try:
            discard await conn.simpleQuery("BEGIN; SELECT 1/0")
          except PgQueryError:
            discard
      except PgQueryError as e:
        err = e

      doAssert err != nil
      doAssert err.sqlState == SqlStateInFailedSqlTransaction
      doAssert err.causeState == "22012"

      await conn.close()

    waitFor t()

  test "withTransactionRetry does not retry 25P02 with a non-retryable cause":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var attempts = 0
      var sqlState = ""
      try:
        conn.withTransactionRetry(RetryOptions(maxAttempts: 3, baseDelayMs: 1)):
          inc attempts
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      doAssert attempts == 1
      doAssert conn.txStatus == tsIdle

      await conn.close()

    waitFor t()

  test "withTransactionRetry retries 25P02 when listed":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_commit_rb_retry")
      discard await conn.exec("CREATE TABLE test_commit_rb_retry (val text)")

      var attempts = 0
      conn.withTransactionRetry(
        RetryOptions(
          maxAttempts: 3,
          baseDelayMs: 1,
          retryableStates: @[SqlStateInFailedSqlTransaction],
        )
      ):
        inc attempts
        discard await conn.exec("INSERT INTO test_commit_rb_retry VALUES ('ok')")
        if attempts == 1:
          await conn.swallowQueryError()

      doAssert attempts == 2
      let res = await conn.query("SELECT val FROM test_commit_rb_retry")
      doAssert res.rows.len == 1

      discard await conn.exec("DROP TABLE test_commit_rb_retry")
      await conn.close()

    waitFor t()

  test "withTransactionRetry retries 25P02 when its cause is retryable":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_commit_rb_cause")
      discard await conn.exec("CREATE TABLE test_commit_rb_cause (val text)")

      var attempts = 0
      var ignored = 0
      conn.withTransactionRetry(RetryOptions(maxAttempts: 3, baseDelayMs: 1)):
        inc attempts
        let p = newPipeline(conn)
        # First, so the INSERT's own 25P02 must not replace it as the cause.
        if attempts == 1:
          p.addExec(serializationFailureSql)
        p.addExec("INSERT INTO test_commit_rb_cause VALUES ('ok')")
        let ir = await p.executeIsolated()
        for e in ir.errors:
          if e != nil:
            inc ignored

      doAssert attempts == 2
      doAssert ignored == 2
      let res = await conn.query("SELECT val FROM test_commit_rb_cause")
      doAssert res.rows.len == 1

      discard await conn.exec("DROP TABLE test_commit_rb_cause")
      await conn.close()

    waitFor t()

  test "withTransactionDeadline raises 25P02":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var sqlState = ""
      try:
        conn.withTransactionDeadline(seconds(5)):
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      doAssert conn.state == csReady
      doAssert conn.txStatus == tsIdle

      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline does not retry 25P02 with a non-retryable cause":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var attempts = 0
      var sqlState = ""
      try:
        conn.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1), seconds(5)
        ):
          inc attempts
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      doAssert attempts == 1
      doAssert conn.state == csReady
      doAssert conn.txStatus == tsIdle

      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline retries 25P02 when its cause is retryable":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      var attempts = 0
      conn.withTransactionRetryDeadline(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1), seconds(5)
      ):
        inc attempts
        if attempts == 1:
          await conn.swallowSerializationFailure()

      doAssert attempts == 2
      doAssert conn.state == csReady
      doAssert conn.txStatus == tsIdle

      await conn.close()

    waitFor t()

  test "pool.withTransaction raises 25P02 and keeps the connection":
    proc t() {.async.} =
      let (pool, rollbacks) = await newRollbackTracedPool()
      discard await pool.exec("DROP TABLE IF EXISTS test_pool_commit_rb")
      discard await pool.exec("CREATE TABLE test_pool_commit_rb (val text)")

      var used: PgConnection = nil
      var sqlState = ""
      try:
        pool.withTransaction(conn):
          used = conn
          discard await conn.exec("INSERT INTO test_pool_commit_rb VALUES ('lost')")
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      await pool.checkKeptWithoutRollback(used, rollbacks)
      let res = await pool.query("SELECT val FROM test_pool_commit_rb")
      doAssert res.rows.len == 0

      discard await pool.exec("DROP TABLE test_pool_commit_rb")
      await pool.close()

    waitFor t()

  test "pool.withTransactionRetry does not retry 25P02 with a non-retryable cause":
    proc t() {.async.} =
      let (pool, rollbacks) = await newRollbackTracedPool()

      var used: PgConnection = nil
      var attempts = 0
      var sqlState = ""
      try:
        pool.withTransactionRetry(RetryOptions(maxAttempts: 3, baseDelayMs: 1), conn):
          inc attempts
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      doAssert attempts == 1
      await pool.checkKeptWithoutRollback(used, rollbacks)

      await pool.close()

    waitFor t()

  test "pool.withTransactionDeadline raises 25P02 and keeps the connection":
    proc t() {.async.} =
      let (pool, rollbacks) = await newRollbackTracedPool()

      var used: PgConnection = nil
      var sqlState = ""
      try:
        pool.withTransactionDeadline(conn, seconds(5)):
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      await pool.checkKeptWithoutRollback(used, rollbacks)

      await pool.close()

    waitFor t()

  test "pool.withTransactionRetryDeadline does not retry 25P02 with a non-retryable cause":
    proc t() {.async.} =
      let (pool, rollbacks) = await newRollbackTracedPool()

      var used: PgConnection = nil
      var attempts = 0
      var sqlState = ""
      try:
        pool.withTransactionRetryDeadline(
          RetryOptions(maxAttempts: 3, baseDelayMs: 1), conn, seconds(5)
        ):
          inc attempts
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState

      doAssert sqlState == SqlStateInFailedSqlTransaction
      doAssert attempts == 1
      await pool.checkKeptWithoutRollback(used, rollbacks)

      await pool.close()

    waitFor t()

  test "pool.withTransactionRetryDeadline retries 25P02 when its cause is retryable":
    proc t() {.async.} =
      let (pool, rollbacks) = await newRollbackTracedPool()

      var used: PgConnection = nil
      var attempts = 0
      pool.withTransactionRetryDeadline(
        RetryOptions(maxAttempts: 3, baseDelayMs: 1), conn, seconds(5)
      ):
        inc attempts
        used = conn
        if attempts == 1:
          await conn.swallowSerializationFailure()

      doAssert attempts == 2
      await pool.checkKeptWithoutRollback(used, rollbacks)

      await pool.close()

    waitFor t()

  test "cluster transaction macros raise 25P02 with a non-retryable cause":
    proc t() {.async.} =
      var cfg = plainConfig()
      cfg.targetSessionAttrs = tsaReadWrite
      let (tracer, rollbacks) = rollbackTracer()
      cfg.tracer = tracer
      let cluster = await newPoolCluster(
        PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
        PoolConfig(connConfig: cfg, minSize: 1, maxSize: 1),
      )
      let pool = cluster.primaryPool
      let retryOpts = RetryOptions(maxAttempts: 3, baseDelayMs: 1)

      var used: PgConnection = nil
      var attempts = 0
      var sqlState = ""
      try:
        cluster.withTransaction(conn):
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState
      doAssert sqlState == SqlStateInFailedSqlTransaction, "withTransaction"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      sqlState = ""
      try:
        cluster.withTransactionRetry(retryOpts, conn):
          inc attempts
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState
      doAssert sqlState == SqlStateInFailedSqlTransaction, "withTransactionRetry"
      doAssert attempts == 1, "withTransactionRetry"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      sqlState = ""
      try:
        cluster.withTransactionDeadline(conn, seconds(5)):
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState
      doAssert sqlState == SqlStateInFailedSqlTransaction, "withTransactionDeadline"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      attempts = 0
      sqlState = ""
      try:
        cluster.withTransactionRetryDeadline(retryOpts, conn, seconds(5)):
          inc attempts
          used = conn
          await conn.swallowQueryError()
      except PgQueryError as e:
        sqlState = e.sqlState
      doAssert sqlState == SqlStateInFailedSqlTransaction,
        "withTransactionRetryDeadline"
      doAssert attempts == 1, "withTransactionRetryDeadline"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      await cluster.close()

    waitFor t()

const bodyEndTable = "test_tx_body_end"

proc commitInBody(conn: PgConnection, n: int) {.async.} =
  ## End the transaction from a macro's body: row `n` commits with it, and row
  ## `n + 1` is inserted in autocommit.
  let insert = "INSERT INTO " & bodyEndTable & " VALUES ($1)"
  discard await conn.exec(insert, @[toPgParam(n)])
  discard await conn.exec("COMMIT")
  discard await conn.exec(insert, @[toPgParam(n + 1)])

proc bodyEndRows(conn: PgConnection): Future[seq[string]] {.async.} =
  let res = await conn.query("SELECT id FROM " & bodyEndTable & " ORDER BY id")
  for row in res.rows:
    result.add(row.getStr(0))

proc commitTracer(): (PgTracer, ref int) =
  ## Count the COMMITs sent, the body's own included.
  let commits = new int
  let tracer = PgTracer()
  tracer.onQueryStart = proc(
      conn: PgConnection, data: TraceQueryStartData
  ): TraceContext {.gcsafe, raises: [].} =
    if data.sql == "COMMIT":
      inc commits[]
    return nil
  (tracer, commits)

suite "E2E: transaction ended inside the body":
  test "conn transaction macros raise PgStateError instead of COMMIT":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS " & bodyEndTable)
      discard await conn.exec("CREATE TABLE " & bodyEndTable & " (id int)")
      let (tracer, commits) = commitTracer()
      conn.tracer = tracer
      let retryOpts = RetryOptions(maxAttempts: 3, baseDelayMs: 1)

      var raised = 0
      try:
        conn.withTransaction:
          await conn.commitInBody(1)
      except PgStateError:
        inc raised
      try:
        conn.withTransactionRetry(retryOpts):
          await conn.commitInBody(3)
      except PgStateError:
        inc raised
      try:
        conn.withTransactionDeadline(seconds(5)):
          await conn.commitInBody(5)
      except PgStateError:
        inc raised
      try:
        conn.withTransactionRetryDeadline(retryOpts, seconds(5)):
          await conn.commitInBody(7)
      except PgStateError:
        inc raised

      doAssert raised == 4
      # Only the bodies' own COMMITs went out, and no body ran twice.
      doAssert commits[] == 4, "COMMIT sent " & $commits[] & " times"
      doAssert conn.state == csReady and conn.txStatus == tsIdle
      conn.tracer = nil
      doAssert (await conn.bodyEndRows()) == @["1", "2", "3", "4", "5", "6", "7", "8"]

      discard await conn.exec("DROP TABLE " & bodyEndTable)
      await conn.close()

    waitFor t()

  test "withTransaction raises PgStateError for a body that rolls back":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS " & bodyEndTable)
      discard await conn.exec("CREATE TABLE " & bodyEndTable & " (id int)")

      var raised = false
      try:
        conn.withTransaction:
          discard await conn.exec("INSERT INTO " & bodyEndTable & " VALUES (1)")
          discard await conn.exec("ROLLBACK")
      except PgStateError:
        raised = true
      doAssert raised
      doAssert conn.state == csReady and conn.txStatus == tsIdle
      doAssert (await conn.bodyEndRows()).len == 0

      # The connection takes the next transaction.
      conn.withTransaction:
        discard await conn.exec("INSERT INTO " & bodyEndTable & " VALUES (2)")
      doAssert (await conn.bodyEndRows()) == @["2"]

      discard await conn.exec("DROP TABLE " & bodyEndTable)
      await conn.close()

    waitFor t()

  test "pool transaction macros raise PgStateError and keep the connection":
    proc t() {.async.} =
      let (pool, rollbacks) = await newRollbackTracedPool()
      discard await pool.exec("DROP TABLE IF EXISTS " & bodyEndTable)
      discard await pool.exec("CREATE TABLE " & bodyEndTable & " (id int)")
      let retryOpts = RetryOptions(maxAttempts: 3, baseDelayMs: 1)

      var used: PgConnection = nil
      var attempts = 0
      var raised = false
      try:
        pool.withTransaction(conn):
          used = conn
          await conn.commitInBody(1)
      except PgStateError:
        raised = true
      doAssert raised, "withTransaction"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      raised = false
      try:
        pool.withTransactionRetry(retryOpts, conn):
          inc attempts
          used = conn
          await conn.commitInBody(3)
      except PgStateError:
        raised = true
      doAssert raised and attempts == 1, "withTransactionRetry"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      raised = false
      try:
        pool.withTransactionDeadline(conn, seconds(5)):
          used = conn
          await conn.commitInBody(5)
      except PgStateError:
        raised = true
      doAssert raised, "withTransactionDeadline"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      attempts = 0
      raised = false
      try:
        pool.withTransactionRetryDeadline(retryOpts, conn, seconds(5)):
          inc attempts
          used = conn
          await conn.commitInBody(7)
      except PgStateError:
        raised = true
      doAssert raised and attempts == 1, "withTransactionRetryDeadline"
      await pool.checkKeptWithoutRollback(used, rollbacks)

      let c = await pool.acquire()
      doAssert (await c.bodyEndRows()) == @["1", "2", "3", "4", "5", "6", "7", "8"]
      c.release()
      discard await pool.exec("DROP TABLE " & bodyEndTable)
      await pool.close()

    waitFor t()

suite "E2E: execInTransaction / queryInTransaction":
  test "execInTransaction commits successfully":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_eit")
      discard await conn.exec("CREATE TABLE test_eit (id serial PRIMARY KEY, val text)")

      let tag = await conn.execInTransaction(
        "INSERT INTO test_eit (val) VALUES ($1)", @[toPgParam("pipelined")]
      )
      doAssert tag == "INSERT 0 1"

      # Verify committed
      let res = await conn.query("SELECT val FROM test_eit")
      doAssert res.rows.len == 1
      doAssert res.rows[0].getStr(0) == "pipelined"

      discard await conn.exec("DROP TABLE test_eit")
      await conn.close()

    waitFor t()

  test "execInTransaction rolls back on error":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_eit_err")
      discard await conn.exec(
        "CREATE TABLE test_eit_err (id serial PRIMARY KEY, val text UNIQUE)"
      )
      discard await conn.exec("INSERT INTO test_eit_err (val) VALUES ('existing')")

      var raised = false
      try:
        discard await conn.execInTransaction(
          "INSERT INTO test_eit_err (val) VALUES ($1)", @[toPgParam("existing")]
        )
      except PgError:
        raised = true

      doAssert raised
      doAssert conn.state == csReady

      # Verify no extra row was committed
      let res = await conn.query("SELECT count(*) FROM test_eit_err")
      doAssert res.rows[0].getStr(0) == "1"

      discard await conn.exec("DROP TABLE test_eit_err")
      await conn.close()

    waitFor t()

  test "execInTransaction with PgParam":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_eit_pg")
      discard await conn.exec("CREATE TABLE test_eit_pg (id int, name text)")

      let tag = await conn.execInTransaction(
        "INSERT INTO test_eit_pg (id, name) VALUES ($1, $2)",
        @[toPgParam(42'i32), toPgParam("typed")],
      )
      doAssert tag == "INSERT 0 1"

      let res = await conn.query("SELECT name FROM test_eit_pg WHERE id = 42")
      doAssert res.rows[0].getStr(0) == "typed"

      discard await conn.exec("DROP TABLE test_eit_pg")
      await conn.close()

    waitFor t()

  test "execInTransaction with TransactionOptions":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_eit_opts")
      discard
        await conn.exec("CREATE TABLE test_eit_opts (id serial PRIMARY KEY, val text)")

      let tag = await conn.execInTransaction(
        "INSERT INTO test_eit_opts (val) VALUES ($1)",
        @[toPgParam("serializable")],
        TransactionOptions(isolation: ilSerializable),
      )
      doAssert tag == "INSERT 0 1"

      let res = await conn.query("SELECT val FROM test_eit_opts")
      doAssert res.rows[0].getStr(0) == "serializable"

      discard await conn.exec("DROP TABLE test_eit_opts")
      await conn.close()

    waitFor t()

  test "execInTransaction discards RETURNING rows and commits them":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_eit_ret")
      discard
        await conn.exec("CREATE TABLE test_eit_ret (id serial PRIMARY KEY, val text)")

      let tag = await conn.execInTransaction(
        "INSERT INTO test_eit_ret (val) " &
          "SELECT 'v' || g FROM generate_series(1, 1000) g RETURNING id, val"
      )
      doAssert tag == "INSERT 0 1000"
      doAssert conn.state == csReady
      doAssert conn.txStatus == tsIdle

      let res = await conn.query("SELECT count(*) FROM test_eit_ret")
      doAssert res.rows[0].getStr(0) == "1000"

      discard await conn.exec("DROP TABLE test_eit_ret")
      await conn.close()

    waitFor t()

  test "execInTransaction with comment-only SQL does not capture COMMIT tag":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # Comment-only (or empty) user SQL yields EmptyQueryResponse instead of
      # CommandComplete. The returned tag must reflect the empty user statement,
      # never the trailing COMMIT.
      let tag = await conn.execInTransaction("-- nothing here")
      doAssert tag == ""
      doAssert conn.state == csReady
      doAssert conn.txStatus == tsIdle

      await conn.close()

    waitFor t()

  test "queryInTransaction returns rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_qit")
      discard await conn.exec("CREATE TABLE test_qit (id serial PRIMARY KEY, val text)")
      discard await conn.exec("INSERT INTO test_qit (val) VALUES ('a'), ('b'), ('c')")

      let qr = await conn.queryInTransaction("SELECT val FROM test_qit ORDER BY id")
      doAssert qr.rows.len == 3
      doAssert qr.rows[0].getStr(0) == "a"
      doAssert qr.rows[1].getStr(0) == "b"
      doAssert qr.rows[2].getStr(0) == "c"

      discard await conn.exec("DROP TABLE test_qit")
      await conn.close()

    waitFor t()

  test "queryInTransaction with PgParam":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_qit_pg")
      discard await conn.exec("CREATE TABLE test_qit_pg (id int, val text)")
      discard
        await conn.exec("INSERT INTO test_qit_pg (id, val) VALUES (1, 'x'), (2, 'y')")

      let qr = await conn.queryInTransaction(
        "SELECT val FROM test_qit_pg WHERE id = $1", @[toPgParam(1'i32)]
      )
      doAssert qr.rows.len == 1
      doAssert qr.rows[0].getStr(0) == "x"

      discard await conn.exec("DROP TABLE test_qit_pg")
      await conn.close()

    waitFor t()

  test "queryInTransaction with TransactionOptions":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      let qr = await conn.queryInTransaction(
        "SELECT 1",
        @[],
        TransactionOptions(isolation: ilSerializable, access: amReadOnly),
      )
      doAssert qr.rows.len == 1

      await conn.close()

    waitFor t()

  test "queryInTransaction with rfBinary decodes binary rows":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # rfBinary makes the server send binary DataRows; the recv loop must
      # record the requested column formats so accessors take the binary
      # decode path instead of reading raw big-endian bytes as text.
      let qr = await conn.queryInTransaction(
        "SELECT 42::int4, 'hello'::text", @[], resultFormat = rfBinary
      )
      doAssert qr.rows.len == 1
      doAssert qr.fields[0].formatCode == 1
      doAssert qr.fields[1].formatCode == 1
      doAssert qr.rows[0].getInt(0) == 42
      doAssert qr.rows[0].getStr(1) == "hello"

      await conn.close()

    waitFor t()

  test "queryInTransaction with comment-only SQL does not capture COMMIT tag":
    proc t() {.async.} =
      let conn = await connect(plainConfig())

      # Comment-only (or empty) user SQL yields EmptyQueryResponse instead of
      # CommandComplete. commandTag must stay empty, never the trailing COMMIT.
      let qr = await conn.queryInTransaction("/* empty */")
      doAssert qr.rows.len == 0
      doAssert qr.commandTag == ""
      doAssert conn.state == csReady
      doAssert conn.txStatus == tsIdle

      await conn.close()

    waitFor t()

  test "pool.execInTransaction":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_peit")
      discard
        await pool.exec("CREATE TABLE test_peit (id serial PRIMARY KEY, val text)")

      let tag = await pool.execInTransaction(
        "INSERT INTO test_peit (val) VALUES ($1)", @[toPgParam("pool_tx")]
      )
      doAssert tag == "INSERT 0 1"

      let res = await pool.query("SELECT val FROM test_peit")
      doAssert res.rows[0].getStr(0) == "pool_tx"

      discard await pool.exec("DROP TABLE test_peit")
      await pool.close()

    waitFor t()

  test "pool.queryInTransaction":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))

      let qr = await pool.queryInTransaction("SELECT 42::int4", @[])
      doAssert qr.rows.len == 1
      doAssert qr.rows[0].getStr(0) == "42"

      await pool.close()

    waitFor t()

  test "pool.execInTransaction with TransactionOptions":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))
      discard await pool.exec("DROP TABLE IF EXISTS test_peit_opts")
      discard
        await pool.exec("CREATE TABLE test_peit_opts (id serial PRIMARY KEY, val text)")

      let tag = await pool.execInTransaction(
        "INSERT INTO test_peit_opts (val) VALUES ($1)",
        @[toPgParam("serializable")],
        TransactionOptions(isolation: ilSerializable),
      )
      doAssert tag == "INSERT 0 1"

      let res = await pool.query("SELECT val FROM test_peit_opts")
      doAssert res.rows[0].getStr(0) == "serializable"

      discard await pool.exec("DROP TABLE test_peit_opts")
      await pool.close()

    waitFor t()

  test "pool.queryInTransaction with TransactionOptions":
    proc t() {.async.} =
      let pool =
        await newPool(PoolConfig(connConfig: plainConfig(), minSize: 1, maxSize: 3))

      let qr = await pool.queryInTransaction(
        "SELECT 7::int4", @[], TransactionOptions(isolation: ilRepeatableRead)
      )
      doAssert qr.rows.len == 1
      doAssert qr.rows[0].getStr(0) == "7"

      await pool.close()

    waitFor t()

suite "E2E: Nested BEGIN rejection":
  # Nested BEGIN is a server-side no-op; the inner COMMIT would silently end the
  # outer transaction and confirm its uncommitted work. Every top-level
  # BEGIN/COMMIT scope must reject entry when a transaction is already active.

  test "withTransaction rejects nested BEGIN":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      conn.withTransaction:
        try:
          conn.withTransaction:
            discard await conn.exec("SELECT 1")
        except PgStateError:
          raised = true
      doAssert raised
      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "withTransactionRetry rejects nested BEGIN":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      conn.withTransaction:
        try:
          conn.withTransactionRetry(RetryOptions(maxAttempts: 2)):
            discard await conn.exec("SELECT 1")
        except PgStateError:
          raised = true
      doAssert raised
      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "withTransactionDeadline rejects nested BEGIN":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      conn.withTransaction:
        try:
          conn.withTransactionDeadline(seconds(5)):
            discard await conn.exec("SELECT 1")
        except PgStateError:
          raised = true
      doAssert raised
      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "withTransactionRetryDeadline rejects nested BEGIN":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      conn.withTransaction:
        try:
          conn.withTransactionRetryDeadline(RetryOptions(maxAttempts: 2), seconds(5)):
            discard await conn.exec("SELECT 1")
        except PgStateError:
          raised = true
      doAssert raised
      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "execInTransaction rejects nested BEGIN":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      conn.withTransaction:
        try:
          discard await conn.execInTransaction("SELECT 1")
        except PgStateError:
          raised = true
      doAssert raised
      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "queryInTransaction rejects nested BEGIN":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      var raised = false
      conn.withTransaction:
        try:
          discard await conn.queryInTransaction("SELECT 1")
        except PgStateError:
          raised = true
      doAssert raised
      doAssert conn.txStatus == tsIdle
      await conn.close()

    waitFor t()

  test "outer withTransaction ROLLBACKs on inner rejection, not COMMITs":
    proc t() {.async.} =
      let conn = await connect(plainConfig())
      discard await conn.exec("DROP TABLE IF EXISTS test_tx_nest_reject")
      discard await conn.exec(
        "CREATE TABLE test_tx_nest_reject (id serial PRIMARY KEY, val text)"
      )

      var raised = false
      try:
        conn.withTransaction:
          discard await conn.exec(
            "INSERT INTO test_tx_nest_reject (val) VALUES ($1)", @[toPgParam("outer")]
          )
          conn.withTransaction:
            discard await conn.exec("SELECT 1")
      except PgStateError:
        raised = true

      doAssert raised
      doAssert conn.txStatus == tsIdle
      let res = await conn.query("SELECT count(*) FROM test_tx_nest_reject")
      doAssert res.rows[0].getInt64(0) == 0,
        "outer INSERT must have been rolled back, not committed by inner COMMIT"

      discard await conn.exec("DROP TABLE test_tx_nest_reject")
      await conn.close()

    waitFor t()

static:
  # An unlabeled `break` binds to the innermost enclosing loop or `block:`
  # (UnnamedBreak in Nim >= 2.2), so a body-local `block:` captures it and
  # the COMMIT/RELEASE still runs. Only a `break` with no loop/`block` in
  # scope inside the body can skip the COMMIT/RELEASE.
  proc escapes(src: string): bool =
    escapingStmts(parseStmt(src)).len > 0

  doAssert(not escapes("block:\n  break"))
  doAssert(not escapes("block:\n  if x:\n    break"))
  doAssert escapes("break")
  doAssert(not escapes("while true:\n  block:\n    break"))
  doAssert(not escapes("while true:\n  break"))
  doAssert(not escapes("block lbl:\n  break lbl"))
  doAssert escapes("block lbl:\n  discard\nbreak lbl")
  doAssert(not escapes("while true:\n  continue"))
  doAssert escapes("block:\n  continue")
  # Before expansion the loop a template wraps around its argument is
  # invisible, so a `break` passed to a template is rejected; so is a `return`
  # inside a call.
  doAssert escapes("eachN(3):\n  break")
  doAssert escapes("later:\n  return")
  # A `return` in a body-local template is collected (asyncdispatch's `async`
  # rewrites it before the template expands), not its `break`/`continue`: they
  # only reach the body through an expansion, which the typed re-check
  # catches. A body-local proc is skipped.
  block:
    let found = escapingStmts(
      parseStmt("template bail =\n  later:\n    return\n  break\nproc p() =\n  return")
    )
    doAssert found.len == 1 and found[0].kind == nnkReturnStmt
  # A `while` condition is evaluated inside the loop, where a `break` leaves
  # only that `while`; a `continue` there binds to an enclosing loop. A `for`
  # iterable is evaluated before the loop is entered.
  doAssert(not escapes("while (if x: break; false):\n  discard"))
  doAssert escapes("while (if x: continue; false):\n  discard")
  doAssert escapes("for i in (if x: break; s):\n  discard")
  doAssert(not escapes("while (block: break; false):\n  discard"))
  doAssert(not escapes("for i in s:\n  (if x: break)"))
