## Tests that need a live PostgreSQL at 127.0.0.1:15432 (docker-compose.yml).
{.push warning[UnusedImport]: off.}
import
  test_abandonment_e2e, test_advisory_lock, test_cancel_e2e, test_e2e_arrays,
  test_e2e_connection, test_e2e_convenience, test_e2e_copy, test_e2e_cursor,
  test_e2e_errors, test_e2e_listen, test_e2e_pgoutput_stream,
  test_e2e_pgoutput_two_phase, test_e2e_pipeline, test_e2e_pool, test_e2e_query,
  test_e2e_replication, test_e2e_transaction, test_e2e_types, test_largeobject,
  test_tracing
{.pop.}
