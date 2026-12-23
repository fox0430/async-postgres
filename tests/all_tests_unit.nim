## Tests that need no PostgreSQL (pure logic or in-process mock servers).
{.push warning[UnusedImport]: off.}
import
  test_aggregate, test_async_backend, test_auth, test_bytes, test_cache,
  test_config_redaction, test_conn_types, test_copy_out_rows, test_copy_race,
  test_copy_rows, test_credentials_provider, test_dsn, test_dsn_env, test_errors,
  test_fill_recvbuf, test_keepalive, test_largeobject_parse, test_listen_reconnect,
  test_macro_env_names, test_macro_sym_guard, test_network_failure, test_pass_file,
  test_physical_replication, test_pkcs8, test_pgoutput_stream, test_pgoutput_two_phase,
  test_pool, test_pool_cluster, test_pool_session_reset, test_private_access_guard,
  test_protocol, test_protocol_fuzz, test_protocol_version, test_replication,
  test_replication_auto_confirm, test_replication_keepalive, test_replication_restart,
  test_require_peer, test_row_mapping, test_rowdata, test_saslprep, test_sendbuf_seal,
  test_server_error, test_session_attrs, test_source_scan, test_sql, test_ssl,
  test_tls_error_paths, test_transaction_cancel, test_transaction_helpers,
  test_tx_cleanup_defect, test_type_lookup, test_types_array, test_types_inline,
  test_types_misc, test_types_numeric, test_types_range, test_types_registry,
  test_types_scalar, test_types_temporal, test_types_user_defined,
  test_types_validation, test_unit_advisory_lock, test_unit_bearssl, test_unit_core,
  test_unit_cursor, test_unit_copy, test_unit_direct, test_unit_exec,
  test_unit_lifecycle, test_unit_pipeline, test_unit_prepared, test_unit_query,
  test_unit_simple_query, test_unit_transaction
{.pop.}
