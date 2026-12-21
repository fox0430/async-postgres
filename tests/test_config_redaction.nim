## Unit tests for the public rendering of `ConnConfig` and `ConnCredentials`:
## the credential fields must not reach a log through `$` or `repr`, the other
## fields keep the default rendering, and the redaction follows the config into
## a containing object.

import std/[unittest, strutils]

import ../async_postgres

const
  Password = "S3CRET-PW"
  SslPassword = "S3CRET-PASSPHRASE"
  SslKey = "-----BEGIN PRIVATE KEY-----\nS3CRET-KEY\n-----END PRIVATE KEY-----"

type
  Holder = object
    config: ConnConfig
    label: string

  RefHolder = object
    config: ref ConnConfig

proc testConfig(): ConnConfig =
  ConnConfig(
    host: "127.0.0.1",
    port: 5432,
    user: "alice",
    database: "app",
    password: Password,
    sslKey: SslKey,
    sslPassword: SslPassword,
    sslMode: sslDisable,
  )

suite "ConnConfig rendering":
  test "$ redacts the password and the client key":
    let rendered = $testConfig()
    check "password: \"***\"" in rendered
    check "sslKey: \"***\"" in rendered
    check "sslPassword: \"***\"" in rendered
    check Password notin rendered
    check "S3CRET-KEY" notin rendered
    check SslPassword notin rendered
    check "alice" in rendered
    check "127.0.0.1" in rendered

  test "repr redacts the password and the client key":
    let rendered = repr(testConfig())
    check "password: \"***\"" in rendered
    check "sslKey: \"***\"" in rendered
    check Password notin rendered
    check "S3CRET-KEY" notin rendered
    check SslPassword notin rendered

  test "a containing object's $ redacts the config":
    let rendered = $Holder(config: testConfig(), label: "x")
    check "password: \"***\"" in rendered
    check "sslKey: \"***\"" in rendered
    check Password notin rendered
    check "S3CRET-KEY" notin rendered
    check SslPassword notin rendered

  # Outside ARC/ORC, repr walks nested values through RTTI, bypassing the
  # overload.
  when defined(nimV2):
    test "a containing object's repr redacts the config":
      let rendered = repr(Holder(config: testConfig(), label: "x"))
      check "password: \"***\"" in rendered
      check "sslKey: \"***\"" in rendered
      check Password notin rendered
      check "S3CRET-KEY" notin rendered
      check SslPassword notin rendered

    test "a containing object's repr redacts a ref config":
      let r = new ConnConfig
      r[] = testConfig()
      let rendered = repr(RefHolder(config: r))
      check "password: \"***\"" in rendered
      check Password notin rendered
      check "S3CRET-KEY" notin rendered
      check SslPassword notin rendered

  test "repr of a ref or ptr config redacts it":
    var cfg = testConfig()
    let r = new ConnConfig
    r[] = cfg
    for rendered in [repr(r), repr(addr cfg)]:
      check "password: \"***\"" in rendered
      check "sslKey: \"***\"" in rendered
      check Password notin rendered
      check "S3CRET-KEY" notin rendered
      check SslPassword notin rendered
    check repr(r).startsWith("ref ConnConfig(")
    check repr((ref ConnConfig)(nil)) == "nil"

  test "$ keeps the default object rendering of the other fields":
    let cfg = ConnConfig(user: "利用者", password: Password)
    let rendered = $cfg
    check "user: \"利用者\"" in rendered
    check "credentialsProvider: ..." in rendered
    check Password notin rendered

  test "$ renders a set credentials provider as a callback, not an address":
    var cfg = testConfig()
    cfg.credentialsProvider = makeCredentialsProvider:
      ConnCredentials(password: "other")
    let rendered = $cfg
    check "credentialsProvider: ..." in rendered
    check Password notin rendered

  test "$ works at compile time":
    const Rendered = $testConfig()
    check Password notin Rendered
    check "sslKey: \"***\"" in Rendered

  test "an empty credential renders as empty, not masked":
    let rendered = $ConnConfig(host: "h")
    check "password: \"\"" in rendered
    check "sslKey: \"\"" in rendered
    check "sslPassword: \"\"" in rendered
    check "password: \"\"" in repr(ConnConfig(host: "h"))

suite "ConnCredentials rendering":
  test "$ and repr redact the password":
    let creds = ConnCredentials(user: "alice", password: Password)
    for rendered in [$creds, repr(creds)]:
      check "password: \"***\"" in rendered
      check Password notin rendered
      check "alice" in rendered
    check ($creds).startsWith("(")
    check repr(creds).startsWith("ConnCredentials(")
    let r = new ConnCredentials
    r[] = creds
    check Password notin repr(r)

  test "an empty password renders as empty":
    check "password: \"\"" in $ConnCredentials(user: "alice")
