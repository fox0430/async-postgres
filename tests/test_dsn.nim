import std/[random, unittest, os, tempfiles, strutils, options]
when defined(posix):
  import std/posix

import ../async_postgres/[async_backend, pg_connection]
import ../async_postgres/pg_connection/dsn {.all.}
import ../async_postgres/pg_connection/types
import ./clear_pg_env

clearPgEnv()

const dummyPem = "-----BEGIN CERTIFICATE-----\ndummy\n-----END CERTIFICATE-----\n"

proc writeKeyFile(content: string, mode: int = 0o600): string =
  ## Create a temp file holding ``content`` with the requested POSIX mode and
  ## return its path. Caller is responsible for removing it.
  let (f, p) = createTempFile("pg_test_key_", ".pem")
  f.write(content)
  f.close()
  when defined(posix):
    discard chmod(cstring(p), Mode(mode))
  p

proc writePemFile(content: string): string =
  let (f, p) = createTempFile("pg_test_pem_", ".pem")
  f.write(content)
  f.close()
  p

suite "parseDsn":
  test "full DSN":
    let cfg = parseDsn("postgresql://myuser:mypass@dbhost:5433/mydb")
    check cfg.user == "myuser"
    check cfg.password == "mypass"
    check cfg.host == "dbhost"
    check cfg.port == 5433
    check cfg.database == "mydb"

  test "postgres:// scheme":
    let cfg = parseDsn("postgres://u:p@h:1234/d")
    check cfg.user == "u"
    check cfg.password == "p"
    check cfg.host == "h"
    check cfg.port == 1234
    check cfg.database == "d"

  test "minimal DSN - scheme only":
    let cfg = parseDsn("postgresql://", environment = false)
    check cfg.host == "127.0.0.1"
    check cfg.port == 5432
    check cfg.user == ""
    check cfg.database == ""

  test "host only":
    let cfg = parseDsn("postgresql://localhost", environment = false)
    check cfg.host == "localhost"
    check cfg.port == 5432
    check cfg.user == ""

  test "host and port":
    let cfg = parseDsn("postgresql://localhost:9999")
    check cfg.host == "localhost"
    check cfg.port == 9999

  test "host and database":
    let cfg = parseDsn("postgresql://localhost/testdb")
    check cfg.host == "localhost"
    check cfg.port == 5432
    check cfg.database == "testdb"

  test "user only":
    let cfg = parseDsn("postgresql://admin@localhost")
    check cfg.user == "admin"
    check cfg.password == ""
    check cfg.host == "localhost"

  test "user and password":
    let cfg = parseDsn("postgresql://admin:secret@localhost")
    check cfg.user == "admin"
    check cfg.password == "secret"

  test "database with no host":
    let cfg = parseDsn("postgresql:///mydb")
    check cfg.host == "127.0.0.1"
    check cfg.port == 5432
    check cfg.database == "mydb"

  test "URL-encoded password with special chars":
    let cfg = parseDsn("postgresql://user:p%40ss%3Aw%2Fd@host/db")
    check cfg.user == "user"
    check cfg.password == "p@ss:w/d"
    check cfg.host == "host"
    check cfg.database == "db"

  test "lowercase percent-encoding decodes too":
    check parseDsn("postgresql://user:p%3aw%2fd%7e@host/db").password == "p:w/d~"

  test "parseDsn raises only PgError":
    proc parse(dsn: string): ConnConfig {.raises: [PgError].} =
      parseDsn(dsn)

    check parse("postgresql://user:p%40ss@host/db").password == "p@ss"

  test "URL-encoded user":
    let cfg = parseDsn("postgresql://my%40user@host/db")
    check cfg.user == "my@user"

  template rejectedMsg(dsn: string): string =
    var msg = ""
    try:
      discard parseDsn(dsn)
    except PgConfigError as e:
      msg = e.msg
    msg

  test "userinfo ends at the last raw '@' in the authority":
    var cfg = parseDsn("postgresql://u:p@ss@h/db")
    check cfg.user == "u"
    check cfg.password == "p@ss"
    check cfg.host == "h"
    check cfg.database == "db"
    cfg = parseDsn("postgresql://user@srv:pw@srv.example.com:6432/db")
    check cfg.user == "user@srv"
    check cfg.password == "pw"
    check cfg.host == "srv.example.com"
    check cfg.port == 6432

  test "raw '@' in the database is rejected even without a password or port":
    const tail = "SECRETtail-XYZ"
    for dsn in [
      "postgresql://svc/admin@" & tail & "@db.example.com/app", # '/' in the user
      "postgresql://my/" & tail & "@h/db",
      "postgresql://db1/appdb@replica",
      "postgresql://h/a@b/c",
      "postgresql://[::1]/a@b",
      "postgresql:///a@b",
      "postgresql://alice@h/app@replica",
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check "%2F" in msg
      check "%40" in msg
      check tail notin msg

  test "raw '@' in a query value stays in the query":
    for (dsn, host, port) in [
      ("postgresql://h/?user=alice@example.com", "h", 5432),
      ("postgresql://h:5433/?user=alice@example.com", "h", 5433),
      ("postgresql://[::1]:5432/?user=alice@example.com", "::1", 5432),
      ("postgresql://h/db?user=alice@example.com", "h", 5432),
      ("postgresql://h:5433/db?user=alice@example.com", "h", 5433),
      ("postgresql://h/db?application_name=svc:1&user=alice@example.com", "h", 5432),
      ("postgresql:///db?host=[::1]&user=alice@example.com", "[::1]", 5432),
    ]:
      let cfg = parseDsn(dsn)
      check cfg.user == "alice@example.com"
      check cfg.password == ""
      check cfg.host == host
      check cfg.port == port
    let cfg = parseDsn("postgresql://u:pw@h/db?application_name=svc@x")
    check cfg.user == "u"
    check cfg.password == "pw"
    check cfg.host == "h"
    check cfg.applicationName == "svc@x"

  test "raw '@' in the database after a password or port is rejected":
    const tail = "SECRETtail-XYZ"
    for dsn in [
      "postgresql://u:p@" & tail & "/s@h", # '@' and '/' in the password
      "postgresql://u:p@s/" & tail & "@h/db",
      "postgresql://u:pw@primary/app@replica", # '@' in the database
      "postgresql://u:1234/" & tail & "@h", # numeric password, no database
      "postgresql://u:1234/" & tail & "@h/db",
      "postgresql://u:p/" & tail & "@h/db", # non-numeric password head
      "postgresql://u:ab/c" & tail & "%zz@h", # bad escape in the tail
      "postgresql://[::1]:5432/" & tail & "@x",
      "postgresql://user@srv:1234/" & tail & "@h", # '@' in the user name
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check "%40" in msg
      check "%2F" in msg
      check tail notin msg

  test "a raw '/' in a password is reported before authority errors":
    const tail = "SECRETtail-XYZ"
    for dsn in [
      "postgresql://user:pa:ss/" & tail & "@host/db", # would be unbracketed IPv6
      "postgresql://u:p%zz/" & tail & "@h", # would be a bad port escape
      "postgresql://u:1x/" & tail & "@h", # would be an invalid port
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check "%2F" in msg
      check tail notin msg

  test "raw '?' in the userinfo before a query with no path is rejected":
    const tail = "SECRETtail-XYZ"
    for dsn in [
      "postgresql://u:1234?application_name=" & tail & "@h", # password as port
      "postgresql://u:p@" & tail & "?k@h/db", # '@' and '?' in the password
      "postgresql://u:12?" & tail & "@h/db",
      "postgresql://my?" & tail & "@h/db", # '?' in the user name
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check "%3F" in msg
      check "%40" in msg
      check tail notin msg

  test "raw '@' in a forwarded query parameter is kept":
    var cfg = parseDsn("postgresql://u:pw@h/db?search_path=a@b")
    check cfg.host == "h"
    check cfg.password == "pw"
    check cfg.extraParams == @[("search_path", "a@b")]
    cfg = parseDsn("postgresql://h/db?options=-c%20log_line_prefix%3D%25u@%25d")
    check cfg.extraParams == @[("options", "-c log_line_prefix=%u@%d")]
    cfg = parseDsn("postgresql://h/db?search_path=a%40b")
    check cfg.extraParams == @[("search_path", "a@b")]

  test "raw '@' in a query with no path is rejected":
    for dsn in [
      "postgresql://h:5433?user=alice@example.com",
      "postgresql://[::1]:5432?user=alice@example.com",
      "postgresql://[::1]?user=alice@example.com",
      "postgresql://localhost?user=alice@example.com",
      "postgresql://h1,h2:5433?user=alice@example.com",
      "postgresql://u:pw@h?application_name=svc@x",
      "postgresql://?user=alice@example.com",
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check "%40" in msg
      check "add '/' before '?'" in msg

  test "raw '/' in the user name before a password is rejected":
    const tail = "SECRETtail-XYZ"
    for dsn in [
      "postgresql://my/user:" & tail & "@h/db",
      "postgresql://my/user:" & tail & "@h",
      "postgresql://my/user:p@" & tail & "@h/db",
      "postgresql://my/user:" & tail & "@h?application_name=x",
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check tail notin msg

  test "an unmatched '[' does not hide a port from the ambiguous guard":
    for dsn in [
      "postgresql://u[x:5432/pw@h/db",
      "postgresql://u[:5/x@h/db",
      "postgresql://a[:1/b@c/db",
      # A bracket pair not at an element start does not hide the port.
      "postgresql://a[b:5432,x]y/tail@h/db",
      "postgresql://h,a[b:1]/x@h/db",
    ]:
      let msg = rejectedMsg(dsn)
      check "Ambiguous" in msg
      check "%2F" in msg
      check "%40" in msg

  test "brackets in the authority take any host, as in libpq":
    for (dsn, host) in [
      ("postgresql://[localhost]:5433/db", "localhost"),
      ("postgresql://[127.0.0.1]:5433/db", "127.0.0.1"),
      ("postgresql://[fe80::1%25eth0]:5433/db", "fe80::1%eth0"),
    ]:
      let cfg = parseDsn(dsn)
      check cfg.host == host
      check cfg.port == 5433

  test "encoded '@' after userinfo or after host:port is accepted":
    var cfg = parseDsn("postgresql://u:pw@primary/app%40replica")
    check cfg.host == "primary"
    check cfg.password == "pw"
    check cfg.database == "app@replica"
    cfg = parseDsn("postgresql://srv:5432?user=admin%40srv&password=s3cret")
    check cfg.host == "srv"
    check cfg.user == "admin@srv"
    check cfg.password == "s3cret"

  test "unrelated errors carry no password hint":
    for dsn in [
      "postgresql://h:ab/db", "postgresql:///db?host=h&port=zz",
      "postgresql://h/db?port=zz", "postgresql://[::1]:zz/db",
    ]:
      let msg = rejectedMsg(dsn)
      check "Invalid port" in msg
      check "%2F" notin msg

  test "encoded '/' and '?' in the password":
    let cfg = parseDsn("postgresql://u:a%2Fb%3Fc@h/db")
    check cfg.password == "a/b?c"
    check cfg.host == "h"

  test "URL-encoded database":
    let cfg = parseDsn("postgresql://host/my%2Fdb")
    check cfg.database == "my/db"

  test "percent-encoded Unix socket dir as URI host (libpq parity)":
    let cfg = parseDsn("postgresql://%2Fvar%2Frun%2Fpostgresql/db")
    check cfg.host == "/var/run/postgresql"
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "/var/run/postgresql"

  test "IPv6 zone id percent-encoded in URI host (libpq parity)":
    let cfg = parseDsn("postgresql://[fe80::1%25eth0]:5433/db")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "fe80::1%eth0"
    check cfg.hosts[0].port == 5433

  test "encoded comma stays inside one authority host (libpq parity)":
    # The authority splits on commas before percent-decoding.
    let cfg = parseDsn("postgresql://a%2Cb/db")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "a,b"

  test "query parameter host decodes before splitting (libpq parity)":
    let cfg = parseDsn("postgresql:///db?host=a%2Cb")
    check cfg.hosts.len == 2
    check cfg.hosts[0].host == "a"
    check cfg.hosts[1].host == "b"

  test "percent-encoded port in URI authority":
    let cfg = parseDsn("postgresql://h1:%35433/db")
    check cfg.hosts.len == 1
    check cfg.hosts[0].port == 5433

  test "plus stays literal in URI components (libpq parity)":
    let cfg = parseDsn("postgresql://a+b:p+w@host/d+b?application_name=x+y")
    check cfg.user == "a+b"
    check cfg.password == "p+w"
    check cfg.database == "d+b"
    check cfg.applicationName == "x+y"

  test "error: malformed percent-encoding in URI":
    expect PgError:
      discard parseDsn("postgresql://host/db?application_name=a%zz")
    expect PgError:
      discard parseDsn("postgresql://host/db%2")

  test "error: encoded zero byte in URI":
    expect PgError:
      discard parseDsn("postgresql://host/d%00b")

  test "error: raw zero byte in URI startup values":
    # `pctDecode` rejects an encoded `%00`; a literal NUL must fail at parse time
    # too, otherwise it would split the startup key/value pair on the wire.
    for dsn in [
      "postgresql://us\0er@host/db", "postgresql://host/db\0name",
      "postgresql://host/db?application_name=a\0b", "postgresql://host/db?sslmde=a\0b",
    ]:
      var msg = ""
      try:
        discard parseDsn(dsn)
      except PgConfigError as e:
        msg = e.msg
      check "Forbidden zero byte" in msg

  test "raw zero byte in a password still parses":
    # The password has no C-string use on the wire: SCRAM only hashes it, and
    # the cleartext/MD5 messages are checked when they are built.
    let cfg = parseDsn("postgresql://u:p\0w@host/db")
    check cfg.password == "p\0w"

  test "error: raw zero byte in URI connect-target values":
    # host/hostaddr cross the same C boundary as a startup parameter:
    # `getAddrInfo` cuts the name at the NUL, so the DSN would dial a host it
    # does not name.
    for dsn in [
      "postgresql://ho\0st/db", "postgresql://h1,ho\0st2/db",
      "postgresql://host/db?hostaddr=1.2.3.4\0x",
    ]:
      var msg = ""
      try:
        discard parseDsn(dsn)
      except PgConfigError as e:
        msg = e.msg
      check "Forbidden zero byte" in msg

  test "error: raw zero byte in a passfile path is rejected":
    # The path reaches `open` as a C string, like a certificate path.
    for dsn in [
      "passfile=/tmp/x\0.pgpass", "postgresql://host/db?passfile=/tmp/x\0.pgpass"
    ]:
      var msg = ""
      try:
        discard parseDsn(dsn, environment = false)
      except PgConfigError as e:
        msg = e.msg
      check "Forbidden zero byte in passfile" in msg
    expect PgConfigError:
      discard initConnConfig(passFile = "/tmp/x\0.pgpass")

  test "requiressl is read as sslmode, as libpq does":
    # Deprecated alias: a value starting with "1" means require, else prefer.
    for (dsn, mode) in [
      ("host=h requiressl=1", sslRequire),
      ("host=h requiressl=10", sslRequire),
      ("host=h requiressl=0", sslPrefer),
      ("host=h requiressl=disable", sslPrefer),
      ("postgresql://h/db?requiressl=1", sslRequire),
      ("postgresql://h/db?requiressl=0", sslPrefer),
    ]:
      let cfg = parseDsn(dsn, environment = false)
      check cfg.sslMode == mode
      check cfg.extraParams.len == 0
    # The last setting wins, whichever spelling is used.
    check parseDsn("host=h sslmode=disable requiressl=1", environment = false).sslMode ==
      sslRequire
    check parseDsn("host=h requiressl=1 sslmode=disable", environment = false).sslMode ==
      sslDisable

  test "query param application_name":
    let cfg = parseDsn("postgresql://host/db?application_name=myapp")
    check cfg.applicationName == "myapp"

  test "unknown query params go to extraParams":
    let cfg = parseDsn(
      "postgresql://host/db?search_path=public&options=-c%20log_statement%3Dall"
    )
    check cfg.extraParams.len == 2
    check cfg.extraParams[0] == ("search_path", "public")
    check cfg.extraParams[1] == ("options", "-c log_statement=all")

  test "client_encoding accepts only UTF8 spellings":
    for v in ["UTF8", "utf-8", "Unicode"]:
      let cfg = parseDsn("postgresql://host/db?client_encoding=" & v)
      check cfg.extraParams.len == 0
    check parseDsn("host=h client_encoding=utf8").extraParams.len == 0
    check parseDsn("host=h CLIENT_ENCODING=utf8").extraParams.len == 0
    expect PgConfigError:
      discard parseDsn("postgresql://host/db?client_encoding=SJIS")
    expect PgConfigError:
      discard parseDsn("host=h client_encoding=auto")

  test "validateConnConfig rejects a non-UTF8 client_encoding in extraParams":
    var cfg = parseDsn("postgresql://host/db")
    cfg.extraParams = @[("client_encoding", "UTF-8")]
    validateConnConfig(cfg)
    cfg.extraParams = @[("client_encoding", "SJIS")]
    expect PgConfigError:
      validateConnConfig(cfg)
    cfg.extraParams = @[("CLIENT_ENCODING", "LATIN1")]
    expect PgConfigError:
      validateConnConfig(cfg)

  test "validateConnConfig rejects a non-UTF8 client_encoding in options":
    var cfg = parseDsn("postgresql://host/db")
    for opts in [
      "-c client_encoding=UTF8", "--client-encoding=unicode",
      "-c search_path=a\\ b -c work_mem=64MB", "-c client_encoding",
    ]:
      cfg.extraParams = @[("options", opts)]
      validateConnConfig(cfg)
    for opts in [
      "-c client_encoding=LATIN1", "-cclient_encoding=SJIS", "--CLIENT-ENCODING=SJIS",
      "-c work_mem=1MB  -c   client_encoding=SJIS", "-c client_encoding=a\\ b",
    ]:
      cfg.extraParams = @[("options", opts)]
      expect PgConfigError:
        validateConnConfig(cfg)
    expect PgConfigError:
      discard parseDsn("host=h options='-c client_encoding=LATIN1'")
    expect PgConfigError:
      discard parseDsn("postgresql://host/db?CLIENT_ENCODING=LATIN1")

  test "DateStyle accepts only the ISO output style":
    for v in ["ISO", "iso, DMY", "DMY", "YMD, ISO", "\"ISO\", MDY", "Euro"]:
      let cfg = parseDsn("host=h DateStyle='" & v & "'")
      check cfg.extraParams == @[("DateStyle", v)]
    for v in [
      "SQL, DMY", "Postgres", "PostgreSQL, DMY", "german", "DEFAULT", "ISO, \"SQL\""
    ]:
      expect PgConfigError:
        discard parseDsn("host=h DateStyle='" & v & "'")
    expect PgConfigError:
      discard parseDsn("postgresql://host/db?datestyle=SQL")

  test "validateConnConfig rejects a non-ISO DateStyle in extraParams and options":
    var cfg = parseDsn("postgresql://host/db")
    for p in [
      ("DateStyle", "ISO, DMY"),
      ("datestyle", "MDY"),
      ("options", "-c DateStyle=DMY"),
      ("options", "--datestyle=ISO,YMD"),
    ]:
      cfg.extraParams = @[p]
      validateConnConfig(cfg)
    for p in [
      ("DATESTYLE", "SQL"),
      ("options", "-c DateStyle=SQL,DMY"),
      ("options", "-cdatestyle=German"),
      ("options", "-c work_mem=1MB --DateStyle=Postgres"),
      ("options", "-c datestyle=postgresql"),
    ]:
      cfg.extraParams = @[p]
      expect PgConfigError:
        validateConnConfig(cfg)
    expect PgConfigError:
      discard parseDsn("host=h options='-c DateStyle=SQL'")

  test "namesNonIsoDateStyle matches the server's style tokens":
    # The server takes any token starting with "postgres" as that style.
    for v in ["postgres_verbose", "\"PostgreSQL\"", "DMY, sql"]:
      check namesNonIsoDateStyle(v)
    for v in ["", "ISO", "DMY, ISO", "EUROPEAN", "NonEuro"]:
      check not namesNonIsoDateStyle(v)

  test "splitStartupOptions matches pg_split_opts":
    check splitStartupOptions("  -c a=b\\ c   -d ") == @["-c", "a=b c", "-d"]
    check splitStartupOptions("a\\\\b") == @["a\\b"]
    # A trailing escape is dropped, leaving an empty argument when alone.
    check splitStartupOptions("-c x\\") == @["-c", "x"]
    check splitStartupOptions("-c \\") == @["-c", ""]

  test "optionsTimeZone reads -c switches like the server":
    check optionsTimeZone("-c TimeZone=Asia/Tokyo") == some("Asia/Tokyo")
    check optionsTimeZone("-c work_mem=1MB --timezone=UTC") == some("UTC")
    check optionsTimeZone("-cTIMEZONE=UTC") == some("UTC")
    # The last switch wins, as on the server.
    check optionsTimeZone("-c TimeZone=UTC -c TimeZone=Asia/Tokyo") == some(
      "Asia/Tokyo"
    )
    for o in ["", "-c work_mem=1MB", "-c TimeZone", "-d TimeZone=UTC", "TimeZone=UTC"]:
      check optionsTimeZone(o).isNone

  test "multiple query params":
    let cfg = parseDsn(
      "postgresql://u:p@h:5433/d?sslmode=require&application_name=test&connect_timeout=10"
    )
    check cfg.user == "u"
    check cfg.password == "p"
    check cfg.host == "h"
    check cfg.port == 5433
    check cfg.database == "d"
    check cfg.sslMode == sslRequire
    check cfg.applicationName == "test"
    check cfg.connectTimeout == seconds(10)

  test "IPv6 host":
    let cfg = parseDsn("postgresql://user:pass@[::1]:5433/db")
    check cfg.host == "::1"
    check cfg.port == 5433
    check cfg.user == "user"
    check cfg.database == "db"

  test "IPv6 host default port":
    let cfg = parseDsn("postgresql://[::1]/db")
    check cfg.host == "::1"
    check cfg.port == 5432
    check cfg.database == "db"

  test "error: invalid scheme":
    expect PgError:
      discard parseDsn("mysql://host/db")

  test "error: invalid port":
    expect PgError:
      discard parseDsn("postgresql://host:notaport/db")

  test "error: query item without '=' is rejected, not silently ignored":
    # `?sslmode` must not fall back to the default unnoticed.
    expect PgError:
      discard parseDsn("postgresql://host/db?sslmode")
    expect PgError:
      discard parseDsn("postgresql://host/db?sslmode&connect_timeout=10")
    expect PgError:
      discard parseDsn("postgresql://host/db?application_name")
    expect PgError:
      discard parseDsn("postgresql://host/db?sslmode=")

  test "error: query item with empty key is rejected":
    # `?=value` has a separator but no name; it must not become an
    # empty-named extra parameter unnoticed.
    expect PgError:
      discard parseDsn("postgresql://host/db?=value")
    expect PgError:
      discard parseDsn("postgresql://host/db?=")
    expect PgError:
      discard parseDsn("postgresql://host/db?sslmode=require&=")

  test "trailing '&' in query string is tolerated":
    let cfg = parseDsn("postgresql://host/db?sslmode=require&")
    check cfg.sslMode == sslRequire

  test "query param require_auth tolerates whitespace":
    let cfg = parseDsn("postgresql://host/db?require_auth=scram-sha-256,%20md5")
    check cfg.requireAuth == {amScramSha256, amMd5}
    check parseDsn("postgresql://host/db?require_auth=!none,%20!md5").requireAuth ==
      {amPassword, amScramSha256, amScramSha256Plus}

  test "integer keywords take surrounding spaces and a sign, as libpq does":
    let cfg = parseDsn(
      "host=h connect_timeout=' 5 ' keepalives=' 1' keepalives_idle=+30",
      environment = false,
    )
    check cfg.connectTimeout == seconds(5)
    check cfg.keepAlive
    check cfg.keepAliveIdle == 30
    expect PgConfigError:
      discard parseDsn("host=h keepalives_idle=3000000000", environment = false)
    # This client's own keywords are not bound to a C int.
    check parseDsn("host=h max_message_size=3000000000", environment = false).maxMessageSize ==
      3000000000

  test "password with @ sign":
    let cfg = parseDsn("postgresql://user:p%40ssword@host/db")
    check cfg.password == "p@ssword"

  test "empty password":
    let cfg = parseDsn("postgresql://user:@host/db")
    check cfg.user == "user"
    check cfg.password == ""

  test "user and password with no host":
    let cfg = parseDsn("postgresql://user:pass@/db")
    check cfg.user == "user"
    check cfg.password == "pass"
    check cfg.host == "127.0.0.1"
    check cfg.port == 5432
    check cfg.database == "db"

  test "error: port out of range":
    expect PgError:
      discard parseDsn("postgresql://host:0/db")
    expect PgError:
      discard parseDsn("postgresql://host:65536/db")
    expect PgError:
      discard parseDsn("postgresql://host:-1/db")

  test "keepalives with other params":
    let cfg = parseDsn(
      "postgresql://host/db?keepalives=1&keepalives_idle=30&application_name=test"
    )
    check cfg.keepAlive == true
    check cfg.keepAliveIdle == 30
    check cfg.applicationName == "test"

  test "keepalives=0 with timing params still disables":
    let cfg = parseDsn(
      "postgresql://host/db?keepalives_idle=60&keepalives=0&keepalives_interval=10"
    )
    check cfg.keepAlive == false
    check cfg.keepAliveIdle == 60
    check cfg.keepAliveInterval == 10

  test "partial keepalive timing (idle only)":
    let cfg = parseDsn("postgresql://host/db?keepalives_idle=120")
    check cfg.keepAlive == true
    check cfg.keepAliveIdle == 120
    check cfg.keepAliveInterval == 0
    check cfg.keepAliveCount == 0

  test "keepalive timings at the largest accepted value":
    when defined(linux):
      let cfg = parseDsn(
        "postgresql://host/db?keepalives_idle=32767&keepalives_interval=32767&keepalives_count=127"
      )
      check cfg.keepAliveIdle == 32767
      check cfg.keepAliveInterval == 32767
      check cfg.keepAliveCount == 127
    else:
      let cfg = parseDsn(
        "postgresql://host/db?keepalives_idle=2147483647&keepalives_interval=2147483647&keepalives_count=2147483647"
      )
      check cfg.keepAliveIdle == 2147483647
      check cfg.keepAliveInterval == 2147483647
      check cfg.keepAliveCount == 2147483647

  test "error: keepalive timings past the Linux kernel limits":
    # setsockopt would reject them at connect, as a connection failure.
    when defined(linux):
      expect PgConfigError:
        discard parseDsn("postgresql://host/db?keepalives_idle=32768")
      expect PgConfigError:
        discard parseDsn("postgresql://host/db?keepalives_interval=32768")
      expect PgConfigError:
        discard parseDsn("postgresql://host/db?keepalives_count=128")

  test "error: sslrootcert file not found":
    expect PgError:
      discard parseDsn("postgresql://host/db?sslrootcert=/nonexistent/file.pem")

  test "sslsni is on only for a leading '1', as libpq reads it":
    for (val, on) in [
      ("10", true),
      ("10000000000", true),
      ("2", false),
      ("+1", false),
      ("-1", false),
      ("%201", false),
    ]:
      check parseDsn("postgresql://host/db?sslsni=" & val).sslSni == on

  test "error: sslcert file not found":
    expect PgError:
      discard parseDsn("postgresql://host/db?sslcert=/nonexistent/file.pem")

  test "error: sslkey file not found":
    expect PgError:
      discard parseDsn("postgresql://host/db?sslkey=/nonexistent/file.pem")

  test "multi-host DSN":
    let cfg = parseDsn("postgresql://h1:5432,h2:5433/db")
    check cfg.hosts.len == 2
    check cfg.hosts[0].host == "h1"
    check cfg.hosts[0].port == 5432
    check cfg.hosts[1].host == "h2"
    check cfg.hosts[1].port == 5433
    check cfg.host == "h1"
    check cfg.port == 5432
    check cfg.database == "db"

  test "multi-host with IPv6":
    let cfg = parseDsn("postgresql://[::1]:5432,h2/db")
    check cfg.hosts.len == 2
    check cfg.hosts[0].host == "::1"
    check cfg.hosts[0].port == 5432
    check cfg.hosts[1].host == "h2"
    check cfg.hosts[1].port == 5432
    check cfg.database == "db"

  test "multi-host with userinfo":
    let cfg = parseDsn("postgresql://user:pass@h1,h2/db")
    check cfg.user == "user"
    check cfg.password == "pass"
    check cfg.hosts.len == 2
    check cfg.hosts[0].host == "h1"
    check cfg.hosts[1].host == "h2"
    check cfg.database == "db"

  test "multi-host mixed ports":
    let cfg = parseDsn("postgresql://h1,h2:5433/db")
    check cfg.hosts.len == 2
    check cfg.hosts[0].host == "h1"
    check cfg.hosts[0].port == 5432
    check cfg.hosts[1].host == "h2"
    check cfg.hosts[1].port == 5433

  test "error: empty entry in a URI multi-host list":
    expect PgConfigError:
      discard parseDsn("postgresql://h1,,h3/db")

  test "error: trailing comma in a URI multi-host list":
    expect PgConfigError:
      discard parseDsn("postgresql://h1,h3,/db")

  test "error: empty host query parameter overriding the authority":
    expect PgConfigError:
      discard parseDsn("postgresql://h1/db?host=")

  test "error: empty host with an empty hostaddr element":
    for dsn in [
      "postgresql:///db?host=&hostaddr=10.0.0.1,", "postgresql:///db?host=&hostaddr=,",
      "host='' hostaddr=10.0.0.1,",
    ]:
      expect PgConfigError:
        discard parseDsn(dsn)

  test "error: empty hostaddr element with no host parameter":
    # The mis-templating hazard is the same when only `hostaddr` is spelled
    # out: an unset variable must not leave a localhost failover target.
    for dsn in [
      "postgresql:///db?hostaddr=10.0.0.1,", "postgresql:///db?hostaddr=,10.0.0.1",
      "hostaddr=10.0.0.1,", "hostaddr=,10.0.0.1",
    ]:
      expect PgConfigError:
        discard parseDsn(dsn)

  test "error: an all-empty hostaddr parameter":
    # An unset `hostaddr=$VAR` names no target, and defaulting it to
    # localhost would hand the credentials to whatever listens there — the
    # same hazard `host=` is rejected for. Intentionally stricter than libpq.
    for dsn in ["postgresql:///db?hostaddr=", "dbname=db hostaddr=", "hostaddr=''"]:
      expect PgConfigError:
        discard parseDsn(dsn)

  test "empty host paired with a hostaddr stays valid":
    let cfg = parseDsn("postgresql:///db?host=&hostaddr=10.0.0.1")
    check cfg.hosts == @[HostEntry(host: "", hostaddr: "10.0.0.1", port: 5432)]

  test "error: empty entry in a host query parameter list":
    expect PgConfigError:
      discard parseDsn("postgresql:///db?host=h1,,h3")

  test "error: authority with a port but no host":
    expect PgConfigError:
      discard parseDsn("postgresql://:5433/db")

  test "host/hostaddr count mismatch is reported as a count mismatch":
    # The empty element is a symptom here; the message must name both counts.
    var msg = ""
    try:
      discard parseDsn("postgresql:///db?host=h1,&hostaddr=10.0.0.1")
    except PgConfigError as e:
      msg = e.msg
    check msg.contains("Could not match")

  test "empty host entry backed by a hostaddr stays valid":
    let cfg = parseDsn("postgresql:///db?host=h1,&hostaddr=10.0.0.1,10.0.0.2")
    check cfg.hosts.len == 2
    check cfg.hosts[1].host == ""
    check cfg.hosts[1].hostaddr == "10.0.0.2"

  test "omitted host still defaults":
    let cfg = parseDsn("postgresql:///db?port=5433")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "127.0.0.1"
    check cfg.hosts[0].port == 5433

  test "host and port as query parameters (libpq documented form)":
    let cfg = parseDsn("postgresql:///mydb?host=localhost&port=5433")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "localhost"
    check cfg.hosts[0].port == 5433
    check cfg.host == "localhost"
    check cfg.port == 5433
    check cfg.database == "mydb"

  test "multi-host via query parameters":
    let cfg = parseDsn("postgresql:///db?host=h1,h2&port=5433,5434")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5434)

  test "query parameter host overrides authority host (last wins)":
    let cfg = parseDsn("postgresql://ignored:9999/db?host=real&port=5433")
    check cfg.hosts.len == 1
    check cfg.hosts[0] == HostEntry(host: "real", port: 5433)

  test "query parameter port applies to all authority hosts":
    let cfg = parseDsn("postgresql://h1,h2/db?port=5433")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5433)

  test "error: URI port count mismatch via query parameters":
    expect PgError:
      discard parseDsn("postgresql:///db?host=h1,h2,h3&port=5433,5434")

  test "hostaddr query parameter kept separate from authority host":
    let cfg = parseDsn("postgresql://db.example.com/db?hostaddr=10.0.0.1")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "db.example.com"
    check cfg.hosts[0].hostaddr == "10.0.0.1"
    check cfg.hosts[0].dialAddr == "10.0.0.1"
    check cfg.host == "db.example.com"
    check cfg.hostaddr == "10.0.0.1"

  test "error: host names and hostaddr values count mismatch (URI)":
    expect PgError:
      discard parseDsn("postgresql://h1,h2/db?hostaddr=10.0.0.1")

  test "error: unexpected character after IPv6 bracket":
    expect PgError:
      discard parseDsn("postgresql://[::1]junk:5433/db")

  test "error: unbracketed IPv6 literal in DSN":
    # `::1` must be bracketed; without brackets rfind(':') would otherwise
    # silently mis-split it into host=":" port="1".
    expect PgError:
      discard parseDsn("postgresql://user:pass@::1/db")

  test "error: unbracketed IPv6 literal with trailing port in DSN":
    expect PgError:
      discard parseDsn("postgresql://user:pass@2001:db8::1:5432/db")

  test "error: empty IPv6 brackets do not default to localhost":
    # ``[]`` must not fall through buildHosts empty-host → 127.0.0.1.
    var raised = false
    try:
      discard parseDsn("postgresql://[]/db")
    except PgConfigError as e:
      raised = true
      check "Empty IPv6" in e.msg or "IPv6" in e.msg
    check raised

  test "error: empty IPv6 brackets with port":
    expect PgConfigError:
      discard parseDsn("postgresql://[]:5432/db")

  test "target_session_attrs all values":
    check parseDsn("postgresql://h/db?target_session_attrs=any").targetSessionAttrs ==
      tsaAny
    check parseDsn("postgresql://h/db?target_session_attrs=read-write").targetSessionAttrs ==
      tsaReadWrite
    check parseDsn("postgresql://h/db?target_session_attrs=read-only").targetSessionAttrs ==
      tsaReadOnly
    check parseDsn("postgresql://h/db?target_session_attrs=primary").targetSessionAttrs ==
      tsaPrimary
    check parseDsn("postgresql://h/db?target_session_attrs=standby").targetSessionAttrs ==
      tsaStandby
    check parseDsn("postgresql://h/db?target_session_attrs=prefer-standby").targetSessionAttrs ==
      tsaPreferStandby

  test "error: invalid target_session_attrs":
    expect PgError:
      discard parseDsn("postgresql://h/db?target_session_attrs=bogus")

  test "load_balance_hosts all values":
    check parseDsn("postgresql://h/db?load_balance_hosts=disable").loadBalanceHosts ==
      lbhDisable
    check parseDsn("postgresql://h/db?load_balance_hosts=random").loadBalanceHosts ==
      lbhRandom

  test "load_balance_hosts defaults to disable":
    check parseDsn("postgresql://h1,h2/db").loadBalanceHosts == lbhDisable

  test "load_balance_hosts keyword=value form":
    check parseDsn("host=h1,h2 load_balance_hosts=random").loadBalanceHosts == lbhRandom

  test "error: invalid load_balance_hosts":
    expect PgError:
      discard parseDsn("postgresql://h/db?load_balance_hosts=bogus")

  test "orderedHosts: lbhDisable preserves configured order":
    let cfg = parseDsn("postgresql://h1,h2,h3/db?load_balance_hosts=disable")
    check cfg.orderedHosts() == cfg.getHosts()

  test "orderedHosts: lbhRandom is a permutation and reorders":
    let cfg = parseDsn("postgresql://h1,h2,h3,h4,h5/db?load_balance_hosts=random")
    let base = cfg.getHosts()
    var sawReorder = false
    for _ in 0 ..< 100:
      let o = cfg.orderedHosts()
      check o.len == base.len
      for h in base: # same multiset of hosts, just reordered
        check h in o
      if o != base:
        sawReorder = true
    check sawReorder

  test "orderedHosts: single host is never shuffled under lbhRandom":
    let cfg = parseDsn("postgresql://only/db?load_balance_hosts=random")
    check cfg.orderedHosts() == cfg.getHosts()

  test "orderedHosts: exactly two hosts are eligible for shuffling":
    # Boundary of the `result.len > 1` guard: two hosts (the smallest pool that
    # can be balanced) must be reorderable, so a `> 2` off-by-one regression
    # that silently disabled load balancing for 2-host pools would be caught.
    let cfg = parseDsn("postgresql://h1,h2/db?load_balance_hosts=random")
    let base = cfg.getHosts()
    var sawReorder = false
    for _ in 0 ..< 100:
      let o = cfg.orderedHosts()
      check o.len == 2
      for h in base:
        check h in o
      if o != base:
        sawReorder = true
    check sawReorder

  test "orderedHosts: lbhRandom is independent of the global RNG seed":
    # The shuffle must come from a local RNG seeded by the OS entropy source,
    # not std/random's global RNG. Pinning the global RNG to the same seed
    # before every call must NOT make the order reproducible: a buggy
    # implementation that shuffled via the global RNG would return an identical
    # order each time the global seed was reset to the same value.
    let cfg = parseDsn("postgresql://h1,h2,h3,h4,h5/db?load_balance_hosts=random")
    let base = cfg.getHosts()
    randomize(123456789)
    let first = cfg.orderedHosts()
    var sawDifferent = false
    for _ in 0 ..< 50:
      randomize(123456789) # reset the global RNG to an identical state each time
      let o = cfg.orderedHosts()
      check o.len == base.len
      for h in base:
        check h in o
      if o != first:
        sawDifferent = true
    # With a global-RNG implementation every `o` would equal `first`;
    # independence means we still observe variation despite the fixed seed.
    check sawDifferent
    randomize() # restore a non-deterministic global RNG (avoid cross-test leak)

  # The invariant that connect() shuffles once and reuses that single order for
  # both the connect-start trace and every host attempt (including both
  # prefer-standby passes) is covered end-to-end in tests/test_tracing.nim.

  test "single host backward compat - hosts has one entry":
    let cfg = parseDsn("postgresql://myhost:5433/db")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "myhost"
    check cfg.hosts[0].port == 5433
    check cfg.host == "myhost"
    check cfg.port == 5433

  test "getHosts with populated hosts":
    let cfg = parseDsn("postgresql://h1,h2:5433/db")
    let hosts = cfg.getHosts()
    check hosts.len == 2
    check hosts[0].host == "h1"
    check hosts[1].host == "h2"
    check hosts[1].port == 5433

  test "getHosts with empty hosts falls back to host/port":
    var cfg = ConnConfig(host: "myhost", port: 9999)
    let hosts = cfg.getHosts()
    check hosts.len == 1
    check hosts[0].host == "myhost"
    check hosts[0].port == 9999

  test "getHosts with zero port defaults to 5432":
    var cfg = ConnConfig(host: "myhost", port: 0)
    let hosts = cfg.getHosts()
    check hosts[0].port == 5432

  test "getHosts drops a 127.0.0.1 host once a hostaddr is assigned":
    let want = @[HostEntry(host: "", hostaddr: "10.0.0.1", port: 5432)]
    var scalar = initConnConfig()
    scalar.hostaddr = "10.0.0.1"
    check scalar.getHosts() == want
    var listed = parseDsn("dbname=db")
    listed.hosts[0].hostaddr = "10.0.0.1"
    check listed.getHosts() == want
    let named = ConnConfig(host: "db.example.com", hostaddr: "10.0.0.1", port: 5432)
    check named.getHosts()[0].host == "db.example.com"

  test "multi-host with target_session_attrs":
    let cfg = parseDsn("postgresql://h1,h2,h3/db?target_session_attrs=read-write")
    check cfg.hosts.len == 3
    check cfg.targetSessionAttrs == tsaReadWrite

  test "three hosts":
    let cfg = parseDsn("postgresql://h1:5432,h2:5433,h3/db")
    check cfg.hosts.len == 3
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5432)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5433)
    check cfg.hosts[2] == HostEntry(host: "h3", port: 5432)

  test "sslcert/sslkey loaded from valid files":
    let certPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    let dsn =
      "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" & keyPath
    let cfg = parseDsn(dsn)
    check cfg.sslCert == dummyPem
    check cfg.sslKey == dummyPem

  test "sslpassword is kept, not sent to the server":
    for dsn in ["host=h sslpassword='a b%'", "postgresql://h/db?sslpassword=a%20b%25"]:
      let cfg = parseDsn(dsn)
      check cfg.sslPassword == "a b%"
      check cfg.extraParams.len == 0
    check initConnConfig(sslPassword = "x").sslPassword == "x"

  test "error: empty sslcert PEM file rejected":
    let certPath = writePemFile("")
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    var raised = false
    try:
      discard parseDsn(
        "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" & keyPath
      )
    except PgConfigError as e:
      raised = true
      check "file is empty" in e.msg
    check raised

  test "error: empty sslkey PEM file rejected":
    let certPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile("")
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    var raised = false
    try:
      discard parseDsn(
        "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" & keyPath
      )
    except PgConfigError as e:
      raised = true
      check "file is empty" in e.msg
    check raised

  test "error: oversized sslcert PEM file rejected":
    # Cap is 4 MiB; write just over the limit without holding it all in a Nim string
    # twice longer than needed for the assert.
    const overLimit = 4 * 1024 * 1024 + 1
    let certPath = writePemFile(newString(overLimit))
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    var raised = false
    try:
      discard parseDsn(
        "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" & keyPath
      )
    except PgConfigError as e:
      raised = true
      check "size limit" in e.msg
    check raised

  test "error: raw zero byte in a certificate path is rejected before the read":
    # `readPemFileParam` opens the path as a C string: without the guard the NUL
    # would be cut there and the config would hold a *different* file's PEM.
    let caPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(caPath)
      removeFile(keyPath)
    # A keyword value needs quotes for whitespace and doubled backslashes (a
    # Windows path would otherwise be read as escapes); the URI query keeps both
    # raw. Either way the NUL is what the parser must reject.
    let caEsc = caPath.replace("\\", "\\\\")
    let keyEsc = keyPath.replace("\\", "\\\\")
    for dsn in [
      "postgresql://host/db?sslrootcert=" & caPath & "\0.bak",
      "sslrootcert='" & caEsc & "\0.bak'",
      "sslrootcert='" & caEsc & "\0.bak' sslcert='" & caEsc & "' sslkey='" & keyEsc & "'",
      "sslrootcert='" & caEsc & "' sslcert='" & caEsc & "' sslkey='" & keyEsc & "\0.bak'",
    ]:
      var msg = ""
      try:
        discard parseDsn(dsn)
      except PgConfigError as e:
        msg = e.msg
      check "Forbidden zero byte" in msg

  test "a small PEM file does not retain a cap-sized buffer":
    # `setLen` shrinks the length but not the payload, so reading into a
    # cap-sized buffer would keep 4 MiB resident per file for the lifetime of
    # the config.
    let certPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    let dsn =
      "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" & keyPath
    const copies = 8
    var configs: seq[ConnConfig]
    GC_fullCollect()
    let before = getOccupiedMem()
    for _ in 0 ..< copies:
      configs.add parseDsn(dsn)
    check configs.len == copies
    for cfg in configs:
      check cfg.sslCert == dummyPem
      check cfg.sslKey == dummyPem
    # A retained cap-sized buffer costs 2 * copies * 4 MiB; the slack keeps the
    # bound clear of GC/allocator noise, which varies with --mm.
    GC_fullCollect()
    check getOccupiedMem() - before < 4 * 1024 * 1024

  when defined(linux):
    test "a file reporting st_size == 0 is still read in full":
      # procfs/sysfs stream their content; the size hint must only seed the
      # buffer, not bound the read.
      const streamed = "/proc/self/status"
      if fileExists(streamed):
        let cfg =
          parseDsn("postgresql://host/db?sslmode=verify-ca&sslrootcert=" & streamed)
        check cfg.sslRootCert.len > 0
        check "Name:" in cfg.sslRootCert

  test "error: sslcert with sslmode=disable rejected":
    let certPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    expect PgError:
      discard parseDsn(
        "postgresql://host/db?sslmode=disable&sslcert=" & certPath & "&sslkey=" & keyPath
      )

  test "error: sslcert with sslmode=allow rejected":
    let certPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    expect PgError:
      discard parseDsn(
        "postgresql://host/db?sslmode=allow&sslcert=" & certPath & "&sslkey=" & keyPath
      )

  test "the sslmode rejection names the libpq spelling, not the enum identifier":
    # `$sslDisable` is "sslDisable", which is not a value anyone can write in a
    # connection string: the message has to name something the user can act on.
    let certPath = writePemFile(dummyPem)
    let keyPath = writeKeyFile(dummyPem)
    defer:
      removeFile(certPath)
      removeFile(keyPath)
    for mode in ["disable", "allow"]:
      try:
        discard parseDsn(
          "postgresql://host/db?sslmode=" & mode & "&sslcert=" & certPath & "&sslkey=" &
            keyPath
        )
        check false
      except PgError as e:
        check "(got " & mode & ")" in e.msg
        check "ssl" & mode.capitalizeAscii notin e.msg

  when defined(posix):
    test "error: sslkey with group-readable permissions rejected":
      let certPath = writePemFile(dummyPem)
      let keyPath = writeKeyFile(dummyPem, 0o640)
      defer:
        removeFile(certPath)
        removeFile(keyPath)
      expect PgError:
        discard parseDsn(
          "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" &
            keyPath
        )

    test "error: sslkey with world-readable permissions rejected":
      let certPath = writePemFile(dummyPem)
      let keyPath = writeKeyFile(dummyPem, 0o604)
      defer:
        removeFile(certPath)
        removeFile(keyPath)
      expect PgError:
        discard parseDsn(
          "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" &
            keyPath
        )

    test "error: sslkey/sslcert FIFO rejected without blocking":
      # Regression: readPrivateKeyFile / readPemFileParam used to `open()` the
      # path before stat-checking, so a FIFO with no writer would block parseDsn
      # indefinitely. Now we open with O_NONBLOCK and fstat-verify S_ISREG.
      let certPath = writePemFile(dummyPem)
      let fifoPath = getTempDir() / "pg_test_sslkey_fifo_" & $rand(1_000_000_000)
      discard unlink(fifoPath.cstring)
      doAssert mkfifo(fifoPath.cstring, 0o600.Mode) == 0
      defer:
        removeFile(certPath)
        discard unlink(fifoPath.cstring)
      expect PgError:
        discard parseDsn(
          "postgresql://host/db?sslmode=require&sslcert=" & certPath & "&sslkey=" &
            fifoPath
        )
      expect PgError:
        discard parseDsn(
          "postgresql://host/db?sslmode=require&sslcert=" & fifoPath & "&sslkey=" &
            certPath
        )

  test "error: PEM path that is not a regular file is rejected":
    # Windows `fopen` refuses a directory before the handle check, so use a
    # character device there instead.
    when defined(windows):
      let path = "NUL"
    else:
      let path = createTempDir("pg_test_pem_dir_", "")
      defer:
        removeDir(path)
    for label in ["sslrootcert", "sslcert", "sslkey"]:
      var msg = ""
      try:
        discard readPemFileParam(path, label)
      except PgConfigError as e:
        msg = e.msg
      check label & " file is not a regular file, refusing to use: " & path == msg

suite "parseDsn keyword=value":
  test "full connection string":
    let cfg = parseDsn("host=dbhost port=5433 dbname=mydb user=myuser password=mypass")
    check cfg.host == "dbhost"
    check cfg.port == 5433
    check cfg.database == "mydb"
    check cfg.user == "myuser"
    check cfg.password == "mypass"

  test "minimal - host only":
    let cfg = parseDsn("host=localhost", environment = false)
    check cfg.host == "localhost"
    check cfg.port == 5432
    check cfg.user == ""
    check cfg.database == ""

  test "empty string defaults":
    let cfg = parseDsn("")
    check cfg.host == "127.0.0.1"
    check cfg.port == 5432

  test "error: raw zero byte in keyword startup values":
    for dsn in [
      "user=us\0er host=dbhost", "dbname=db\0name host=dbhost",
      "application_name=a\0b host=dbhost", "host=dbhost opt\0key=value",
      "host=dbhost options='-c x=1\0'",
    ]:
      var msg = ""
      try:
        discard parseDsn(dsn)
      except PgConfigError as e:
        msg = e.msg
      check "Forbidden zero byte" in msg

  test "error: initConnConfig rejects a raw zero byte in a startup value":
    # The same guard mirrors into validateConnConfig for hand-built configs.
    var msg = ""
    try:
      discard initConnConfig(host = "dbhost", user = "us\0er")
    except PgConfigError as e:
      msg = e.msg
    check "Forbidden zero byte in user" in msg
    msg = ""
    try:
      discard initConnConfig(host = "dbhost", extraParams = @[("a\0b", "c")])
    except PgConfigError as e:
      msg = e.msg
    check "Forbidden zero byte in extra parameter name" in msg
    msg = ""
    try:
      discard initConnConfig(host = "/run/pg", requirePeer = "postgres\0")
    except PgConfigError as e:
      msg = e.msg
    check "Forbidden zero byte in requirepeer" in msg

  test "error: raw zero byte in keyword connect-target values":
    # A host list's second element is reached through the per-entry check.
    for dsn in ["host=ho\0st", "hostaddr=1.2.3.4\0x", "host=h1,ho\0st2"]:
      var msg = ""
      try:
        discard parseDsn(dsn)
      except PgConfigError as e:
        msg = e.msg
      check "Forbidden zero byte" in msg

  test "error: initConnConfig rejects a raw zero byte in a dial target or path":
    # No file is opened for a hand-built config, so the NUL is what rejects the
    # certificate path; the index names which host entry is at fault.
    for (build, want) in [
      (
        proc(): ConnConfig =
          initConnConfig(host = "ho\0st"),
        "Forbidden zero byte in host",
      ),
      (
        proc(): ConnConfig =
          initConnConfig(
            host = "h1",
            hosts = @[
              HostEntry(host: "h1", port: 5432),
              HostEntry(host: "h2", hostaddr: "1.2.3.4\0x", port: 5432),
            ],
          ),
        "Forbidden zero byte in hostaddr #1",
      ),
      (
        proc(): ConnConfig =
          initConnConfig(host = "h1", sslRootCert = "/etc/x\0.pem"),
        "Forbidden zero byte in sslrootcert",
      ),
    ]:
      var msg = ""
      try:
        discard build()
      except PgConfigError as e:
        msg = e.msg
      check want in msg

  test "single-quoted value with spaces":
    let cfg = parseDsn("application_name='my app'")
    check cfg.applicationName == "my app"

  test "single-quoted value with escaped quote":
    let cfg = parseDsn(r"password='it\'s secret'")
    check cfg.password == "it's secret"

  test "single-quoted value with escaped backslash":
    let cfg = parseDsn(r"password='back\\slash'")
    check cfg.password == "back\\slash"

  test "backslash takes the next character literally (libpq parity)":
    # libpq only documents \' and \\, but its parser accepts a backslash
    # before any character and keeps that character as-is.
    check parseDsn(r"password='a\nb'").password == "anb"

  test "unquoted value backslash escapes (libpq parity)":
    let cfg = parseDsn(r"password=a\'b host=foo\ bar")
    check cfg.password == "a'b"
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "foo bar"

  test "trailing lone backslash in unquoted value is dropped (libpq parity)":
    check parseDsn(r"host=h password=secret\").password == "secret"

  test "hostaddr keyword":
    let cfg = parseDsn("hostaddr=192.168.1.1 dbname=test")
    # No host name given: entry host stays empty (no name to verify SSL
    # against), the scalar falls back to hostaddr like libpq's PQhost().
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == ""
    check cfg.hosts[0].hostaddr == "192.168.1.1"
    check cfg.hosts[0].dialAddr == "192.168.1.1"
    check cfg.hosts[0].displayHost == "192.168.1.1"
    check cfg.host == "192.168.1.1"
    check cfg.hostaddr == "192.168.1.1"
    check cfg.database == "test"

  test "host and hostaddr kept separate":
    let cfg = parseDsn("host=db.example.com hostaddr=10.0.0.1")
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "db.example.com"
    check cfg.hosts[0].hostaddr == "10.0.0.1"
    check cfg.hosts[0].dialAddr == "10.0.0.1"
    check cfg.host == "db.example.com"
    check cfg.hostaddr == "10.0.0.1"

  test "single host populates hosts":
    let cfg = parseDsn("host=myhost port=5433")
    check cfg.hosts.len == 1
    check cfg.hosts[0] == HostEntry(host: "myhost", port: 5433)

  test "multi-host comma-separated":
    let cfg = parseDsn("host=h1,h2 dbname=test")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5432)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5432)
    check cfg.host == "h1"
    check cfg.port == 5432

  test "multi-host with single port applies to all":
    let cfg = parseDsn("host=h1,h2 port=5433")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5433)

  test "multi-host with matching port list":
    let cfg = parseDsn("host=h1,h2 port=5433,5434")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5434)

  test "multi-host port order independent":
    let cfg = parseDsn("port=5433,5434 host=h1,h2")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5434)

  test "error: multi-host empty entry":
    expect PgConfigError:
      discard parseDsn("host=h1,,h3 port=5433,,5435")

  test "error: empty host keyword":
    expect PgConfigError:
      discard parseDsn("dbname=db host=''")

  test "empty port entry still selects the default port":
    let cfg = parseDsn("host=h1,h2,h3 port=5433,,5435")
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5432)

  test "multi-host hostaddr comma-separated":
    let cfg = parseDsn("hostaddr=10.0.0.1,10.0.0.2")
    check cfg.hosts.len == 2
    check cfg.hosts[0].hostaddr == "10.0.0.1"
    check cfg.hosts[1].hostaddr == "10.0.0.2"
    check cfg.hosts[0].dialAddr == "10.0.0.1"
    check cfg.hosts[1].dialAddr == "10.0.0.2"

  test "multi-host with matching hostaddr list":
    let cfg = parseDsn("host=h1,h2 hostaddr=10.0.0.1,10.0.0.2 port=5433")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", hostaddr: "10.0.0.1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", hostaddr: "10.0.0.2", port: 5433)

  test "error: host names and hostaddr values count mismatch":
    expect PgError:
      discard parseDsn("host=h1,h2 hostaddr=10.0.0.1")

  test "error: slash hostaddr is rejected (use host for Unix sockets)":
    # `hostaddr` is a numeric IP (libpq forces TCP/IP whenever it is
    # non-empty). A '/' value would otherwise select AF_UNIX via `dialAddr`
    # and skip TLS entirely.
    for dsn in [
      "host=db.example.com hostaddr=/var/run/postgresql",
      "postgresql://db.example.com/db?hostaddr=/var/run/postgresql",
    ]:
      var caught = false
      try:
        discard parseDsn(dsn)
      except PgConfigError:
        caught = true
      check caught
    # Unix sockets stay available via `host`.
    let cfg = parseDsn("host=/var/run/postgresql dbname=test")
    check cfg.hosts[0].host == "/var/run/postgresql"
    check cfg.hosts[0].hostaddr == ""

  test "error: port count mismatch with hosts":
    expect PgError:
      discard parseDsn("host=h1,h2,h3 port=5433,5434")

  test "error: multiple ports with single host":
    expect PgError:
      discard parseDsn("host=h1 port=5433,5434")

  test "error: multiple ports without host":
    expect PgError:
      discard parseDsn("port=5433,5434")

  test "error: invalid port inside port list":
    expect PgError:
      discard parseDsn("host=h1,h2 port=5433,bogus")

  test "unknown params go to extraParams":
    let cfg = parseDsn("host=h search_path=public options='-c log'")
    check cfg.extraParams.len == 2
    check cfg.extraParams[0] == ("search_path", "public")
    check cfg.extraParams[1] == ("options", "-c log")

  test "spaces around equals sign":
    let cfg = parseDsn("host = localhost port = 5433 dbname = test")
    check cfg.host == "localhost"
    check cfg.port == 5433
    check cfg.database == "test"

  test "extra whitespace between pairs":
    let cfg = parseDsn("  host=localhost   port=5432   dbname=test  ")
    check cfg.host == "localhost"
    check cfg.port == 5432
    check cfg.database == "test"

  test "port with surrounding whitespace (libpq strtol parity)":
    check parseDsn("host=h port=' 5433 '").port == 5433

  test "port with explicit plus sign (libpq strtol parity)":
    check parseDsn("host=h port=+5433").port == 5433

  test "error: digit-group underscore in port (libpq rejects)":
    expect PgError:
      discard parseDsn("host=h port=5_433")

  test "error: digit-group underscore in non-port integers":
    for dsn in [
      "host=h connect_timeout=1_0", "host=h sslsni=1_0", "host=h keepalives=1_0",
      "host=h keepalives_idle=1_0", "host=h keepalives_interval=1_0",
      "host=h keepalives_count=1_0", "host=h max_message_size=1_0",
      "host=h max_scram_iterations=1_0",
    ]:
      expect PgError:
        discard parseDsn(dsn)

  test "error: invalid port":
    expect PgError:
      discard parseDsn("host=h port=notaport")

  test "error: port out of range":
    expect PgError:
      discard parseDsn("host=h port=0")
    expect PgError:
      discard parseDsn("host=h port=65536")
    # Past a C int too, it is still a range fault, not a malformed port.
    try:
      discard parseDsn("host=h port=99999999999")
      check false
    except PgConfigError as e:
      check e.msg.startsWith("Port out of range")

  test "initConnConfig takes and validates tcpUserTimeout":
    check initConnConfig(tcpUserTimeout = 5000).tcpUserTimeout == 5000
    expect PgConfigError:
      discard initConnConfig(tcpUserTimeout = -1)

  test "tcpUserTimeout out of range fails validation, not the dial":
    for v in [-1, int(high(int32)) + 1]:
      var cfg = parseDsn("host=h", environment = false)
      cfg.tcpUserTimeout = v
      expect PgConfigError:
        validateConnConfig(cfg)

  test "error: unterminated quoted value":
    expect PgError:
      discard parseDsn("host=h password='unterminated")

  test "error: empty key":
    expect PgError:
      discard parseDsn("=value")

proc dsnForms(param: string): array[2, string] =
  ## `param`, one `key=value` with nothing to quote or percent-encode, as a URI
  ## query parameter and as a keyword=value pair.
  ["postgresql://host/db?" & param, "host=host dbname=db " & param]

suite "parseDsn parameter values in both syntaxes":
  # Both syntaxes hand each value to `applyParam`. Spellings only one syntax
  # has (percent-encoding, quoting, an authority port) stay in its own suite.
  test "unset parameters take the libpq defaults":
    for dsn in ["postgresql://host/db", "host=host dbname=db"]:
      checkpoint dsn
      let cfg = parseDsn(dsn, environment = false)
      check cfg.sslMode == sslPrefer
      check cfg.sslSni
      check cfg.channelBinding == cbPrefer
      check cfg.sslNegotiation == sslnPostgres
      check cfg.requireAuth == {}
      check cfg.keepAlive
      check cfg.keepAliveIdle == 0
      check cfg.keepAliveInterval == 0
      check cfg.keepAliveCount == 0
      check cfg.maxMessageSize == 0
      check cfg.maxScramIterations == 0

  test "each value reaches its setting":
    template accepts(param: string, field, expected: untyped) =
      for dsn in dsnForms(param):
        checkpoint dsn
        check parseDsn(dsn, environment = false).field == expected

    for (val, mode) in [
      ("disable", sslDisable),
      ("allow", sslAllow),
      ("prefer", sslPrefer),
      ("require", sslRequire),
      ("verify-ca", sslVerifyCa),
      ("verify-full", sslVerifyFull),
    ]:
      accepts("sslmode=" & val, sslMode, mode)
    accepts("sslsni=0", sslSni, false)
    accepts("sslsni=1", sslSni, true)
    for (val, cb) in [
      ("disable", cbDisable), ("prefer", cbPrefer), ("require", cbRequire)
    ]:
      accepts("channel_binding=" & val, channelBinding, cb)
    accepts("sslnegotiation=postgres", sslNegotiation, sslnPostgres)
    accepts("sslnegotiation=direct", sslNegotiation, sslnDirect)
    for (val, auth) in [
      ("none", amNone),
      ("password", amPassword),
      ("md5", amMd5),
      ("scram-sha-256", amScramSha256),
      ("scram-sha-256-plus", amScramSha256Plus),
    ]:
      accepts("require_auth=" & val, requireAuth, {auth})
    accepts(
      "require_auth=scram-sha-256,scram-sha-256-plus",
      requireAuth,
      {amScramSha256, amScramSha256Plus},
    )
    const anyAuth = {low(AuthMethod) .. high(AuthMethod)}
    for (val, allowed) in [
      ("!password", anyAuth - {amPassword}),
      ("!password,!md5", {amNone, amScramSha256, amScramSha256Plus}),
      ("!none", anyAuth - {amNone}),
      # Takes SCRAM-SHA-256-PLUS with it, as allowing it does.
      ("!scram-sha-256", {amNone, amPassword, amMd5}),
      ("!scram-sha-256,!scram-sha-256-plus", {amNone, amPassword, amMd5}),
      ("!scram-sha-256-plus,!scram-sha-256", {amNone, amPassword, amMd5}),
      # Never answered by this client, so nothing to take away: allow any.
      ("!gss", {}),
      ("!gss,!sspi,!oauth", {}),
      ("!gss,!md5", anyAuth - {amMd5}),
    ]:
      accepts("require_auth=" & val, requireAuth, allowed)
    accepts("connect_timeout=30", connectTimeout, seconds(30))
    # libpq waits indefinitely for zero or less, and bounds it to a C int.
    accepts("connect_timeout=0", connectTimeout, ZeroDuration)
    accepts("connect_timeout=-5", connectTimeout, ZeroDuration)
    accepts("connect_timeout=2147483647", connectTimeout, seconds(2147483647))
    accepts("keepalives=0", keepAlive, false)
    # Any nonzero value turns keepalives on, as in libpq.
    for val in ["1", "2", "-1", "999"]:
      accepts("keepalives=" & val, keepAlive, true)
    accepts("keepalives_idle=60", keepAliveIdle, 60)
    accepts("keepalives_interval=10", keepAliveInterval, 10)
    accepts("keepalives_count=5", keepAliveCount, 5)
    accepts("max_message_size=1048576", maxMessageSize, 1048576)
    accepts("max_scram_iterations=1000000", maxScramIterations, 1000000)

  test "malformed and out-of-range values are config faults":
    for param in [
      "sslmode=bogus",
      "sslsni=bogus",
      "channel_binding=bogus",
      "sslnegotiation=bogus",
      "require_auth=sha1",
      "require_auth=md5,,password",
      "require_auth=!",
      "require_auth=!sha1",
      "require_auth=!!md5",
      "require_auth=gss",
      # An empty set would allow any method.
      "require_auth=!none,!password,!md5,!scram-sha-256",
      "require_auth=!none,!password,!md5,!scram-sha-256,!scram-sha-256-plus",
      "require_auth=!scram-sha-256-plus",
      "connect_timeout=abc",
      "connect_timeout=2147483648",
      "connect_timeout=99999999999999999999",
      "keepalives=abc",
      "keepalives_idle=abc",
      "keepalives_interval=abc",
      "keepalives_count=abc",
      "keepalives_idle=-1",
      "keepalives_interval=-1",
      "keepalives_count=-1",
      "keepalives_idle=2147483648",
      "keepalives_interval=2147483648",
      "keepalives_count=2147483648",
      "max_message_size=abc",
      "max_message_size=-1",
      "max_scram_iterations=abc",
      "max_scram_iterations=-1",
    ]:
      for dsn in dsnForms(param):
        checkpoint dsn
        expect PgConfigError:
          discard parseDsn(dsn, environment = false)

suite "initConnConfig numeric and hostaddr validation":
  # Mirrors DSN guards so initConnConfig cannot bypass them.
  test "port 0 is rejected":
    expect PgConfigError:
      discard initConnConfig(port = 0)

  test "port above 65535 is rejected":
    expect PgConfigError:
      discard initConnConfig(port = 65536)

  test "hosts entry port out of range is rejected":
    expect PgConfigError:
      discard initConnConfig(
        hosts = @[HostEntry(host: "a", port: 0), HostEntry(host: "b", port: 5432)]
      )

  test "slash hostaddr is rejected":
    expect PgConfigError:
      discard initConnConfig(hostaddr = "/tmp")

  test "slash hostaddr on hosts entry is rejected":
    expect PgConfigError:
      discard initConnConfig(
        hosts = @[HostEntry(host: "db", hostaddr: "/var/run/postgresql", port: 5432)]
      )

  test "negative keepAliveIdle is rejected":
    expect PgConfigError:
      discard initConnConfig(keepAliveIdle = -1)

  test "keepAliveIdle exceeding cint is rejected":
    when sizeof(cint) < sizeof(int):
      expect PgConfigError:
        discard initConnConfig(keepAliveIdle = int(high(cint)) + 1)

  test "negative keepAliveInterval is rejected":
    expect PgConfigError:
      discard initConnConfig(keepAliveInterval = -1)

  test "keepAliveInterval exceeding cint is rejected":
    when sizeof(cint) < sizeof(int):
      expect PgConfigError:
        discard initConnConfig(keepAliveInterval = int(high(cint)) + 1)

  test "negative keepAliveCount is rejected":
    expect PgConfigError:
      discard initConnConfig(keepAliveCount = -1)

  test "keepAliveCount exceeding cint is rejected":
    when sizeof(cint) < sizeof(int):
      expect PgConfigError:
        discard initConnConfig(keepAliveCount = int(high(cint)) + 1)

  test "keepalive timings past the Linux kernel limits are rejected":
    when defined(linux):
      expect PgConfigError:
        discard initConnConfig(keepAliveIdle = 32768)
      expect PgConfigError:
        discard initConnConfig(keepAliveInterval = 32768)
      expect PgConfigError:
        discard initConnConfig(keepAliveCount = 128)
      let cfg = initConnConfig(
        keepAliveIdle = 32767, keepAliveInterval = 32767, keepAliveCount = 127
      )
      check cfg.keepAliveIdle == 32767
      check cfg.keepAliveCount == 127

  test "negative maxMessageSize is rejected":
    expect PgConfigError:
      discard initConnConfig(maxMessageSize = -1)

  test "negative maxScramIterations is rejected":
    expect PgConfigError:
      discard initConnConfig(maxScramIterations = -1)

  test "negative connectTimeout normalizes to ZeroDuration":
    let cfg = initConnConfig(connectTimeout = seconds(-5))
    check cfg.connectTimeout == ZeroDuration

  test "valid boundary port 1 and 65535 are accepted":
    check initConnConfig(port = 1).port == 1
    check initConnConfig(port = 65535).port == 65535

  test "hosts syncs scalar host/port from hosts[0]":
    let cfg = initConnConfig(
      host = "scalar-ignored",
      port = 1111,
      hosts = @[HostEntry(host: "hosts-b", port: 2222)],
    )
    check cfg.host == "hosts-b"
    check cfg.port == 2222
    check cfg.hosts.len == 1
    check cfg.hosts[0].host == "hosts-b"
    check getHosts(cfg)[0].host == "hosts-b"
    check getHosts(cfg)[0].port == 2222

  test "explicitly empty host is rejected, not defaulted to localhost":
    # An unset template variable must fail loudly instead of sending the
    # credentials to whatever listens on localhost.
    expect PgConfigError:
      discard initConnConfig(host = "")

  test "empty hosts entry host is rejected":
    expect PgConfigError:
      discard initConnConfig(hosts = @[HostEntry(host: "", hostaddr: "", port: 5432)])

  test "one empty entry in a multi-host list is rejected":
    expect PgConfigError:
      discard initConnConfig(
        hosts =
          @[HostEntry(host: "primary", port: 5432), HostEntry(host: "", port: 5432)]
      )

  test "empty host paired with a hostaddr stays valid":
    let cfg = initConnConfig(host = "", hostaddr = "10.0.0.1")
    check cfg.hosts.len == 0
    check getHosts(cfg)[0].dialAddr == "10.0.0.1"

  test "the default host is not verified when a hostaddr is given":
    # Same as a DSN with only hostaddr: no name to verify the certificate
    # against, rather than the 127.0.0.1 default.
    let cfg = initConnConfig(hostaddr = "10.0.0.1")
    check getHosts(cfg)[0].host == ""
    check getHosts(cfg)[0].dialAddr == "10.0.0.1"
    check getHosts(cfg)[0].displayHost == "10.0.0.1"

  test "omitted host still defaults to 127.0.0.1 without a hostaddr":
    let cfg = initConnConfig()
    check cfg.host == "127.0.0.1"
    check getHosts(cfg)[0].dialAddr == "127.0.0.1"

  test "a named host paired with a hostaddr is kept":
    let cfg = initConnConfig(host = "db.example", hostaddr = "10.0.0.1")
    check cfg.host == "db.example"
    check getHosts(cfg)[0].dialAddr == "10.0.0.1"

  test "an explicit 127.0.0.1 paired with a hostaddr is not verified either":
    # Stricter than libpq: it looks the same as the default.
    let cfg = initConnConfig(host = "127.0.0.1", hostaddr = "127.0.0.1")
    check getHosts(cfg)[0].host == ""

  test "clearing the hostaddr falls back to the default host":
    var cfg = initConnConfig(hostaddr = "10.0.0.1")
    cfg.hostaddr = ""
    validateConnConfig(cfg)
    check getHosts(cfg)[0].dialAddr == "127.0.0.1"

suite "Unix socket":
  test "isUnixSocket":
    check isUnixSocket("/var/run/postgresql") == true
    check isUnixSocket("/tmp") == true
    check isUnixSocket("localhost") == false
    check isUnixSocket("127.0.0.1") == false
    check isUnixSocket("") == false

  test "unixSocketPath":
    check unixSocketPath("/var/run/postgresql", 5432) ==
      "/var/run/postgresql/.s.PGSQL.5432"
    check unixSocketPath("/tmp", 5433) == "/tmp/.s.PGSQL.5433"

  test "key-value DSN with unix socket host":
    let cfg = parseDsn("host=/var/run/postgresql port=5432 dbname=test user=myuser")
    check cfg.host == "/var/run/postgresql"
    check cfg.port == 5432
    check cfg.database == "test"
    check cfg.user == "myuser"

  test "key-value DSN with unix socket host default port":
    let cfg = parseDsn("host=/tmp dbname=test")
    check cfg.host == "/tmp"
    check cfg.port == 5432

  test "URI DSN with unix socket via query param":
    let cfg = parseDsn("postgresql:///mydb?host=/var/run/postgresql")
    check cfg.host == "/var/run/postgresql"
    check cfg.database == "mydb"

suite "applyParam multi-host":
  test "comma-separated host expands hosts":
    var cfg = ConnConfig()
    cfg.applyParam("host", "h1,h2")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5432)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5432)
    check cfg.host == "h1"

  test "later port list correlates with existing hosts":
    var cfg = ConnConfig()
    cfg.applyParam("host", "h1,h2")
    cfg.applyParam("port", "5433,5434")
    check cfg.hosts[0] == HostEntry(host: "h1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "h2", port: 5434)
    check cfg.port == 5433

  test "single port applies to a later multi-host hostaddr":
    var cfg = ConnConfig()
    cfg.applyParam("port", "5433")
    cfg.applyParam("hostaddr", "10.0.0.1,10.0.0.2")
    check cfg.hosts.len == 2
    check cfg.hosts[0].hostaddr == "10.0.0.1"
    check cfg.hosts[0].port == 5433
    check cfg.hosts[1].hostaddr == "10.0.0.2"
    check cfg.hosts[1].port == 5433

  test "host update refreshes hosts on a parsed config":
    # `getHosts` prefers `hosts`, so the entry must follow the scalar update.
    var cfg = parseDsn("postgresql://old:5433/db")
    cfg.applyParam("host", "new")
    check cfg.getHosts() == @[HostEntry(host: "new", port: 5433)]
    check cfg.host == "new"

  test "empty host element may be paired by a later hostaddr":
    # `host` and `hostaddr` must be applicable in either order; an unpaired
    # empty host is left for `validateConnConfig` to reject.
    var cfg = ConnConfig()
    cfg.applyParam("host", "h1,")
    cfg.applyParam("hostaddr", "10.0.0.1,10.0.0.2")
    check cfg.hosts.len == 2
    check cfg.hosts[0] == HostEntry(host: "h1", hostaddr: "10.0.0.1", port: 5432)
    check cfg.hosts[1] == HostEntry(host: "", hostaddr: "10.0.0.2", port: 5432)

  test "an unpaired empty host element never becomes localhost":
    var cfg = ConnConfig()
    cfg.applyParam("host", "h1,")
    cfg.applyParam("port", "5433")
    check cfg.hosts[1].host == ""
    expect PgConfigError:
      validateConnConfig(cfg)

  test "dropping the hostaddr of an empty host does not default it":
    # The empty host stays explicit, so the rebuilt entry must not silently
    # become localhost once its pairing address is cleared.
    var cfg = ConnConfig()
    cfg.applyParam("host", "h1,")
    cfg.applyParam("hostaddr", "10.0.0.1,10.0.0.2")
    cfg.applyParam("hostaddr", "")
    check cfg.hosts[1].host == ""
    expect PgConfigError:
      validateConnConfig(cfg)

  test "an empty hostaddr element never becomes localhost":
    # `applyParam` does not run `checkExplicitHosts` (the lists may arrive in
    # any order), so the empty entry must survive to `validateConnConfig`.
    var cfg = ConnConfig()
    cfg.applyParam("hostaddr", "10.0.0.1,")
    check cfg.hosts.len == 2
    check cfg.hosts[1] == HostEntry(host: "", hostaddr: "", port: 5432)
    expect PgConfigError:
      validateConnConfig(cfg)

  test "clearing hostaddr leaves a host name dialable":
    # An all-empty `hostaddr` is "not provided", so it must not turn the
    # surviving host name into an explicitly empty target.
    var cfg = ConnConfig()
    cfg.applyParam("host", "db.example.com")
    cfg.applyParam("hostaddr", "10.0.0.1")
    cfg.applyParam("hostaddr", "")
    check cfg.hosts == @[HostEntry(host: "db.example.com", port: 5432)]
    validateConnConfig(cfg)

  test "a never-set host still defaults to localhost":
    # An all-empty scalar config is the zero value, not an explicitly empty
    # host, so rebuilding `hosts` must keep the 127.0.0.1 default.
    var cfg = ConnConfig()
    cfg.applyParam("port", "5433")
    check cfg.hosts == @[HostEntry(host: "127.0.0.1", port: 5433)]
    validateConnConfig(cfg)

  test "an explicit 127.0.0.1 element survives a rebuild beside a hostaddr":
    # The localhost fold is only valid for a single implicit target: with a
    # sibling carrying a `hostaddr` the entry was spelled out, so rebuilding
    # must keep the name instead of blanking it.
    var cfg = parseDsn("host=127.0.0.1,db2 hostaddr=,10.0.0.2")
    cfg.applyParam("port", "5433")
    check cfg.hosts[0] == HostEntry(host: "127.0.0.1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "db2", hostaddr: "10.0.0.2", port: 5433)
    validateConnConfig(cfg)

  test "an explicit 127.0.0.1 element survives a rebuild beside a plain host":
    var cfg = parseDsn("host=127.0.0.1,db2")
    cfg.applyParam("port", "5433")
    check cfg.hosts[0] == HostEntry(host: "127.0.0.1", port: 5433)
    check cfg.hosts[1] == HostEntry(host: "db2", port: 5433)

  test "error: hostaddr count mismatch against existing hosts":
    var cfg = ConnConfig()
    cfg.applyParam("host", "h1,h2")
    expect PgError:
      cfg.applyParam("hostaddr", "10.0.0.1")
    check cfg.port == 5432

  test "config faults raise PgConfigError (except PgError still catches)":
    # S6: every DSN fault path must be discriminable as PgConfigError, while
    # remaining catchable as the PgError base type.
    for dsn in [
      "postgresql://host/db?sslmode=bogus", "postgresql://host/db?connect_timeout=abc",
      "postgresql://host/db?sslmode", "postgresql://host:99999/db",
      "postgresql://host/db?application_name=a%zz", "http://host/db",
      "postgresql://[::1/db",
    ]:
      var caughtBase = false
      try:
        discard parseDsn(dsn)
      except PgConfigError:
        caughtBase = true
      except PgError:
        fail()
      check caughtBase
    block:
      # Widen to `ref Exception` so `of PgError` is a runtime check (not CondTrue).
      var caught: ref Exception = nil
      try:
        discard parseDsn("postgresql://host/db?sslmode=bogus")
      except PgConfigError as e:
        caught = e
      check caught != nil
      check (caught of PgError)
      check (caught of PgConfigError)

suite "DSN parse failures omit secret content":
  test "malformed percent-encoding in password reports offset/len, not content":
    # pctDecode also decodes userinfo, which may hold the password.
    # Exception text routinely lands in logs, so the fragment must not echo.
    const secret = "s3cr3t-pw-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://user:" & secret & "%zz@host/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "offset=" in msg
    check "len=" in msg
    check "userinfo" in msg

  test "encoded zero byte in password omits content":
    const secret = "Sup3rS3cretPW-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://user:" & secret & "%00trailer@host/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "offset=" in msg
    check "len=" in msg
    check "userinfo" in msg

  test "malformed percent-encoding in query value names the component":
    const secret = "qsecret-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://host/db?password=" & secret & "%zz")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "query value" in msg
    check "item #0" in msg

  test "raw zero byte in a forwarded parameter omits content":
    const secret = "qsecret-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://host/db?sslmde=" & secret & "\0trailer")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "offset=" in msg
    check "len=" in msg
    check "extra parameter value" in msg

  test "query pctDecode failure locates the faulty item":
    var msg = ""
    try:
      discard parseDsn("postgresql://host/db?a=1&password=BAD%zz&c=3")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check "BAD%zz" notin msg
    check "item #1" in msg
    check "query value" in msg

  test "host pctDecode failure locates the faulty element":
    var msg = ""
    try:
      discard parseDsn("postgresql://okhost,ba%zzd/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check "ba%zzd" notin msg
    check "element #1" in msg

  test "list errors locate the faulty element":
    proc configError(body: proc()): string =
      try:
        body()
      except PgConfigError as e:
        result = e.msg

    for (dsn, want) in [
      ("host=h1,h2 port=5433,bogus", "Invalid port in DSN (element #1)"),
      ("host=h1,h2 port=5433,70000", "Port out of range (1-65535) (element #1)"),
      ("hostaddr=10.0.0.1,/tmp", "Invalid hostaddr (element #1):"),
      ("require_auth=md5,,password", "Empty entry in require_auth list (element #1)"),
      ("require_auth=md5,bogus", "Invalid require_auth method (element #1)"),
      ("require_auth=!md5,!bogus", "Invalid require_auth method (element #1)"),
      ("require_auth=!md5,", "Empty entry in require_auth list (element #1)"),
      ("require_auth=!md5,password", "non-negated methods (element #1)"),
      ("require_auth=md5,!password", "non-negated methods (element #1)"),
      ("require_auth=!md5,!md5", "specified more than once (element #1)"),
      ("require_auth=!gss,!gss", "specified more than once (element #1)"),
      ("require_auth=!md5,!scram-sha-256-plus", "set channel_binding=disable instead"),
      ("postgresql://h1,h2:bogus/db", "Invalid port in DSN (element #1)"),
    ]:
      let msg = configError(
        proc() =
          discard parseDsn(dsn)
      )
      check want in msg

    # A lone value, or one port shared by every host, has no element to name.
    for dsn in ["port=bogus", "host=h1,h2 port=bogus", "require_auth=bogus"]:
      let msg = configError(
        proc() =
          discard parseDsn(dsn)
      )
      check msg.len > 0
      check "element #" notin msg

    let rawMsg = configError(
      proc() =
        discard initConnConfig(
          hosts = @[HostEntry(host: "a", port: 5432), HostEntry(host: "b", port: 0)]
        )
    )
    check "Port out of range (1-65535) (element #1)" in rawMsg
    let rawAddrMsg = configError(
      proc() =
        discard initConnConfig(
          hosts = @[
            HostEntry(host: "a", port: 5432),
            HostEntry(host: "db", hostaddr: "/tmp", port: 5432),
          ]
        )
    )
    check "Invalid hostaddr (element #1):" in rawAddrMsg

    # A one-entry hosts list has no element to name either.
    let loneMsg = configError(
      proc() =
        discard initConnConfig(hosts = @[HostEntry(host: "a", port: 0)])
    )
    check "Port out of range (1-65535)" in loneMsg
    check "element #" notin loneMsg
    let loneEmptyMsg = configError(
      proc() =
        discard initConnConfig(hosts = @[HostEntry(host: "", port: 5432)])
    )
    check "Empty host in config" in loneEmptyMsg
    check "element #" notin loneEmptyMsg
    check "host list" notin loneEmptyMsg

  test "malformed percent-encoding in database omits content":
    const secret = "SECRET-DB-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://host/" & secret & "%zz")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "database" in msg
    check "offset=" in msg
    check "len=" in msg

  test "malformed percent-encoding in query key omits content":
    const secret = "SECRETKEY-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://host/db?" & secret & "%zz=1")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "query key" in msg
    check "item #0" in msg

  test "malformed percent-encoding in port omits content":
    const secret = "SECRET-PORT-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://myhost:12" & secret & "%zz/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "port" in msg
    check "element #0" in msg

  test "query item without '=' omits the item text":
    # Query values may hold secrets (e.g. `password=...`), so the raw item
    # must not echo.
    const item = "topsecretparam-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://host/db?" & item)
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check item notin msg
    check "item #" in msg

  test "query item index locates the faulty item":
    var first, second: string
    try:
      discard parseDsn("postgresql://host/db?a=1&baditem&c=3")
    except PgConfigError as e:
      first = e.msg
    try:
      discard parseDsn("postgresql://host/db?a=1&b=2&baditem")
    except PgConfigError as e:
      second = e.msg
    check first.len > 0
    check second.len > 0
    check first != second
    check "item #1" in first
    check "item #2" in second

  test "empty query key omits the value":
    const val = "topsecretvalue-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://host/db?=" & val)
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check val notin msg
    check "item #" in msg

  test "keyword=value stray token omits the fragment":
    # An unquoted value with whitespace leaves a secret fragment parsed as a
    # key; the error must locate it by offset/len, not echo it.
    const secret = "sup3rSECRET-XYZ"
    var msg = ""
    try:
      discard parseDsn("host=localhost password=my " & secret & " tail")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "offset=" in msg
    check "len=" in msg

  test "keyword=value unterminated quote omits the key":
    # Unknown keys are collected as extra parameters, so the key text can
    # carry a secret too.
    const secretKey = "SECRETKEY-XYZ"
    var msg = ""
    try:
      discard parseDsn(secretKey & "='unterminated")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secretKey notin msg
    check "offset=" in msg

  test "port validation omits the value":
    # A URI missing its '@' drops the password into the port position, so the
    # port validators must not echo the value either.
    const secret = "hunter2SECRET-PORT-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://user:" & secret & "/host:5432")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "Invalid port" in msg
    msg = ""
    try:
      discard parseDsn("port=" & secret)
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "Invalid port" in msg
    msg = ""
    try:
      discard parseDsn("postgresql://user:123456/host/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check "Port out of range" in msg
    check "123456" notin msg

  test "option validation omits the value":
    const secret = "s3cret-OPTION-XYZ"
    for dsn in [
      "postgresql://host/db?sslmode=" & secret,
      "postgresql://host/db?target_session_attrs=" & secret,
      "postgresql://host/db?connect_timeout=" & secret,
      "postgresql://host/db?keepalives_idle=" & secret,
      "postgresql://host/db?max_message_size=" & secret,
      "sslmode=" & secret,
    ]:
      var msg = ""
      try:
        discard parseDsn(dsn)
      except PgConfigError as e:
        msg = e.msg
      check msg.len > 0
      check secret notin msg

  test "require_auth empty entry omits the list":
    const secret = "SECRET-AUTH-XYZ"
    var msg = ""
    try:
      discard parseDsn("require_auth=scram-sha-256,," & secret)
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "require_auth" in msg

  test "IPv6 authority errors omit the fragment":
    const secret = "SECRET-IPV6-XYZ"
    var msg = ""
    try:
      discard parseDsn("postgresql://[::1]" & secret & "/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "IPv6" in msg
    msg = ""
    try:
      discard parseDsn("postgresql://::1:" & secret & "/db")
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "bracketed" in msg

  test "hostaddr validation omits the value":
    const secret = "SECRET-HOSTADDR-XYZ"
    var msg = ""
    try:
      discard parseDsn("hostaddr=/" & secret)
    except PgConfigError as e:
      msg = e.msg
    check msg.len > 0
    check secret notin msg
    check "hostaddr" in msg
