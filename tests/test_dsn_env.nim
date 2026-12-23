## `parseDsn`'s libpq defaults: environment variables, the connection service
## file and the OS user, read through a fake `DsnEnv` so the process
## environment never matters.

import std/[unittest, os, tempfiles, strutils, tables, importutils, options]

import ../async_postgres/[async_backend, pg_connection]
import ../async_postgres/pg_connection/dsn {.all.}
import ../async_postgres/pg_connection/types
from ../async_postgres/pg_protocol import PgProtocolVersion

import dsn_fixtures

when defined(posix):
  from std/posix import geteuid

privateAccess(DsnEnv)

proc fakeEnv(
    vars: openArray[(string, string)] = [], user = "alice", home = ""
): DsnEnv =
  let table = vars.toTable
  DsnEnv(
    enabled: true,
    get: proc(name: string): string {.gcsafe, raises: [].} =
      table.getOrDefault(name),
    user: proc(): tuple[name, home: string] {.gcsafe, raises: [].} =
      (user, home),
  )

const passName = when defined(windows): "pgpass.conf" else: ".pgpass"

proc userDirVar(dir: string): (string, string) =
  ## The variable `libpqUserDir` reads to find `dir`.
  when defined(windows):
    ("APPDATA", dir)
  else:
    ("HOME", dir)

proc userDir(dir: string): string =
  ## Where `libpqUserDir` looks under `userDirVar(dir)`.
  when defined(windows):
    dir & "\\postgresql"
  else:
    dir

proc countingEnv(sysDir: string, calls: ref int): DsnEnv =
  ## No variable but ``PGSYSCONFDIR`` (so no ``HOME``), counting user lookups.
  DsnEnv(
    enabled: true,
    get: proc(name: string): string {.gcsafe, raises: [].} =
      (if name == "PGSYSCONFDIR": sysDir else: ""),
    user: proc(): tuple[name, home: string] {.gcsafe, raises: [].} =
      inc calls[]
      ("alice", sysDir / "nohome"),
  )

proc parseError(dsn: string, env: DsnEnv): string =
  try:
    discard parseDsnWith(dsn, env)
  except PgConfigError as e:
    return e.msg

template withTempDir(body: untyped) =
  let dir {.inject.} = createTempDir("pg_dsn_env_", "")
  try:
    body
  finally:
    removeDir(dir)

suite "parseDsn: environment variables":
  test "fill what the string leaves out":
    let cfg = parseDsnWith(
      "dbname=fromdsn",
      fakeEnv(
        {
          "PGHOST": "envhost",
          "PGPORT": "5433",
          "PGDATABASE": "fromenv",
          "PGUSER": "envuser",
          "PGPASSWORD": "envpw",
          "PGAPPNAME": "app",
          "PGSSLMODE": "require",
          "PGCONNECT_TIMEOUT": "7",
          "PGTARGETSESSIONATTRS": "read-write",
        }
      ),
    )
    check cfg.host == "envhost"
    check cfg.port == 5433
    check cfg.database == "fromdsn"
    check cfg.user == "envuser"
    check cfg.password == "envpw"
    check cfg.applicationName == "app"
    check cfg.sslMode == sslRequire
    check cfg.connectTimeout == seconds(7)
    check cfg.targetSessionAttrs == tsaReadWrite

  test "an empty variable counts as unset":
    let cfg = parseDsnWith(
      "", fakeEnv({"PGHOST": "", "PGPORT": "", "PGSSLMODE": "", "PGUSER": ""})
    )
    check cfg.host == "127.0.0.1"
    check cfg.port == 5432
    check cfg.sslMode == sslPrefer
    check cfg.user == "alice"

  test "a key given empty in the string still blocks the variable":
    let cfg = parseDsnWith("host=h password=''", fakeEnv({"PGPASSWORD": "envpw"}))
    check cfg.password == ""

  test "each key is filled on its own: a DSN hostaddr pairs with PGHOST":
    let cfg = parseDsnWith("hostaddr=10.0.0.1", fakeEnv({"PGHOST": "db.example"}))
    check cfg.hosts == @[
      HostEntry(host: "db.example", hostaddr: "10.0.0.1", port: 5432)
    ]

  test "a PGHOST list with a DSN port":
    let cfg = parseDsnWith("port=6000", fakeEnv({"PGHOST": "a,b"}))
    check cfg.hosts ==
      @[HostEntry(host: "a", port: 6000), HostEntry(host: "b", port: 6000)]

  test "a URI's empty user, password, authority and path are unset":
    let env = fakeEnv(
      {
        "PGHOST": "envhost",
        "PGPORT": "6001",
        "PGUSER": "envuser",
        "PGPASSWORD": "envpw",
        "PGDATABASE": "envdb",
      }
    )
    let cfg = parseDsnWith("postgresql://:@/", env)
    check cfg.host == "envhost"
    check cfg.port == 6001
    check cfg.user == "envuser"
    check cfg.password == "envpw"
    check cfg.database == "envdb"
    let given = parseDsnWith("postgresql://u:p@h:6002/d", env)
    check given.host == "h"
    check given.port == 6002
    check given.user == "u"
    check given.password == "p"
    check given.database == "d"

  test "a URI authority with only a port takes PGHOST, else stays rejected":
    let cfg = parseDsnWith("postgresql://:6004/db", fakeEnv({"PGHOST": "a,b"}))
    check cfg.hosts ==
      @[HostEntry(host: "a", port: 6004), HostEntry(host: "b", port: 6004)]
    check not cfg.hostDefaulted
    check parseError("postgresql://:6004/db", fakeEnv()).startsWith("Empty host")
    let paired = parseDsnWith("postgresql://:6004/db?hostaddr=10.0.0.1", fakeEnv())
    check paired.hosts == @[HostEntry(host: "", hostaddr: "10.0.0.1", port: 6004)]
    let both = parseDsnWith(
      "postgresql://:6004/db?hostaddr=10.0.0.1", fakeEnv({"PGHOST": "envhost"})
    )
    check both.hosts == @[HostEntry(host: "envhost", hostaddr: "10.0.0.1", port: 6004)]

  test "a URI host list without ports takes PGPORT":
    let cfg = parseDsnWith("postgresql://a,b/db", fakeEnv({"PGPORT": "6003"}))
    check cfg.hosts ==
      @[HostEntry(host: "a", port: 6003), HostEntry(host: "b", port: 6003)]

  test "PGREQUIRESSL=1 means require only when no sslmode is set":
    check parseDsnWith("", fakeEnv({"PGREQUIRESSL": "1"})).sslMode == sslRequire
    check parseDsnWith("", fakeEnv({"PGREQUIRESSL": "0"})).sslMode == sslPrefer
    check parseDsnWith("", fakeEnv({"PGREQUIRESSL": "1", "PGSSLMODE": "disable"})).sslMode ==
      sslDisable
    check parseDsnWith("sslmode=allow", fakeEnv({"PGREQUIRESSL": "1"})).sslMode ==
      sslAllow

  test "requiressl in the string outranks PGSSLMODE":
    check parseDsnWith("requiressl=1", fakeEnv({"PGSSLMODE": "disable"})).sslMode ==
      sslRequire
    check parseDsnWith("requiressl=0", fakeEnv({"PGSSLMODE": "require"})).sslMode ==
      sslPrefer

  test "a URI's ssl=true is read as sslmode=require, as libpq does":
    let cfg = parseDsn("postgresql://h/db?ssl=true", environment = false)
    check cfg.sslMode == sslRequire
    check cfg.extraParams.len == 0
    # Only in a URI, and only "true".
    check parseDsn("host=h ssl=true", environment = false).extraParams ==
      @[("ssl", "true")]

  test "PGDATESTYLE and PGGEQO become startup parameters":
    let cfg = parseDsnWith("", fakeEnv({"PGDATESTYLE": "ISO, DMY", "PGGEQO": "off"}))
    check ("DateStyle", "DMY") in cfg.extraParams
    check ("geqo", "off") in cfg.extraParams

  test "PGTZ is not read, so the session TimeZone stays UTC":
    # A DateTime parameter is sent as a zoneless timestamp, which a timestamptz
    # target reads in the session zone: another zone would shift the instant.
    for val in ["UTC", "Asia/Tokyo", "default"]:
      let cfg = parseDsnWith("", fakeEnv({"PGTZ": val}))
      for (k, _) in cfg.extraParams:
        check not isGucName(k, "TimeZone")

  test "PGDATESTYLE=default sends nothing":
    let cfg = parseDsnWith("", fakeEnv({"PGDATESTYLE": "Default"}))
    for (k, _) in cfg.extraParams:
      check not isGucName(k, "DateStyle")

  test "the string's TimeZone is kept and PGTZ adds none":
    for dsn in ["timezone=UTC", "options='-c TimeZone=UTC'"]:
      let cfg = parseDsnWith(dsn, fakeEnv({"PGTZ": "Asia/Tokyo"}))
      check ("TimeZone", "Asia/Tokyo") notin cfg.extraParams

  test "a service's -c switch outranks PGDATESTYLE, PGOPTIONS's does not":
    # libpq sends both; the startup parameter, applied later, wins.
    let env = {"PGOPTIONS": "-c DateStyle=DMY", "PGDATESTYLE": "ISO, MDY"}
    check ("DateStyle", "MDY") in parseDsnWith("", fakeEnv(env)).extraParams
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\noptions=-c DateStyle=DMY\n")
      let cfg = parseDsnWith(
        "service=a", fakeEnv({"PGSERVICEFILE": file, "PGDATESTYLE": "ISO, MDY"})
      )
      check ("DateStyle", "MDY") notin cfg.extraParams

  test "a variable's bad value names the variable, not the value":
    let msg = parseError("", fakeEnv({"PGPORT": "notaport"}))
    check msg.startsWith("PGPORT: ")
    check "notaport" notin msg
    check parseError("", fakeEnv({"PGSSLMODE": "sometimes"})).startsWith("PGSSLMODE: ")
    check parseError("", fakeEnv({"PGCONNECT_TIMEOUT": "soon"})).startsWith(
      "PGCONNECT_TIMEOUT: "
    )

  test "a libpq keyword asking for an unapplied check is rejected":
    for (name, val) in [
      ("PGSSLMAXPROTOCOLVERSION", "TLSv1.1"), ("PGGSSENCMODE", "require")
    ]:
      let msg = parseError("", fakeEnv({name: val}))
      check msg.startsWith(name & ": ")
      check "is not supported" in msg

  test "a libpq keyword whose value already holds is ignored":
    for (name, val) in [
      ("PGSSLCERTMODE", "allow"),
      ("PGSSLCERTMODE", "disable"),
      ("PGGSSENCMODE", "disable"),
      ("PGGSSENCMODE", "prefer"),
      ("PGKRBSRVNAME", "postgres"),
      ("PGGSSLIB", "gssapi"),
      ("PGGSSDELEGATION", "1"),
      ("PGSSLCOMPRESSION", "1"),
    ]:
      let cfg = parseDsnWith("", fakeEnv({name: val}))
      check cfg.extraParams.len == 0

  test "a missing user is the OS user":
    check parseDsnWith("", fakeEnv(user = "osuser")).user == "osuser"
    check parseDsnWith("user=given", fakeEnv(user = "osuser")).user == "given"
    check parseDsnWith("", fakeEnv({"PGUSER": "envuser"}, user = "osuser")).user ==
      "envuser"

  test "the password file defaults under the user's directory":
    let cfg = parseDsnWith("", fakeEnv([userDirVar("/u")]))
    check cfg.passFile == confPath(userDir("/u"), passName)
    check parseDsnWith("passfile=/a", fakeEnv([userDirVar("/u")])).passFile == "/a"
    check parseDsnWith("", fakeEnv([userDirVar("/u"), ("PGPASSFILE", "/b")])).passFile ==
      "/b"
    check parseDsnWith("passfile=/a", fakeEnv({"PGPASSFILE": "/b"})).passFile == "/a"

  when not defined(windows):
    test "without HOME, the user database's home directory":
      check parseDsnWith("", fakeEnv(home = "/pw/home")).passFile == "/pw/home/.pgpass"

    test "with no home directory at all, no password file":
      check parseDsnWith("", fakeEnv()).passFile == ""

  test "the OS user is looked up once per parse":
    # Without HOME, the service search, the user and the password file would
    # each query the user database.
    withTempDir:
      writeFile(dir / "pg_service.conf", "[a]\nhost=h\n")
      let calls = new int
      check parseDsnWith("service=a", countingEnv(dir, calls)).user == "alice"
      check calls[] == 1

  test "environment = false reads nothing":
    let cfg = parseDsn("", environment = false)
    check cfg.user == ""
    check cfg.passFile == ""
    check cfg.host == "127.0.0.1"
    check parseDsnWith("", DsnEnv()).user == ""

  test "the implicit default host is marked, an explicit one is not":
    check parseDsnWith("", fakeEnv()).hostDefaulted
    check parseDsnWith("port=5433", fakeEnv()).hostDefaulted
    check not parseDsnWith("host=127.0.0.1", fakeEnv()).hostDefaulted
    check not parseDsnWith("", fakeEnv({"PGHOST": "127.0.0.1"})).hostDefaulted
    check not parseDsnWith("hostaddr=127.0.0.1", fakeEnv()).hostDefaulted

  test "PGPASSWORD with a credentialsProvider points at the variable and service file":
    var cfg = parseDsnWith("host=h", fakeEnv({"PGPASSWORD": "envpw"}))
    cfg.credentialsProvider = makeCredentialsProvider:
      ConnCredentials(password: "tok")
    try:
      validateConnConfig(cfg)
      check false
    except PgConfigError as e:
      check "PGPASSWORD" in e.msg
      check "service file" in e.msg

suite "parseDsn: what psql's environment asks for that this client does not":
  test "a variable's TLS file is read only when the sslmode uses it":
    withTempDir:
      let cert = dir / "c.pem"
      let key = dir / "k.pem"
      writeFile(cert, "cert")
      writeFile(key, "key")
      setFilePermissions(key, {fpUserRead, fpUserWrite})
      let env = fakeEnv(
        {"PGSSLCERT": cert, "PGSSLKEY": key, "PGSSLROOTCERT": dir / "missing.crt"}
      )
      for mode in ["disable", "allow"]:
        let cfg = parseDsnWith("host=h sslmode=" & mode, env)
        check cfg.sslCert == ""
        check cfg.sslKey == ""
      let tls = parseDsnWith("host=h sslmode=require", env)
      check tls.sslCert == "cert"
      check tls.sslKey == "key"
      check tls.sslRootCert == "" # verifies nothing, so the missing CA is unread
      check parseError("host=h sslmode=verify-full", env).startsWith(
        "PGSSLROOTCERT: Cannot read sslrootcert file"
      )

  test "a variable's missing certificate means none, and a key needs one":
    withTempDir:
      let cert = dir / "c.pem"
      let key = dir / "k.pem"
      writeFile(cert, "cert")
      writeFile(key, "key")
      setFilePermissions(key, {fpUserRead, fpUserWrite})
      let missing = parseDsnWith(
        "host=h", fakeEnv({"PGSSLCERT": dir / "missing.crt", "PGSSLKEY": key})
      )
      check missing.sslCert == ""
      check missing.sslKey == ""
      check parseDsnWith("host=h", fakeEnv({"PGSSLKEY": key})).sslKey == ""
      # One that is there but unusable is still an error, as in libpq.
      check parseError("host=h", fakeEnv({"PGSSLCERT": dir})).startsWith("PGSSLCERT: ")
      check parseError("host=h", fakeEnv({"PGSSLCERT": cert})) ==
        "PGSSLCERT: " & ClientCertPairingErrorMsg
      let paired =
        parseDsnWith("host=h sslkey=" & dsnQuote(key), fakeEnv({"PGSSLCERT": cert}))
      check paired.sslCert == "cert"
      check paired.sslKey == "key"

  test "sslrootcert=system trusts the system's roots under verify-full, wherever it is set":
    proc checkSystem(cfg: ConnConfig) =
      check cfg.sslRootCertSystem
      check cfg.sslMode == sslVerifyFull
      check cfg.sslRootCert == ""
      check cfg.verifiesServerCert

    checkSystem(parseDsnWith("host=h sslrootcert=system", fakeEnv()))
    checkSystem(parseDsnWith("host=h", fakeEnv({"PGSSLROOTCERT": "system"})))
    checkSystem(parseDsnWith("postgresql://h/?sslrootcert=system", fakeEnv()))
    # The string alone, as with environment = false.
    checkSystem(parseDsnWith("host=h sslrootcert=system", DsnEnv()))
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\nsslrootcert=system\n")
      checkSystem(parseDsnWith("service=a host=h", fakeEnv({"PGSERVICEFILE": file})))
    # Lowered after parsing, it fails validation rather than going unchecked.
    var lowered = parseDsnWith("host=h sslrootcert=system", fakeEnv())
    lowered.sslMode = sslRequire
    expect PgConfigError:
      validateRootCertConfig(lowered)

  test "with sslrootcert=system an sslmode set anywhere stays, and only verify-full is taken":
    proc weak(mode: string): string =
      "weak sslmode \"" & mode &
        "\" may not be used with sslrootcert=system (use \"verify-full\")"

    check parseDsnWith("host=h sslmode=verify-full sslrootcert=system", fakeEnv()).sslMode ==
      sslVerifyFull
    for mode in ["disable", "allow", "prefer", "require", "verify-ca"]:
      check parseError("host=h sslmode=" & mode & " sslrootcert=system", fakeEnv()) ==
        weak(mode)
    # Both origins are named, the string's being implicit.
    check parseError("host=h sslrootcert=system", fakeEnv({"PGSSLMODE": "require"})) ==
      "PGSSLMODE: " & weak("require")
    check parseError("host=h sslmode=require", fakeEnv({"PGSSLROOTCERT": "system"})) ==
      "PGSSLROOTCERT: " & weak("require")
    check parseError(
      "host=h", fakeEnv({"PGSSLMODE": "prefer", "PGSSLROOTCERT": "system"})
    ) == "PGSSLMODE, PGSSLROOTCERT: " & weak("prefer")
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\nsslmode=require\n")
      check parseError(
        "service=a host=h sslrootcert=system", fakeEnv({"PGSERVICEFILE": file})
      ) == "service file \"" & file & "\", line 2: " & weak("require")
    # The deprecated spellings set it too, as in libpq.
    check parseError("host=h sslrootcert=system", fakeEnv({"PGREQUIRESSL": "1"})) ==
      "PGREQUIRESSL: " & weak("require")
    check parseError("host=h requiressl=1 sslrootcert=system", fakeEnv()) ==
      weak("require")
    check parseError("postgresql://h/?ssl=true&sslrootcert=system", fakeEnv()) ==
      weak("require")
    # A PGREQUIRESSL not starting with 1 sets nothing.
    check parseDsnWith("host=h sslrootcert=system", fakeEnv({"PGREQUIRESSL": "0"})).sslMode ==
      sslVerifyFull

  test "sslrootcert=system is checked for Unix socket hosts too":
    # As libpq: verify-full there goes on without TLS.
    when defined(posix):
      check parseDsnWith("host=/tmp sslrootcert=system", fakeEnv()).sslMode ==
        sslVerifyFull
      check parseError("host=/tmp sslmode=prefer sslrootcert=system", fakeEnv())
        .startsWith("weak sslmode \"prefer\"")

  test "a path spelling of system names a file":
    withTempDir:
      writeFile(dir / "system", "ca")
      let cwd = getCurrentDir()
      setCurrentDir(dir)
      try:
        let cfg =
          parseDsnWith("host=h sslmode=verify-full sslrootcert=./system", fakeEnv())
        check cfg.sslRootCert == "ca"
        check not cfg.sslRootCertSystem
      finally:
        setCurrentDir(cwd)

  test "a CA under require is read to check the server against, from the string too":
    # libpq verifies against it under require; prefer and allow may fall back
    # to plaintext there anyway, and a missing CA verifies nothing.
    withTempDir:
      let ca = dir / "ca.pem"
      writeFile(ca, "ca")
      for env in [
        fakeEnv({"PGSSLROOTCERT": ca, "PGSSLMODE": "require"}),
        fakeEnv({"PGSERVICEFILE": dir / "s.conf", "PGSERVICE": "a"}),
      ]:
        writeFile(dir / "s.conf", "[a]\nsslmode=require\nsslrootcert=" & ca & "\n")
        let cfg = parseDsnWith("host=h", env)
        check cfg.sslRootCert == "ca"
        check cfg.verifiesServerCert
      let own =
        parseDsnWith("host=h sslmode=require sslrootcert=" & dsnQuote(ca), fakeEnv())
      check own.sslRootCert == "ca"
      check own.verifiesServerCert
      let missing = parseDsnWith(
        "host=h sslmode=require", fakeEnv({"PGSSLROOTCERT": dir / "missing.pem"})
      )
      check missing.sslRootCert == ""
      check not missing.verifiesServerCert
      check parseDsnWith(
        "host=h sslmode=verify-ca sslrootcert=" & dsnQuote(ca), fakeEnv()
      ).sslRootCert == "ca"
      for mode in ["", " sslmode=allow", " sslmode=disable"]:
        check parseDsnWith("host=h" & mode, fakeEnv({"PGSSLROOTCERT": ca})).sslRootCert ==
          ""
      check parseDsnWith("host=h sslmode=verify-ca", fakeEnv({"PGSSLROOTCERT": ca})).sslRootCert ==
        "ca"

  test "a string's certificate under a variable's weak sslmode names the variable":
    withTempDir:
      let cert = dir / "c.pem"
      let key = dir / "k.pem"
      writeFile(cert, "cert")
      writeFile(key, "key")
      setFilePermissions(key, {fpUserRead, fpUserWrite})
      let dsn = "host=h sslcert=" & dsnQuote(cert) & " sslkey=" & dsnQuote(key)
      let env = fakeEnv({"PGSSLMODE": "disable"})
      check parseError(dsn, env).startsWith("PGSSLMODE: sslcert/sslkey require sslmode")
      check parseError(dsn & " sslmode=allow", env).startsWith(
        "sslcert/sslkey require sslmode"
      )
      # A pairing fault lies in the string's files, not the sslmode.
      check parseError("host=h sslcert=" & dsnQuote(cert), env) ==
        ClientCertPairingErrorMsg

  test "a string's TLS file is read whatever the sslmode, as before":
    check "Cannot read sslrootcert file" in
      parseError("host=h sslrootcert=/nonexistent/ca.crt", DsnEnv())
    check "Cannot read sslcert file" in
      parseError("host=h sslcert=/nonexistent/c.crt", DsnEnv())

  test "client_encoding from a variable or a service file is ignored":
    check parseDsnWith("", fakeEnv({"PGCLIENTENCODING": "LATIN1"})).extraParams.len == 0
    withTempDir:
      writeFile(dir / "s.conf", "[a]\nclient_encoding=auto\n")
      check parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": dir / "s.conf"})).extraParams.len ==
        0
    check "client_encoding must be UTF8" in
      parseError("client_encoding=LATIN1", DsnEnv())

  test "PGDATESTYLE keeps only its field order":
    check ("DateStyle", "DMY") in
      parseDsnWith("", fakeEnv({"PGDATESTYLE": "SQL, DMY"})).extraParams
    check parseDsnWith("", fakeEnv({"PGDATESTYLE": "Postgres"})).extraParams.len == 0

  test "PGDATESTYLE=German keeps the DMY order it implies":
    for (style, order) in [
      ("German", "DMY"),
      ("\"german\"", "DMY"),
      ("German, MDY", "MDY"),
      ("German, US", "US"),
    ]:
      check ("DateStyle", order) in
        parseDsnWith("", fakeEnv({"PGDATESTYLE": style})).extraParams

  test "a -c switch in the string outranks PGDATESTYLE and PGGEQO":
    let cfg = parseDsnWith(
      "options='-c DateStyle=ISO,DMY -c geqo=on'",
      fakeEnv({"PGDATESTYLE": "ISO, MDY", "PGGEQO": "off"}),
    )
    check cfg.extraParams.len == 1 # the options themselves

  test "sslcertmode=disable with a client certificate is rejected":
    withTempDir:
      let cert = dir / "c.pem"
      let key = dir / "k.pem"
      writeFile(cert, "cert")
      writeFile(key, "key")
      setFilePermissions(key, {fpUserRead, fpUserWrite})
      check parseError(
        "host=h sslmode=require sslcert=" & dsnQuote(cert) & " sslkey=" & dsnQuote(key),
        fakeEnv({"PGSSLCERTMODE": "disable"}),
      ) ==
        "PGSSLCERTMODE: sslcertmode=disable is not supported by this client with a client certificate"
      # A variable's certificate is then left unread, as libpq sends none.
      let env =
        fakeEnv({"PGSSLCERTMODE": "disable", "PGSSLCERT": cert, "PGSSLKEY": key})
      let cfg = parseDsnWith("host=h sslmode=require", env)
      check cfg.sslCert == ""
      check cfg.sslKey == ""
      let file = dir / "s.conf"
      writeFile(file, "[a]\nsslcertmode=disable\n")
      check parseDsnWith(
        "service=a host=h",
        fakeEnv({"PGSERVICEFILE": file, "PGSSLCERT": cert, "PGSSLKEY": key}),
      ).sslCert == ""

  test "a string's sslcertmode=disable leaves a variable's certificate unread":
    withTempDir:
      let cert = dir / "c.pem"
      let key = dir / "k.pem"
      writeFile(cert, "cert")
      writeFile(key, "key")
      setFilePermissions(key, {fpUserRead, fpUserWrite})
      let env = fakeEnv({"PGSSLCERT": cert, "PGSSLKEY": key})
      # Without it, the variable's pair is read and sent.
      check parseDsnWith("host=h sslmode=require", env).sslCert.len > 0
      # With it, libpq sends no certificate, so neither file is read.
      let cfg = parseDsnWith("host=h sslmode=require sslcertmode=disable", env)
      check cfg.sslCert == ""
      check cfg.sslKey == ""
      # A certificate in the string itself cannot be suppressed: it is an
      # error, not a silent drop.
      check parseError(
        "host=h sslmode=require sslcertmode=disable sslcert=" & dsnQuote(cert) &
          " sslkey=" & dsnQuote(key),
        DsnEnv(),
      ) ==
        "sslcertmode=disable is not supported by this client with a client certificate"
      # Under disable or allow no certificate is sent, so none is kept.
      for mode in ["disable", "allow"]:
        let quiet = parseDsnWith(
          "host=h sslmode=" & mode & " sslcertmode=disable sslcert=" & dsnQuote(cert) &
            " sslkey=" & dsnQuote(key),
          DsnEnv(),
        )
        check quiet.sslCert == ""
        check quiet.sslKey == ""
        # A key alone is dropped too, not refused as an unpaired one.
        check parseDsnWith(
          "host=h sslmode=" & mode & " sslcertmode=disable sslkey=" & dsnQuote(key),
          DsnEnv(),
        ).sslKey == ""
        # An empty sslcert names no certificate, so there is none to refuse.
        check parseDsnWith(
          "host=h sslmode=require sslcertmode=disable sslcert=''", DsnEnv()
        ).sslCert == ""
        # Neither file is read, as in libpq: a missing one is no fault.
        let missing = parseDsnWith(
          "host=h sslmode=" & mode & " sslcertmode=disable sslcert=" &
            dsnQuote(dir / "none.pem") & " sslkey=" & dsnQuote(dir / "none.key"),
          DsnEnv(),
        )
        check missing.sslCert == ""
        check missing.sslKey == ""
      # Nor a key alone in a mode that sends a certificate: libpq reads a key
      # only with one, so it is dropped unread, not refused as unpaired.
      let loose = dir / "loose.key"
      writeFile(loose, "key")
      setFilePermissions(loose, {fpUserRead, fpUserWrite, fpGroupRead, fpOthersRead})
      for mode in ["prefer", "require", "verify-full"]:
        for keyFile in [loose, dir / "none.key"]:
          check parseDsnWith(
            "host=h sslmode=" & mode & " sslcertmode=disable sslkey=" & dsnQuote(
              keyFile
            ),
            DsnEnv(),
          ).sslKey == ""

  test "a fault in the string is not blamed on a variable that set another list":
    # The empty host is the string's; the port came from the environment and
    # has nothing to do with it.
    check parseError("host=", fakeEnv({"PGPORT": "6000"})) == "Empty host in DSN"
    check parseError("host=,h2", fakeEnv({"PGPORT": "6000"})) ==
      "Empty host in DSN host list (element #0)"
    check parseError("hostaddr=/tmp/sock", fakeEnv({"PGPORT": "6000"})) ==
      "Invalid hostaddr: must be a numeric IP address, not a Unix socket path (use host for Unix sockets) (len=9)"
    # The bad port is the string's; PGHOST is not.
    check parseError("port=nope", fakeEnv({"PGHOST": "envhost"})) ==
      "Invalid port in DSN (len=4)"

  test "a fault in a variable's list is still named":
    check parseError("", fakeEnv({"PGHOST": "a,"})) ==
      "PGHOST: Empty host in DSN host list (element #1)"
    check parseError("", fakeEnv({"PGPORT": "nope"})) ==
      "PGPORT: Invalid port in DSN (len=4)"

suite "parseDsn: connection service file":
  test "the service fills what the string leaves out, before the environment":
    withTempDir:
      let file = dir / "services.conf"
      writeFile(
        file,
        """
# comment
[other]
host=wrong

[prod]
host = svchost
port=6100
dbname=svcdb
user=svcuser
search_path=app
""",
      )
      let cfg = parseDsnWith(
        "service=prod dbname=dsndb",
        fakeEnv({"PGSERVICEFILE": file, "PGHOST": "envhost", "PGUSER": "envuser"}),
      )
      check cfg.host == "svchost"
      check cfg.port == 6100
      check cfg.database == "dsndb"
      check cfg.user == "svcuser"
      check ("search_path", "app") in cfg.extraParams

  test "PGSERVICE names the service when the string does not":
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\nhost=ha\n[b]\nhost=hb\n")
      let env = fakeEnv({"PGSERVICEFILE": file, "PGSERVICE": "b"})
      check parseDsnWith("", env).host == "hb"
      check parseDsnWith("service=a", env).host == "ha"

  test "an empty service in the string still outranks PGSERVICE":
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[prod]\nuser=svc\n")
      let env = fakeEnv({"PGSERVICEFILE": file, "PGSERVICE": "prod"})
      for dsn in ["service='' host=h", "postgresql://h?service="]:
        check "definition of service not found (len=0)" in parseError(dsn, env)

  test "the user's file wins, and the system file is read only if it lacks the service":
    withTempDir:
      createDir(userDir(dir))
      createDir(dir / "sys")
      writeFile(confPath(userDir(dir), ".pg_service.conf"), "[a]\nhost=user\n")
      writeFile(
        dir / "sys" / "pg_service.conf", "[a]\nhost=sys\nport=6200\n[b]\nhost=sysb\n"
      )
      let env = fakeEnv([userDirVar(dir), ("PGSYSCONFDIR", dir / "sys")])
      let a = parseDsnWith("service=a", env)
      check a.host == "user"
      check a.port == 5432 # files are not merged
      check parseDsnWith("service=b", env).host == "sysb"

  test "PGSERVICEFILE without the service falls through to the system file":
    withTempDir:
      writeFile(dir / "mine.conf", "[a]\nhost=mine\n")
      writeFile(dir / "pg_service.conf", "[b]\nhost=sys\n")
      let env = fakeEnv({"PGSERVICEFILE": dir / "mine.conf", "PGSYSCONFDIR": dir})
      check parseDsnWith("service=b", env).host == "sys"

  test "a missing PGSERVICEFILE is an error, a missing user file is not":
    withTempDir:
      check "not found" in
        parseError("service=a", fakeEnv({"PGSERVICEFILE": dir / "nope.conf"}))
      writeFile(dir / "pg_service.conf", "[a]\nhost=sys\n")
      check parseDsnWith(
        "service=a", fakeEnv([userDirVar(dir / "nohome"), ("PGSYSCONFDIR", dir)])
      ).host == "sys"

  when defined(posix):
    test "an unreadable file is an error, one that cannot be stat'ed is skipped":
      # As libpq: falling through would take the next file's same-named service.
      if geteuid() == 0:
        skip() # root reads mode 000
      else:
        withTempDir:
          writeFile(dir / "pg_service.conf", "[a]\nhost=sys\n")
          let user = dir / ".pg_service.conf"
          writeFile(user, "[a]\nhost=user\n")
          setFilePermissions(user, {})
          check parseError("service=a", fakeEnv({"HOME": dir, "PGSYSCONFDIR": dir})) ==
            "Cannot read service file: " & user
          check parseError("service=a", fakeEnv({"PGSERVICEFILE": user})) ==
            "Cannot read service file: " & user
          let locked = dir / "locked"
          createDir(locked)
          writeFile(locked / ".pg_service.conf", "[a]\nhost=user\n")
          setFilePermissions(locked, {})
          try:
            check parseDsnWith(
              "service=a", fakeEnv({"HOME": locked, "PGSYSCONFDIR": dir})
            ).host == "sys"
          finally:
            setFilePermissions(locked, {fpUserRead, fpUserWrite, fpUserExec})

  when defined(posix):
    test "a directory PGSERVICEFILE is rejected, not skipped":
      # Stricter than libpq, which reads nothing from a directory and falls
      # through to the system file.
      withTempDir:
        check parseError("service=a", fakeEnv({"PGSERVICEFILE": dir})) ==
          "service file is not a regular file, refusing to use: " & dir

  test "an unknown service names no value":
    withTempDir:
      writeFile(dir / "s.conf", "[a]\nhost=x\n")
      let msg = parseError("service=secret", fakeEnv({"PGSERVICEFILE": dir / "s.conf"}))
      check "definition of service not found (len=6)" in msg
      check "secret" notin msg
      check parseError("service=a", DsnEnv()).endsWith(": no service file to search")

  test "the first section of a name, and within it the first value, wins":
    withTempDir:
      writeFile(dir / "s.conf", "[a]\nhost=one\nhost=two\n[a]\nport=6300\n")
      let cfg = parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": dir / "s.conf"}))
      check cfg.host == "one"
      check cfg.port == 5432

  test "a service's requiressl is rejected, as libpq rejects it":
    withTempDir:
      let file = dir / "s.conf"
      let env = fakeEnv({"PGSERVICEFILE": file, "PGSSLMODE": "verify-full"})
      for body in [
        "[a]\nrequiressl=1\n", "[a]\nrequiressl=\n",
        "[a]\nrequiressl=0\nsslmode=verify-full\n",
      ]:
        writeFile(file, body)
        check parseError("service=a host=h", env) ==
          "service file \"" & file &
          "\", line 2: requiressl is not supported in a service file"
      # The string's requiressl still outranks a service's sslmode.
      writeFile(file, "[a]\nsslmode=disable\n")
      check parseDsnWith("service=a host=h requiressl=1", env).sslMode == sslRequire

  test "errors name the file and line":
    withTempDir:
      let file = dir / "s.conf"
      for (body, want) in [
        ("[a]\nhost\n", "syntax error in service file \"" & file & "\", line 2"),
        ("[a]\n\nservice=b\n", "nested service specifications not supported"),
        ("[a]\nldap://h/x?y\n", "LDAP lookup is not supported"),
        ("[a]\nport=nope\n", "service file \"" & file & "\", line 2: "),
        ("[a]\ngssencmode=require\n", "gssencmode is not supported"),
        ("[a]\ntcp_user_timeout=x\n", "invalid tcp_user_timeout value"),
        ("[a]\nmax_protocol_version=2.0\n", "invalid max_protocol_version value"),
      ]:
        writeFile(file, body)
        check want in parseError("service=a", fakeEnv({"PGSERVICEFILE": file}))

  test "a service value that asks for no limit is dropped":
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\ntcp_user_timeout=00\n")
      let cfg = parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": file}))
      check cfg.extraParams.len == 0

  test "an empty service value is read as libpq stores it":
    withTempDir:
      let file = dir / "s.conf"
      let env = fakeEnv({"PGSERVICEFILE": file, "PGGSSENCMODE": "disable"})
      for (body, key) in [
        ("[a]\ngssencmode=\n", "gssencmode"),
        ("[a]\nsslcertmode=\n", "sslcertmode"),
        ("[a]\ntcp_user_timeout=\n", "tcp_user_timeout"),
      ]:
        writeFile(file, body)
        check parseError("service=a host=h", env) ==
          "service file \"" & file & "\", line 2: invalid " & key & " value (len=0)"
      # libpq takes an empty one of these as unset.
      writeFile(file, "[a]\nsslcrl=\nssl_min_protocol_version=\n")
      check parseDsnWith("service=a host=h", env).extraParams.len == 0

  test "lines are trimmed, CRLF too, and a section name matches whole":
    withTempDir:
      writeFile(
        dir / "s.conf",
        "[ab]\r\nhost=wrong\r\n  [a]  \r\n\thost =  spaced \t\r\n  # c\r\nport= 6400\r\n",
      )
      let cfg = parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": dir / "s.conf"}))
      check cfg.host == "spaced"
      check cfg.port == 6400

  test "a zero byte in the section is rejected, elsewhere ignored":
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[x]\nhost=a\0b\n[a]\nhost=ok\n")
      check parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": file})).host == "ok"
      writeFile(file, "[a]\nhost=a\0b\n")
      check "Forbidden zero byte in service file \"" & file & "\", line 2" in
        parseError("service=a", fakeEnv({"PGSERVICEFILE": file}))

  test "lines outside the section are not checked":
    withTempDir:
      writeFile(
        dir / "s.conf", "junk before any section\n[x]\nnot a pair\n[a]\nhost=ok\n"
      )
      check parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": dir / "s.conf"})).host ==
        "ok"

  test "a fault in the string is not blamed on the service's other list":
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\nhost=svchost\nport=6543\n")
      let env = fakeEnv({"PGSERVICEFILE": file})
      # The empty host is the string's, though the service supplied the port.
      check parseError("service=a host=", env) == "Empty host in DSN"
      # The bad port is the string's, though the service supplied the host.
      check parseError("service=a port=nope", env) == "Invalid port in DSN (len=4)"
      # A fault in the service's own list is still named.
      writeFile(file, "[a]\nhost=a,\n")
      check parseError("service=a", fakeEnv({"PGSERVICEFILE": file})) ==
        "service file \"" & file & "\", line 2: Empty host in DSN host list (element #1)"

suite "parseDsn: libpq keywords this client lacks, in the string":
  test "one whose value already holds is dropped, not sent to the server":
    for dsn in [
      "host=h gssencmode=disable krbsrvname=postgres tcp_user_timeout=0",
      "host=h tcp_user_timeout=00", "host=h tcp_user_timeout=+0",
      "host=h tcp_user_timeout=-1", "host=h tcp_user_timeout=' 0 '",
      "postgresql://h/db?tcp_user_timeout=00",
      "host=h fallback_application_name=app sslcertmode=allow",
      "host=h sslcertmode=disable",
      "postgresql://h/db?gssencmode=prefer&ssl_min_protocol_version=TLSv1.2",
      "host=h sslcrl=''",
    ]:
      let cfg = parseDsn(dsn, environment = false)
      check cfg.extraParams.len == 0

  test "one asking for a check this client would not make is rejected":
    check parseError("host=h gssencmode=require", DsnEnv()) ==
      "gssencmode is not supported by this client"

  test "requirepeer sets requirePeer, an empty one outranking the variable":
    let env = fakeEnv({"PGREQUIREPEER": "postgres"})
    check parseDsnWith("host=/run/pg", env).requirePeer == "postgres"
    check parseDsnWith("host=/run/pg requirepeer=pg", env).requirePeer == "pg"
    check parseDsnWith("host=/run/pg requirepeer=", env).requirePeer == ""
    let uri = parseDsn("postgresql:///db?host=/run/pg&requirepeer=pg", false)
    check uri.requirePeer == "pg"
    check uri.extraParams.len == 0
    check initConnConfig(requirePeer = "pg").requirePeer == "pg"

  test "sslcertmode=require sets sslCertRequired, the last value winning":
    check parseDsn("postgresql://h/db?sslcertmode=require", false).sslCertRequired
    for mode in ["allow", "disable"]:
      check not parseDsn("host=h sslcertmode=" & mode, false).sslCertRequired
      check not parseDsn("host=h sslcertmode=require sslcertmode=" & mode, false).sslCertRequired
    let env = fakeEnv({"PGSSLCERTMODE": "require"})
    check parseDsnWith("host=h", env).sslCertRequired
    check not parseDsnWith("host=h sslcertmode=allow", env).sslCertRequired

  test "sslcertmode=require under a mode sending no certificate names its source":
    const fault = "sslcertmode=require needs sslmode of prefer or stronger (got "
    let env = fakeEnv({"PGSSLCERTMODE": "require"})
    for mode in ["disable", "allow"]:
      check parseError("host=h sslmode=" & mode, env) ==
        "PGSSLCERTMODE: " & fault & mode & ")"
      check parseError("host=h sslcertmode=require sslmode=" & mode, DsnEnv()) ==
        fault & mode & ")"
      # No TLS over a Unix socket: `connect` reports that instead.
      check parseDsnWith("host=/tmp sslmode=" & mode, env).sslCertRequired
    check parseError(
      "host=h", fakeEnv({"PGSSLCERTMODE": "require", "PGSSLMODE": "disable"})
    ) == "PGSSLCERTMODE, PGSSLMODE: " & fault & "disable)"

  test "a value libpq refuses too is reported as invalid":
    for (dsn, key) in [
      ("host=h tcp_user_timeout=0x0", "tcp_user_timeout"),
      ("host=h tcp_user_timeout=0_0", "tcp_user_timeout"),
      ("host=h tcp_user_timeout=' '", "tcp_user_timeout"),
      ("host=h tcp_user_timeout=-3000000000", "tcp_user_timeout"),
      ("host=h max_protocol_version=2.0", "max_protocol_version"),
      ("host=h max_protocol_version=3", "max_protocol_version"),
      ("host=h max_protocol_version=3.1", "max_protocol_version"),
      ("host=h sslcertmode=bogus", "sslcertmode"),
      ("host=h ssl_max_protocol_version=TLSv2", "ssl_max_protocol_version"),
      # An empty integer or enum in the string, which libpq stores as "".
      ("host=h sslcertmode=", "sslcertmode"),
      ("host=h tcp_user_timeout=", "tcp_user_timeout"),
      ("host=h max_protocol_version=", "max_protocol_version"),
      ("host=h min_protocol_version=3.1", "min_protocol_version"),
      ("host=h min_protocol_version=", "min_protocol_version"),
      ("host=h min_protocol_version=LATEST", "min_protocol_version"),
    ]:
      let msg = parseError(dsn, DsnEnv())
      check msg.startsWith("invalid " & key & " value (len=")

  test "tcp_user_timeout is not read without a TCP socket with keepalives":
    # libpq parses and sets it only there, so any value goes.
    for dsn in [
      "host=/run/pg,/tmp tcp_user_timeout=1000", "host=/tmp tcp_user_timeout=abc",
      "host=/tmp tcp_user_timeout=", "host=h keepalives=0 tcp_user_timeout=30000",
      "host=h keepalives=0 tcp_user_timeout=abc",
    ]:
      let cfg = parseDsn(dsn, environment = false)
      check cfg.extraParams.len == 0
      check cfg.tcpUserTimeout == 0

  test "tcp_user_timeout is kept for the socket, not sent to the server":
    # A Unix socket listed first does not excuse it: the TCP host may be dialed.
    for dsn in ["host=h tcp_user_timeout=1000", "host=/run/pg,h tcp_user_timeout=1000"]:
      let cfg = parseDsn(dsn, environment = false)
      check cfg.tcpUserTimeout == 1000
      check cfg.extraParams.len == 0
    # libpq clamps a negative value to 0, its default.
    check parseDsn("host=h tcp_user_timeout=-1", environment = false).tcpUserTimeout == 0
    # A malformed value is refused everywhere: libpq parses it first.
    check parseError("host=h tcp_user_timeout=abc", DsnEnv()) ==
      "invalid tcp_user_timeout value (len=3)"

  test "fallback_application_name applies when no application_name is set":
    check parseDsn("host=h fallback_application_name=job", environment = false).applicationName ==
      "job"
    check parseDsn(
      "host=h application_name=app fallback_application_name=job", environment = false
    ).applicationName == "app"
    check parseDsn(
      "host=h application_name='' fallback_application_name=job", environment = false
    ).applicationName == "job"
    check parseDsnWith(
      "host=h fallback_application_name=job", fakeEnv({"PGAPPNAME": "env"})
    ).applicationName == "env"

  test "a differently cased application_name is the same server setting":
    # Sent as a startup parameter, it is still application_name to the server,
    # so neither PGAPPNAME nor a fallback may follow and override it.
    for env in [fakeEnv({"PGAPPNAME": "env"}), DsnEnv()]:
      let cfg = parseDsnWith(
        "host=h Application_Name=billing fallback_application_name=job", env
      )
      check cfg.applicationName == "billing"
      check cfg.extraParams.len == 0
    # The last spelling wins, and an empty one still takes the fallback.
    check parseDsn("host=h application_name=a Application_Name=b", environment = false).applicationName ==
      "b"
    check parseDsn(
      "host=h Application_Name='' fallback_application_name=f", environment = false
    ).applicationName == "f"
    # A service line in another spelling fills it only when the string has none.
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\nApplication_Name=svc\n")
      let env = fakeEnv({"PGSERVICEFILE": file})
      check parseDsnWith("service=a host=h application_name=mine", env).applicationName ==
        "mine"
      check parseDsnWith("service=a host=h", env).applicationName == "svc"

  test "a GUC set twice in different case keeps the last value":
    let cfg = parseDsn("host=h TimeZone=UTC timezone=Asia/Tokyo", environment = false)
    check cfg.extraParams == @[("timezone", "Asia/Tokyo")]

  test "a keyword in another case is not that keyword":
    # libpq matches keywords case-sensitively; SSLMODE is a startup parameter.
    let cfg =
      parseDsn("host=h sslmode=verify-full SSLMODE=require", environment = false)
    check cfg.sslMode == sslVerifyFull
    check cfg.extraParams == @[("SSLMODE", "require")]
    check parseDsn("host=h user=alice USER=bob", environment = false).user == "alice"
    # Nor does it keep the environment from setting the keyword.
    check parseDsnWith("host=h SSLMODE=disable", fakeEnv({"PGSSLMODE": "verify-full"})).sslMode ==
      sslVerifyFull

  test "a later duplicate of a libpq-only keyword wins, as in libpq":
    # Only the last occurrence is evaluated, so an earlier one cannot raise.
    let dup =
      parseDsn("host=h gssencmode=require gssencmode=disable", environment = false)
    check dup.extraParams.len == 0
    # So does any other key: an earlier invalid value is never read.
    check parseDsn("host=h sslmode=bogus sslmode=require", environment = false).sslMode ==
      sslRequire
    check parseDsn("host=h connect_timeout=x connect_timeout=5", environment = false).connectTimeout ==
      seconds(5)
    check parseDsn(
      "host=h ssl_min_protocol_version=TLSv1.3 ssl_min_protocol_version=TLSv1.2",
      environment = false,
    ).extraParams.len == 0
    # The last one can still reject.
    check parseError("host=h gssencmode=disable gssencmode=require", DsnEnv()) ==
      "gssencmode is not supported by this client"
    # The last sslcertmode decides whether a variable's certificate is read.
    withTempDir:
      let cert = dir / "c.pem"
      let key = dir / "k.pem"
      writeFile(cert, "cert")
      writeFile(key, "key")
      setFilePermissions(key, {fpUserRead, fpUserWrite})
      let env = fakeEnv({"PGSSLCERT": cert, "PGSSLKEY": key})
      check parseDsnWith(
        "host=h sslmode=require sslcertmode=disable sslcertmode=allow", env
      ).sslCert.len > 0
      check parseDsnWith(
        "host=h sslmode=require sslcertmode=allow sslcertmode=disable", env
      ).sslCert == ""

  test "a GUC that shares no libpq keyword still goes to the server":
    let cfg = parseDsn("host=h search_path=app", environment = false)
    check cfg.extraParams == @[("search_path", "app")]

proc tlsDir(dir: string): string =
  ## Where libpq's default TLS files sit under `userDirVar(dir)`.
  when defined(windows):
    userDir(dir)
  else:
    dir / ".postgresql"

template withTlsHome(body: untyped) =
  ## A user directory holding `tls`, the default TLS file directory, and an
  ## `env` that points at it.
  withTempDir:
    let tls {.inject.} = tlsDir(dir)
    createDir(tls)
    let env {.inject.} = fakeEnv([userDirVar(dir)])
    body

proc writeKey(path: string, pem = "key") =
  writeFile(path, pem)
  setFilePermissions(path, {fpUserRead, fpUserWrite})

proc crlFileOf(dsn: string, env: DsnEnv, origin = ""): string =
  ## The parsed `sslCrlFile`, or on chronos, which refuses it where a CA is
  ## checked, `origin`'s prefix on that error.
  when hasChronos:
    let msg = parseError(dsn, env)
    check msg.endsWith(
      "sslcrl is not supported by the chronos backend (BearSSL cannot check revocation)"
    )
    check msg.startsWith(origin)
    msg
  else:
    parseDsnWith(dsn, env).sslCrlFile

proc isCrl(got, want: string): bool =
  when hasChronos:
    true # `crlFileOf` checked the refusal
  else:
    got == want

proc defaultOrigin(path: string): string =
  "default file \"" & path & "\": "

suite "parseDsn: libpq's default TLS files":
  test "root.crt is the CA under require and stronger, unread below":
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      for mode in ["disable", "allow", "prefer"]:
        let cfg = parseDsnWith("host=h sslmode=" & mode, env)
        check cfg.sslRootCert == ""
        check not cfg.verifiesServerCert
      for mode in ["require", "verify-ca", "verify-full"]:
        let cfg = parseDsnWith("host=h sslmode=" & mode, env)
        check cfg.sslRootCert == "ca"
        check cfg.verifiesServerCert

  test "a CA set anywhere else wins over root.crt":
    withTlsHome:
      writeFile(tls / "root.crt", "default")
      let other = dir / "other.pem"
      writeFile(other, "other")
      check parseDsnWith("host=h sslmode=verify-ca sslrootcert=" & dsnQuote(other), env).sslRootCert ==
        "other"
      check parseDsnWith(
        "host=h sslmode=verify-ca", fakeEnv([userDirVar(dir), ("PGSSLROOTCERT", other)])
      ).sslRootCert == "other"

  test "without root.crt, verify-full is left to fail at connect and require checks nothing":
    withTlsHome:
      check not fileExists(tls / "root.crt")
      check parseDsnWith("host=h sslmode=verify-full", env).sslRootCert == ""
      let req = parseDsnWith("host=h sslmode=require", env)
      check req.sslRootCert == ""
      check not req.verifiesServerCert

  test "an unusable root.crt names the default file":
    withTlsHome:
      createDir(tls / "root.crt")
      let msg = parseError("host=h sslmode=require", env)
      check msg.startsWith("default file: ")
      check msg.count(tls / "root.crt") == 1
      check parseDsnWith("host=h", env).sslRootCert == "" # prefer: unread

  test "root.crl is the CRL whenever a CA is checked":
    withTlsHome:
      let crl = tls / "root.crl"
      writeFile(crl, "crl")
      # No CA: nothing is checked, or verify-* fails on that at connect.
      for mode in ["prefer", "require", "verify-full"]:
        check parseDsnWith("host=h sslmode=" & mode, env).sslCrlFile == ""
      let ca = dir / "ca.pem"
      writeFile(ca, "ca")
      check crlFileOf(
        "host=h sslmode=require",
        fakeEnv([userDirVar(dir), ("PGSSLROOTCERT", ca)]),
        defaultOrigin(crl),
      )
        .isCrl(crl)
      check crlFileOf(
        "host=h sslmode=verify-full sslrootcert=" & dsnQuote(ca),
        env,
        defaultOrigin(crl),
      )
        .isCrl(crl)
      # An empty sslcrl means the default, as in libpq.
      writeFile(tls / "root.crt", "ca")
      check crlFileOf("host=h sslmode=verify-ca sslcrl=", env, defaultOrigin(crl)).isCrl(
        crl
      )

  test "sslcrl or sslcrldir set anywhere replaces root.crl":
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      writeFile(tls / "root.crl", "crl")
      check crlFileOf("host=h sslmode=require sslcrl=/mine.crl", env).isCrl("/mine.crl")
      check crlFileOf(
        "host=h sslmode=require",
        fakeEnv([userDirVar(dir), ("PGSSLCRL", "/env.crl")]),
        "PGSSLCRL: ",
      )
        .isCrl("/env.crl")
      let dirEnv = fakeEnv([userDirVar(dir), ("PGSSLCRLDIR", "/crls")])
      when hasChronos:
        check parseError("host=h sslmode=require", dirEnv).startsWith(
          "PGSSLCRLDIR: sslcrldir is not supported by the chronos backend"
        )
      else:
        let cfg = parseDsnWith("host=h sslmode=require", dirEnv)
        check cfg.sslCrlDir == "/crls"
        check cfg.sslCrlFile == ""

  test "a refused CRL is blamed on the keyword the error names":
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      let both = fakeEnv([userDirVar(dir), ("PGSSLCRLDIR", "/crls")])
      let got = crlFileOf("host=h sslmode=require sslcrl=/mine.crl", both, "sslcrl ")
      check got.isCrl("/mine.crl")

  test "a CRL that checks nothing parses on both backends":
    for dsn in [
      "host=h sslcrl=/x sslcrldir=/d", "host=h sslmode=require sslcrl=/x sslcrldir=/d",
      "postgresql://h/db?sslmode=disable&sslcrl=/x&sslcrldir=/d",
    ]:
      let cfg = parseDsnWith(dsn, DsnEnv())
      check cfg.sslCrlFile == "/x"
      check cfg.sslCrlDir == "/d"
      check cfg.extraParams.len == 0
    check parseError("host=h sslcrl=/a\0b", DsnEnv()) != ""

  test "sslrootcert=system reads neither root.crt nor root.crl, but the client certificate":
    # libpq loads the default verify paths in place of both root files.
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      writeFile(tls / "root.crl", "crl")
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      for spelling in [
        parseDsnWith("host=h sslrootcert=system", env),
        parseDsnWith("host=h", fakeEnv([userDirVar(dir), ("PGSSLROOTCERT", "system")])),
      ]:
        check spelling.sslRootCertSystem
        check spelling.sslRootCert == ""
        check spelling.sslCrlFile == ""
        check spelling.sslCert == "cert"
        check spelling.sslKey == "key"

  test "postgresql.crt and postgresql.key are the client certificate under prefer and stronger":
    withTlsHome:
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      for mode in ["disable", "allow"]:
        let cfg = parseDsnWith("host=h sslmode=" & mode, env)
        check cfg.sslCert == ""
        check cfg.sslKey == ""
      for mode in ["prefer", "require"]:
        let cfg = parseDsnWith("host=h sslmode=" & mode, env)
        check cfg.sslCert == "cert"
        check cfg.sslKey == "key"
        check not cfg.explicitClientCert
        var own = cfg
        own.sslCert = "own" # set over the default one
        check own.explicitClientCert
      check parseDsnWith("host=h sslcertmode=disable", env).sslCert == ""

  test "a certificate set elsewhere takes the default key, and wins over the default one":
    withTlsHome:
      writeFile(tls / "postgresql.crt", "default")
      writeKey(tls / "postgresql.key")
      let cert = dir / "c.pem"
      writeFile(cert, "cert")
      let own = parseDsnWith("host=h sslcert=" & dsnQuote(cert), env)
      check own.sslCert == "cert"
      check own.sslKey == "key"
      check own.explicitClientCert
      let fromVar =
        parseDsnWith("host=h", fakeEnv([userDirVar(dir), ("PGSSLCERT", cert)]))
      check fromVar.sslCert == "cert"
      check fromVar.sslKey == "key"

  test "a default certificate passes under an sslmode lowered later":
    # As in libpq, which reads it whenever it starts TLS; one set in code still fails.
    withTlsHome:
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      for mode in [sslDisable, sslAllow]:
        var cfg = parseDsnWith("host=h", env)
        cfg.sslMode = mode
        validateClientCertConfig(cfg)
        cfg.sslCert = "own"
        expect PgConfigError:
          validateClientCertConfig(cfg)

  test "a key named elsewhere goes with the default certificate":
    withTempDir:
      let tls = tlsDir(dir)
      createDir(tls)
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      let key = dir / "k.pem"
      writeKey(key, "own")
      let cfg = parseDsnWith("host=h", fakeEnv([userDirVar(dir), ("PGSSLKEY", key)]))
      check cfg.sslCert == "cert"
      check cfg.sslKey == "own"
      # One that is not there is an error, never the default key.
      check parseError(
        "host=h", fakeEnv([userDirVar(dir), ("PGSSLKEY", dir / "missing.key")])
      )
        .startsWith("PGSSLKEY: Cannot read sslkey file")

  test "a file named elsewhere that is not there keeps the default one out":
    withTempDir:
      let tls = tlsDir(dir)
      createDir(tls)
      writeFile(tls / "root.crt", "ca")
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      let missing = dir / "missing.pem"
      let noCert =
        parseDsnWith("host=h", fakeEnv([userDirVar(dir), ("PGSSLCERT", missing)]))
      check noCert.sslCert == ""
      check noCert.sslKey == ""
      let caEnv = fakeEnv([userDirVar(dir), ("PGSSLROOTCERT", missing)])
      let noCa = parseDsnWith("host=h sslmode=require", caEnv)
      check noCa.sslRootCert == ""
      check not noCa.verifiesServerCert
      check parseError("host=h sslmode=verify-ca", caEnv).startsWith(
        "PGSSLROOTCERT: Cannot read sslrootcert file"
      )

  test "a default certificate without its key is a pairing fault naming it":
    withTlsHome:
      writeFile(tls / "postgresql.crt", "cert")
      check parseError("host=h", env) ==
        defaultOrigin(tls / "postgresql.crt") & ClientCertPairingErrorMsg

  test "a key alone, with no default certificate, is still a pairing fault":
    withTlsHome:
      check not fileExists(tls / "postgresql.crt")
      let key = dir / "k.pem"
      writeKey(key)
      check parseError("host=h sslkey=" & dsnQuote(key), env) ==
        ClientCertPairingErrorMsg

  when defined(posix):
    test "a loose default key is refused like any other":
      withTlsHome:
        writeFile(tls / "postgresql.crt", "cert")
        writeFile(tls / "postgresql.key", "key")
        setFilePermissions(
          tls / "postgresql.key", {fpUserRead, fpUserWrite, fpGroupRead}
        )
        check parseError("host=h", env) ==
          "default file: sslkey file has group or world accessible permissions," &
          " refusing to use: " & tls / "postgresql.key"

  when defined(posix):
    test "a default certificate that cannot be stat'ed is none":
      # A HOME this process cannot search, as /root for another user.
      if geteuid() == 0:
        skip() # root searches mode 000
      else:
        withTlsHome:
          writeFile(tls / "postgresql.crt", "cert")
          setFilePermissions(tls, {})
          try:
            check parseDsnWith("host=h sslmode=require", env).sslCert == ""
          finally:
            setFilePermissions(tls, {fpUserRead, fpUserWrite, fpUserExec})

  test "none is read when every host is a Unix socket":
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      writeFile(tls / "root.crl", "crl")
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      let unix = parseDsnWith("host=/run/pg sslmode=require", env)
      check unix.sslRootCert == ""
      check unix.sslCert == ""
      check unix.sslCrlFile == ""
      # A TCP host among them is enough, as for libpq's later attempts.
      check crlFileOf(
        "host=/run/pg,h sslmode=require", env, defaultOrigin(tls / "root.crl")
      )
        .isCrl(tls / "root.crl")

  test "a service file's sslpassword goes with the default key":
    withTlsHome:
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      let file = dir / "service.conf"
      writeFile(file, "[a]\nhost=h\nsslpassword=secret\n")
      let cfg =
        parseDsnWith("service=a", fakeEnv([userDirVar(dir), ("PGSERVICEFILE", file)]))
      check cfg.sslKey == "key"
      check cfg.sslPassword == "secret"

  test "an empty TLS file value means the default file":
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      writeFile(tls / "postgresql.crt", "cert")
      writeKey(tls / "postgresql.key")
      let cfg = parseDsnWith(
        "host=h sslmode=verify-ca sslrootcert='' sslcert='' sslkey=''", env
      )
      check cfg.sslRootCert == "ca"
      check cfg.sslCert == "cert"
      check cfg.sslKey == "key"
      # The string's empty value still keeps the variable out, as in libpq.
      check parseDsnWith(
        "host=h sslmode=verify-ca sslrootcert=''",
        fakeEnv([userDirVar(dir), ("PGSSLROOTCERT", dir / "missing.pem")]),
      ).sslRootCert == "ca"
    let bare = parseDsn(
      "host=h sslmode=verify-ca sslrootcert='' sslcert=''", environment = false
    )
    check bare.sslRootCert == ""
    check bare.sslCert == ""

  test "environment = false reads no default file":
    withTlsHome:
      writeFile(tls / "root.crt", "ca")
      var off = env
      off.enabled = false
      check parseDsnWith("host=h sslmode=require", off).sslRootCert == ""

suite "parseDsn: protocol version":
  test "3.0, 3.2 and latest are read from the string":
    for (dsn, minV, maxV) in [
      ("host=h", pv30, pv30),
      ("host=h max_protocol_version=3.2", pv30, pv32),
      ("host=h max_protocol_version=latest", pv30, high(PgProtocolVersion)),
      ("host=h min_protocol_version=3.0 max_protocol_version=3.0", pv30, pv30),
      ("host=h min_protocol_version=3.2 max_protocol_version=3.2", pv32, pv32),
      ("postgresql://h/db?max_protocol_version=3.2", pv30, pv32),
    ]:
      checkpoint dsn
      let cfg = parseDsn(dsn, environment = false)
      check cfg.minProtocolVersion == minV
      check cfg.maxProtocolVersion == maxV
      check cfg.extraParams.len == 0

  test "a minimum alone above 3.0 lifts the maximum to latest":
    for dsn in ["host=h min_protocol_version=3.2", "host=h min_protocol_version=latest"]:
      let cfg = parseDsn(dsn, environment = false)
      check cfg.minProtocolVersion == pv32
      check cfg.maxProtocolVersion == high(PgProtocolVersion)
    # 3.0 leaves the default cap alone.
    check parseDsn("host=h min_protocol_version=3.0", environment = false).maxProtocolVersion ==
      pv30

  test "the environment and a service file count as given":
    let cfg = parseDsnWith("host=h", fakeEnv({"PGMINPROTOCOLVERSION": "3.2"}))
    check cfg.minProtocolVersion == pv32
    check cfg.maxProtocolVersion == pv32
    check parseDsnWith("host=h", fakeEnv({"PGMAXPROTOCOLVERSION": "latest"})).maxProtocolVersion ==
      pv32
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\nmax_protocol_version=3.2\n")
      let fromService = parseDsnWith("service=a", fakeEnv({"PGSERVICEFILE": file}))
      check fromService.maxProtocolVersion == pv32
      # A maximum from anywhere stops the lift.
      check parseError(
        "service=a min_protocol_version=3.2",
        fakeEnv({"PGSERVICEFILE": file, "PGMAXPROTOCOLVERSION": "3.0"}),
      ) == "" # the service's max wins over the variable
      writeFile(file, "[a]\nmax_protocol_version=3.0\n")
      let msg = parseError(
        "service=a min_protocol_version=3.2", fakeEnv({"PGSERVICEFILE": file})
      )
      check msg.startsWith("service file \"" & file & "\", line 2: ")
      check "min_protocol_version 3.2 is greater than max_protocol_version 3.0" in msg

  test "a minimum above the maximum names where each came from":
    check parseError(
      "host=h min_protocol_version=3.2 max_protocol_version=3.0", DsnEnv()
    ) == "min_protocol_version 3.2 is greater than max_protocol_version 3.0"
    let msg = parseError(
      "host=h max_protocol_version=3.0", fakeEnv({"PGMINPROTOCOLVERSION": "3.2"})
    )
    check msg.startsWith("PGMINPROTOCOLVERSION: ")

  test "a _pq_. startup parameter is rejected with its origin":
    check "protocol extension" in parseError("host=h _pq_.foo=1", DsnEnv())
    check "protocol extension" in parseError("postgresql://h/db?_pq_.foo=1", DsnEnv())
    withTempDir:
      let file = dir / "s.conf"
      writeFile(file, "[a]\n_pq_.x=1\n")
      check parseError("service=a", fakeEnv({"PGSERVICEFILE": file})).startsWith(
        "service file \"" & file & "\", line 2: "
      )

suite "parseDsn: TLS protocol version":
  test "libpq's names are read in any case":
    for (dsn, minV, maxV) in [
      ("host=h", none(SslProtocolVersion), none(SslProtocolVersion)),
      (
        "host=h ssl_max_protocol_version=TLSv1.2",
        none(SslProtocolVersion),
        some(sslTls12),
      ),
      (
        "host=h ssl_max_protocol_version=tlsv1.3",
        none(SslProtocolVersion),
        some(sslTls13),
      ),
      (
        "host=h ssl_min_protocol_version=TLSV1.2",
        some(sslTls12),
        none(SslProtocolVersion),
      ),
      (
        "postgresql://h/db?ssl_max_protocol_version=TLSv1.2",
        none(SslProtocolVersion),
        some(sslTls12),
      ),
      # A minimum below TLS 1.2 is none: the TLS 1.2 floor holds anyway.
      (
        "host=h ssl_min_protocol_version=TLSv1",
        none(SslProtocolVersion),
        none(SslProtocolVersion),
      ),
      (
        "host=h ssl_min_protocol_version=TLSv1.1",
        none(SslProtocolVersion),
        none(SslProtocolVersion),
      ),
      # An empty value is none and replaces an earlier one.
      (
        "host=h ssl_max_protocol_version=TLSv1.2 ssl_max_protocol_version=",
        none(SslProtocolVersion),
        none(SslProtocolVersion),
      ),
      (
        "host=h ssl_min_protocol_version=TLSv1.2 ssl_min_protocol_version=",
        none(SslProtocolVersion),
        none(SslProtocolVersion),
      ),
    ]:
      checkpoint dsn
      let cfg = parseDsn(dsn, environment = false)
      check cfg.sslMinProtocolVersion == minV
      check cfg.sslMaxProtocolVersion == maxV
      check cfg.extraParams.len == 0
    check parseDsnWith("host=h", fakeEnv({"PGSSLMAXPROTOCOLVERSION": "TLSv1.2"})).sslMaxProtocolVersion ==
      some(sslTls12)

  test "only an empty minimum leaves openssl.cnf's in place":
    for (dsn, keeps) in [
      ("host=h", false),
      ("host=h ssl_min_protocol_version=", true),
      ("host=h ssl_min_protocol_version=TLSv1.2 ssl_min_protocol_version=", true),
      ("host=h ssl_min_protocol_version='' ssl_min_protocol_version=TLSv1.2", false),
      ("host=h ssl_min_protocol_version=TLSv1", false),
      ("host=h ssl_max_protocol_version=", false),
    ]:
      checkpoint dsn
      check parseDsn(dsn, environment = false).keepsLibSslMin == keeps

  test "a TLS 1.3 minimum holds only where TLS 1.3 is spoken":
    when hasChronos:
      check parseError("host=h ssl_min_protocol_version=TLSv1.3", DsnEnv()) ==
        "ssl_min_protocol_version TLSv1.3 is not supported by the chronos backend (TLS 1.2 only)"
      check parseError("host=h", fakeEnv({"PGSSLMINPROTOCOLVERSION": "TLSv1.3"}))
        .startsWith("PGSSLMINPROTOCOLVERSION: ")
      # Only the minimum is to blame, not a valid maximum from elsewhere.
      check parseError(
        "host=h ssl_min_protocol_version=TLSv1.3",
        fakeEnv({"PGSSLMAXPROTOCOLVERSION": "TLSv1.3"}),
      ) ==
        "ssl_min_protocol_version TLSv1.3 is not supported by the chronos backend (TLS 1.2 only)"
      # The sslmode keeps it in force too, so its origin is named.
      check parseError(
        "host=h ssl_min_protocol_version=TLSv1.3", fakeEnv({"PGSSLMODE": "require"})
      )
        .startsWith("PGSSLMODE: ")
      # Under allow, so does an authentication that needs TLS.
      const allowDsn = "host=h sslmode=allow ssl_min_protocol_version=TLSv1.3"
      check parseError(allowDsn, fakeEnv({"PGCHANNELBINDING": "require"})).startsWith(
        "PGCHANNELBINDING: "
      )
      check parseError(
        allowDsn,
        fakeEnv({"PGREQUIREAUTH": "scram-sha-256-plus", "PGCHANNELBINDING": "prefer"}),
      )
        .startsWith("PGREQUIREAUTH: ")
      # Not under another sslmode, which negotiates TLS whatever it says.
      check parseError(
        "host=h ssl_min_protocol_version=TLSv1.3",
        fakeEnv({"PGCHANNELBINDING": "require"}),
      )
        .startsWith("ssl_min_protocol_version ")
      # A TCP host anywhere in the list negotiates TLS.
      check parseError(
        "host=/run/postgresql,h ssl_min_protocol_version=TLSv1.3", DsnEnv()
      )
        .endsWith("not supported by the chronos backend (TLS 1.2 only)")
    else:
      check parseDsn("host=h ssl_min_protocol_version=TLSv1.3", environment = false).sslMinProtocolVersion ==
        some(sslTls13)
    # Without TLS the minimum is ignored, as libpq; allow's plaintext attempt
    # comes first and its TLS attempt checks it.
    for mode in ["disable", "allow"]:
      checkpoint mode
      check parseDsnWith(
        "host=h sslmode=" & mode, fakeEnv({"PGSSLMINPROTOCOLVERSION": "TLSv1.3"})
      ).sslMinProtocolVersion == some(sslTls13)
    # A Unix socket never negotiates TLS, whatever the sslmode.
    check parseDsnWith(
      "host=/run/postgresql", fakeEnv({"PGSSLMINPROTOCOLVERSION": "TLSv1.3"})
    ).sslMinProtocolVersion == some(sslTls13)

  test "a maximum below TLS 1.2 is rejected":
    for val in ["TLSv1", "TLSv1.1"]:
      check parseError("host=h ssl_max_protocol_version=" & val, DsnEnv()) ==
        "ssl_max_protocol_version below TLSv1.2 is not supported by this client"

  test "a minimum above the maximum names where each came from":
    # On chronos too: the order is checked before the TLS 1.3 minimum.
    check parseError(
      "host=h ssl_min_protocol_version=TLSv1.3 ssl_max_protocol_version=TLSv1.2",
      DsnEnv(),
    ) ==
      "ssl_min_protocol_version TLSv1.3 is greater than ssl_max_protocol_version TLSv1.2"
    let msg = parseError(
      "host=h ssl_max_protocol_version=TLSv1.2",
      fakeEnv({"PGSSLMINPROTOCOLVERSION": "TLSv1.3"}),
    )
    check msg.startsWith("PGSSLMINPROTOCOLVERSION: ")
    check msg.endsWith("is greater than ssl_max_protocol_version TLSv1.2")

suite "ConnConfig: TLS protocol version checks":
  test "connect-time validation rejects a minimum above the maximum":
    var cfg = ConnConfig(
      host: "h", port: 5432, sslMode: sslPrefer, sslMaxProtocolVersion: some(sslTls12)
    )
    validateConnConfig(cfg)
    cfg.sslMinProtocolVersion = some(sslTls13)
    expect PgConfigError:
      validateConnConfig(cfg)
    cfg.sslMaxProtocolVersion = none(SslProtocolVersion)
    when hasChronos:
      expect PgConfigError:
        validateConnConfig(cfg)
    else:
      validateConnConfig(cfg)
    cfg.sslMode = sslDisable
    validateConnConfig(cfg)
    cfg.sslMode = sslAllow
    validateConnConfig(cfg)
    cfg.sslMode = sslPrefer
    cfg.host = "/run/postgresql"
    validateConnConfig(cfg)

  test "initConnConfig takes both bounds":
    let cfg = initConnConfig(host = "h", sslMaxProtocolVersion = some(sslTls12))
    check cfg.sslMinProtocolVersion.isNone
    check cfg.sslMaxProtocolVersion == some(sslTls12)
    expect PgConfigError:
      discard initConnConfig(
        host = "h",
        sslMinProtocolVersion = some(sslTls13),
        sslMaxProtocolVersion = some(sslTls12),
      )

suite "ConnConfig: protocol version checks":
  test "connect-time validation rejects min above max and _pq_. parameters":
    var cfg = ConnConfig(host: "h", port: 5432, minProtocolVersion: pv32)
    expect PgConfigError:
      validateConnConfig(cfg)
    cfg.maxProtocolVersion = pv32
    validateConnConfig(cfg)
    cfg.extraParams = @[("_pq_.x", "1")]
    expect PgConfigError:
      validateConnConfig(cfg)

  test "initConnConfig takes both bounds":
    let cfg =
      initConnConfig(host = "h", minProtocolVersion = pv32, maxProtocolVersion = pv32)
    check cfg.minProtocolVersion == pv32
    expect PgConfigError:
      discard initConnConfig(host = "h", minProtocolVersion = pv32)
