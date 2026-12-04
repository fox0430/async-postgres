## Shared helpers for the DSN and connection-string tests.

from std/strutils import replace

proc dsnQuote*(s: string): string =
  ## `s` as a quoted DSN value: a Windows path's backslashes would otherwise
  ## be read as escapes.
  "'" & s.replace("\\", "\\\\").replace("'", "\\'") & "'"
