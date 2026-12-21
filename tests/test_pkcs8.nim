## Unit tests for `pg_pkcs8`: PBES2 decryption of keys `openssl pkcs8 -topk8`
## wrote with the passphrase "test".

import std/[base64, strutils, unittest]

import ../async_postgres/pg_pkcs8

const
  Plain =
    "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgVSAgFKHsuvfErB+zTcbT1XAa" &
    "hO0zVO3Hn0eqQ3Hi/SuhRANCAARd3KA9zKWWgf+ELuvOVBU1XLqeEygsiFKB1X+DP32nd0aZ" &
    "wMKZRD8PeTXjxCZCrjYyKGeZcCVDWBQjrGep2RPq"
  Encrypted = {
    "aes-128-cbc, hmacWithSHA1":
      "MIHlMFAGCSqGSIb3DQEFDTBDMCIGCSqGSIb3DQEFDDAVBBDBKJV44D2xupTR0uZUg1+gAgFk" &
      "MB0GCWCGSAFlAwQBAgQQ3xKbjNAeN2KAXSKEy0IOUQSBkFmvGpuRK4mNXbqx1EJZnhL/c88s" &
      "oj/6873fRRoT4SiLP0yT6dTn3ZU+JSVLij9/NKO8Pj6hOEGREw6RhOtEQAKKODJZyxT5OPCa" &
      "aiA2oiaCLPsaHpA/bRg59XMOCuL5w6Mri8J8ZESivCewgrraor+pMUItpecPwP2V1a8PvdGz" &
      "QzoZUw2wFQIDcfgXZm9BZA==",
    "aes-192-cbc, hmacWithSHA224":
      "MIHzMF4GCSqGSIb3DQEFDTBRMDAGCSqGSIb3DQEFDDAjBBCxCEu4+KS8P4zbgspihM6bAgFk" &
      "MAwGCCqGSIb3DQIIBQAwHQYJYIZIAWUDBAEWBBDUY0kdIXc0fm/UuKBi0Zf+BIGQ1PI7PAVZ" &
      "2CMM6JdeFZbOuWc7BNDQx95guD1O5F4c2wcGQH0NJrsqMfPLeUZof6+xZs8+ZcF90fdewnA7" &
      "JHADRgZTDZejOcBzj5CUbqSNsuxp7gK2Sa0VCQnm7Fd5adpQxG0J9QJ/+doGzagOZyrMj++v" &
      "Po0eCCdMrqL6D3Th1TmQtN8ZdAYGZy1IE3Y1cSPm",
    "aes-256-cbc, hmacWithSHA256":
      "MIHzMF4GCSqGSIb3DQEFDTBRMDAGCSqGSIb3DQEFDDAjBBBVRXjzwIyv5Rpztry7RYRSAgFk" &
      "MAwGCCqGSIb3DQIJBQAwHQYJYIZIAWUDBAEqBBDDzmx2kYxSXV8X9aaRe4/8BIGQb2hRQMyy" &
      "s9Qa0p1h6YeFosNfpZzX6WpfxZjlBqyWdlWrlr0+9Q3WEmFi4cY4QLpAo9/PlxDtpxFby01Z" &
      "4gzuS6/1z3eYrqxp9VbarKzX8bRKy8wNZRES8gdrMqFhS4L+ydmv/stDmO5gtO6GhMh+JYIp" &
      "2tO4NaUZ/KofsK5BFPXekqUR4His4TevUzKfRS12",
    "aes-256-cbc, hmacWithSHA384":
      "MIHzMF4GCSqGSIb3DQEFDTBRMDAGCSqGSIb3DQEFDDAjBBBxB1wYzw/Tvm/4A9W0TAnjAgFk" &
      "MAwGCCqGSIb3DQIKBQAwHQYJYIZIAWUDBAEqBBCjQHpqTGfpmzDniXvVi3H6BIGQBClItHVk" &
      "SX4m99LAh1QlTcg6/zoRZIAJPPeDlEKPrzGnGHSNzrJWZGqkKXtGtkVlYnbm4n6mKRj3kjlK" &
      "klg/qMwVKMoV+uq3BJXCEOKd8BeAt8ZetZ0x9xAGqxmeEN4XeolLfCHavcyJqkchaVNiopMR" &
      "h+zk4n90hGZfv25zx6FN+v8MSK7BuVfN8dd7UPxa",
    "aes-128-cbc, hmacWithSHA512":
      "MIHzMF4GCSqGSIb3DQEFDTBRMDAGCSqGSIb3DQEFDDAjBBAP6zzxEnkA85MbAtzPoxbsAgFk" &
      "MAwGCCqGSIb3DQILBQAwHQYJYIZIAWUDBAECBBDF+KXSLAma1qn+miM8camZBIGQhTcL5TkG" &
      "8RLLdS8xuupbb7wE5w38MRY0GOQAFVlNh+8hiK4M/S/v6XvtFcsJKCViAAnMxhNKaqmTEKLu" &
      "162nPKHTdPtSMHBAEOrSrAKFFmk/qxMlXQVL4771uulHD/4lu/ujxLZjLQwg4k7QC5ZfWsr+" &
      "4Bq4XBY7ofzJgz7CiE5Zvs2RYr1TH0H8lum09y7X",
  }
  Unsupported = [
    (
      "3DES",
      "cipher (OID 1.2.840.113549.3.7)",
      "MIHrMFYGCSqGSIb3DQEFDTBJMDEGCSqGSIb3DQEFDDAkBBAQcOKnT08FjKdPWCMW6Mo9AgII" &
        "ADAMBggqhkiG9w0CCQUAMBQGCCqGSIb3DQMHBAjypPfY6C2flASBkPAmN3mEa4FGRBH9BT6U" &
        "AWFiD/YX4mtyd78my5wKnGJ9PJ0LVqybcbOo+DXFX+K9UQoiQ7gioZtzVnmQrgEMkDP1xVjl" &
        "BM0osHqD7haRhajqi563fAh54LccB6U82KHKqdEVRWwOLQiYHc3xkgQfIfz1lwwXVsspL+01" &
        "qcky3YYKQzrPyetantVWnZjEYrzCJg==",
    ),
    (
      "scrypt",
      "key derivation function (OID 1.3.6.1.4.1.11591.4.11)",
      "MIHsMFcGCSqGSIb3DQEFDTBKMCkGCSsGAQQB2kcECzAcBBCvzzZdrUhs8AqGGeSPe3QSAgJA" &
        "AAIBCAIBATAdBglghkgBZQMEASoEEI2N7F68+0GztGtzFvnEre8EgZCFmGSS8BhMcYgb6yY1" &
        "+rv2hu0tRWLBKUuAXWx3MyWg+Vn66ZkzuFBDmmCGD4lb0BQHAFQit/RtRgatNSR0hNYNly7B" &
        "7zGf761+2GPP7q3LrmGTofxWhY+n/TCzC3Ycs3l0XKKsx5NPE/Y+FzpYUVdqeX/CVQQcDYNI" &
        "C6rmaG2S9JKew+Q/dENSnDFo3NRHSMk=",
    ),
    (
      "PBES1",
      "encryption scheme (OID 1.2.840.113549.1.12.1.3)",
      "MIGxMBwGCiqGSIb3DQEMAQMwDgQIlEtwAfs/zwQCAggABIGQl9WOsSpMvOii9iBe7nDaXDzZ" &
        "Lf3IJ/ooB+6gAZk+Kuk+t4a1EkwnZuBQ6RLD+wKtWHhcRcNB2gmQzghCA4XWN3A2Bz7+8tqW" &
        "WsNccQpGbdB8gdXukurjceD5EXVzkXBYpSUFlsZ+D95JP13kIHx7OAv//H0eqm8wxwj2weaP" &
        "Idsqzdb4WwnwOPqAlyATAfm/",
    ),
  ]

proc der(text: string): seq[byte] =
  for c in base64.decode(text):
    result.add(byte(c))

proc failure(data: openArray[byte], passphrase = "test"): string =
  ## Message of the ValueError; "" when it decrypts.
  try:
    discard decryptPkcs8(data, passphrase)
  except ValueError as e:
    return e.msg

suite "PKCS#8 decryption":
  test "every supported cipher and PBKDF2 hash decrypts":
    for (name, text) in Encrypted:
      checkpoint name
      check decryptPkcs8(der(text), "test") == der(Plain)

  test "a wrong passphrase is reported":
    # Enough of them for some to leave valid-looking padding (1 in 256).
    let data = der(Encrypted[0][1])
    for i in 0 ..< 1000:
      check failure(data, "wrong" & $i) == WrongPassphraseMsg

  test "unsupported schemes are named":
    for (name, what, text) in Unsupported:
      checkpoint name
      check failure(der(text)).startsWith("unsupported " & what & " in ")
      check "openssl pkcs8 -topk8 -v2 aes-256-cbc" in failure(der(text))

  test "an unsupported PBKDF2 hash is told which ones are":
    # hmacWithSHA512 (arc 11) turned into hmacWithSHA512-256 (arc 13).
    var data = der(Encrypted[4][1])
    let hmacSha512 = @[byte 0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x02, 0x0B]
    var at = 0
    while data[at ..< at + hmacSha512.len] != hmacSha512:
      inc at
    data[at + hmacSha512.high] = 13
    let msg = failure(data)
    check msg.startsWith("unsupported PBKDF2 hash (OID 1.2.840.113549.2.13) in ")
    check "HMAC-SHA1, SHA224, SHA256, SHA384 or SHA512" in msg

  test "truncated or altered input raises ValueError only":
    let data = der(Encrypted[2][1])
    for n in 0 ..< data.len:
      check failure(data[0 ..< n]).len > 0
    # Altered bytes before the ciphertext may still decrypt (the IV's), but must
    # not raise a Defect. The iteration count (51..53) is left alone: a huge one
    # is valid and slow.
    for i in 0 ..< 99:
      if i in 51 .. 53:
        continue
      for flip in [0x01'u8, 0x80, 0xFF]:
        var altered = data
        altered[i] = altered[i] xor flip
        discard failure(altered)
