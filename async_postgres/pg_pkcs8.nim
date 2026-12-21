## Decryption of passphrase-protected PKCS#8 keys (``ENCRYPTED PRIVATE KEY``),
## which BearSSL cannot read. Not re-exported by ``async_postgres``.

import pkg/nimcrypto/[bcmode, hmac, pbkdf2, rijndael, sha, sha2]
import pkg/nimcrypto/utils as ncutils

import pg_der

const
  Pbes2Oid = @[byte 0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x05, 0x0D]
  Pbkdf2Oid = @[byte 0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x05, 0x0C]
  HmacOidPrefix = @[byte 0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x02]
    ## rsadsi digestAlgorithm; hmacWithSHA1 is 7, SHA224..SHA512 are 8..11.
  AesOidPrefix = @[byte 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x01]
    ## NIST aes; the CBC modes are 2 (128), 22 (192) and 42 (256).
  AesBlockSize = 16

  EncryptedKeyMsg* =
    "client private key is passphrase-protected; set sslPassword (sslpassword in a DSN)"

  WrongPassphraseMsg* =
    "could not decrypt client private key: wrong passphrase or corrupt key"

  MalformedMsg = "malformed ENCRYPTED PRIVATE KEY block"

type Pbes2Params = object
  salt, iv, encrypted: seq[byte]
  iterations: int
  prf: byte ## Last arc of the HMAC OID
  keyLen: int

proc malformed() {.noreturn, raises: [ValueError].} =
  raise newException(ValueError, MalformedMsg)

proc enter(
    der: openArray[byte], pos: var int, tag: byte, limit: int
): int {.raises: [ValueError].} =
  ## End of the `tag` element at `pos`, which moves to its content.
  let len = derElement(der, pos, tag, limit)
  if len < 0:
    malformed()
  pos + len

proc take(
    der: openArray[byte], pos: var int, tag: byte, limit: int
): seq[byte] {.raises: [ValueError].} =
  ## Content of the `tag` element at `pos`, which moves past it.
  let last = enter(der, pos, tag, limit)
  result = @(der.toOpenArray(pos, last - 1))
  pos = last

proc takePositiveInt(
    der: openArray[byte], pos: var int, limit: int
): int {.raises: [ValueError].} =
  let body = take(der, pos, 0x02, limit)
  if body.len notin 1 .. 4 or body[0] >= 0x80:
    malformed()
  for b in body:
    result = (result shl 8) or int(b)
  if result == 0:
    malformed()

proc unsupported(what: string, oid: seq[byte]) {.noreturn, raises: [ValueError].} =
  raise newException(
    ValueError,
    "unsupported " & what & " (OID " & oidText(oid) &
      ") in ENCRYPTED PRIVATE KEY block; only PBES2 with PBKDF2 (HMAC-SHA1, " &
      "SHA224, SHA256, SHA384 or SHA512) and AES-CBC is supported; convert it with `openssl pkcs8 -topk8 -v2 aes-256-cbc`",
  )

proc parsePbes2(der: openArray[byte]): Pbes2Params {.raises: [ValueError].} =
  ## EncryptedPrivateKeyInfo (RFC 5958) holding PBES2-params (RFC 8018).
  var pos = 0
  let topEnd = enter(der, pos, 0x30, der.len)
  let algEnd = enter(der, pos, 0x30, topEnd)
  let scheme = take(der, pos, 0x06, algEnd)
  if scheme != Pbes2Oid:
    unsupported("encryption scheme", scheme)
  let paramsEnd = enter(der, pos, 0x30, algEnd)

  let kdfEnd = enter(der, pos, 0x30, paramsEnd)
  let kdf = take(der, pos, 0x06, kdfEnd)
  if kdf != Pbkdf2Oid:
    unsupported("key derivation function", kdf)
  let kdfParamsEnd = enter(der, pos, 0x30, kdfEnd)
  result.salt = take(der, pos, 0x04, kdfParamsEnd)
  result.iterations = takePositiveInt(der, pos, kdfParamsEnd)
  var statedKeyLen = 0 # optional
  if pos < kdfParamsEnd and der[pos] == 0x02:
    statedKeyLen = takePositiveInt(der, pos, kdfParamsEnd)
  result.prf = 7 # DEFAULT hmacWithSHA1
  if pos < kdfParamsEnd:
    let prfEnd = enter(der, pos, 0x30, kdfParamsEnd)
    let prf = take(der, pos, 0x06, prfEnd)
    if prf.len != HmacOidPrefix.len + 1 or prf[0 ..^ 2] != HmacOidPrefix or
        prf[^1] notin {7'u8 .. 11'u8}:
      unsupported("PBKDF2 hash", prf)
    result.prf = prf[^1]

  pos = kdfEnd
  let cipherEnd = enter(der, pos, 0x30, paramsEnd)
  let cipher = take(der, pos, 0x06, cipherEnd)
  if cipher.len == AesOidPrefix.len + 1 and cipher[0 ..^ 2] == AesOidPrefix:
    case cipher[^1]
    of 2:
      result.keyLen = 16
    of 22:
      result.keyLen = 24
    of 42:
      result.keyLen = 32
    else:
      discard
  if result.keyLen == 0:
    unsupported("cipher", cipher)
  result.iv = take(der, pos, 0x04, cipherEnd)

  pos = algEnd
  result.encrypted = take(der, pos, 0x04, topEnd)
  if result.iv.len != AesBlockSize or result.encrypted.len == 0 or
      result.encrypted.len mod AesBlockSize != 0 or statedKeyLen notin [
    0, result.keyLen
  ]:
    malformed()

proc deriveKey(p: Pbes2Params, passphrase: string): seq[byte] =
  template derive(hash: typedesc): seq[byte] =
    hash.pbkdf2(passphrase, p.salt, p.iterations, p.keyLen)

  case p.prf
  of 8:
    derive(sha224)
  of 9:
    derive(sha256)
  of 10:
    derive(sha384)
  of 11:
    derive(sha512)
  else:
    derive(sha1)

proc decryptPkcs8*(
    der: openArray[byte], passphrase: string
): seq[byte] {.raises: [ValueError].} =
  ## The PrivateKeyInfo DER inside the EncryptedPrivateKeyInfo ``der``. Runs
  ## the key derivation synchronously, for as many iterations as ``der`` asks.
  ## The caller wipes the result.
  let p = parsePbes2(der)
  var key = deriveKey(p, passphrase)
  defer:
    ncutils.burnMem(key)
  var plain = newSeq[byte](p.encrypted.len)

  template decryptWith(cipher: typedesc) =
    var ctx: CBC[cipher]
    ctx.init(key, p.iv)
    ctx.decrypt(p.encrypted, plain)
    ctx.clear()

  case p.keyLen
  of 16:
    decryptWith(aes128)
  of 24:
    decryptWith(aes192)
  else:
    decryptWith(aes256)

  # A wrong passphrase leaves random bytes: 1 in 256 passes for padding, so the
  # outer SEQUENCE must also fill what is left.
  let pad = int(plain[^1])
  var ok = pad in 1 .. AesBlockSize
  if ok:
    for i in plain.len - pad ..< plain.len:
      ok = ok and int(plain[i]) == pad
  if ok:
    plain.setLen(plain.len - pad)
    var pos = 0
    let len = derElement(plain, pos, 0x30, plain.len)
    ok = len >= 0 and pos + len == plain.len
  if not ok:
    ncutils.burnMem(plain)
    raise newException(ValueError, WrongPassphraseMsg)
  plain
