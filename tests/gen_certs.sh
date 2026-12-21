#!/bin/bash
# Generate test CA and server certificates for TLS E2E tests.
# Output: tests/certs/ (CORE and DERIVED below)
#
# The server certificate has SAN entries for DNS:localhost and IP:127.0.0.1,
# enabling both sslVerifyCa (IP) and sslVerifyFull (hostname) testing.
# Existing files are reused unless REGENERATE=1.

set -Eeuo pipefail # -E: subshells keep the ERR trap

# openssl's stderr is discarded below, so name the command that failed.
trap 'echo "error: gen_certs.sh line ${LINENO}: ${BASH_COMMAND}" >&2' ERR

# Git Bash on Windows rewrites arguments that look like POSIX paths before
# running a native openssl, turning `-subj "/CN=..."` into a Windows path.
# Exempt only the subjects so the file paths are still converted.
export MSYS2_ARG_CONV_EXCL="/CN="

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
CERT_DIR="${SCRIPT_DIR}/certs"
mkdir -p "${CERT_DIR}"

# Rebuilding invalidates a running server's copy, so only when one is missing
# or REGENERATE=1.
CORE=(
  ca.crt
  server.crt
  server.key
  wrong_ca.crt
  wrong_ca.key
)

# Filled in individually without touching the core.
DERIVED=(
  encrypted.key
  server.enc.key
  ca.trusted.crt
  wrong_ca.rsa.key
  ec.key
  wildcard_ca.crt
  wildcard.crt
  crl_ca.crt
  crl_server.crt
  crl_good.pem
  crl_revoked.pem
  crl_expired.pem
  crl_chain.crt
  crl_inter.pem
  crl_inter_revoked.pem
)

# DERIVED fixtures built from CORE files, stale once the core is rebuilt.
CORE_DEPENDENT=(
  server.enc.key
  ca.trusted.crt
  wrong_ca.rsa.key
  wildcard_ca.crt
  wildcard.crt
  crl_ca.crt
  crl_server.crt
  crl_good.pem
  crl_revoked.pem
  crl_expired.pem
  crl_chain.crt
  crl_inter.pem
  crl_inter_revoked.pem
)

all_present() {
  local name
  for name in "$@"; do
    if [[ ! -f "${CERT_DIR}/${name}" ]]; then
      return 1
    fi
  done
  return 0
}

if [[ "${REGENERATE:-}" != "1" ]] && all_present "${CORE[@]}" "${DERIVED[@]}"; then
  echo "Using existing certificates in ${CERT_DIR}."
  exit 0
fi

if [[ "${REGENERATE:-}" == "1" ]] || ! all_present "${CORE[@]}"; then
  # --- CA ---
  openssl req -new -x509 -nodes \
    -days 3650 \
    -keyout "${CERT_DIR}/ca.key" \
    -out "${CERT_DIR}/ca.crt" \
    -subj "/CN=Test CA" \
    2>/dev/null

  # --- Server key + CSR ---
  openssl req -new -nodes \
    -keyout "${CERT_DIR}/server.key" \
    -out "${CERT_DIR}/server.csr" \
    -subj "/CN=localhost" \
    2>/dev/null

  # --- Sign server cert with CA (SAN: DNS:localhost, IP:127.0.0.1) ---
  # A file, not process substitution: a native Windows openssl cannot open
  # Git Bash's /dev/fd pipe.
  printf "subjectAltName=DNS:localhost,IP:127.0.0.1\n" >"${CERT_DIR}/server.ext"
  openssl x509 -req \
    -in "${CERT_DIR}/server.csr" \
    -CA "${CERT_DIR}/ca.crt" \
    -CAkey "${CERT_DIR}/ca.key" \
    -CAcreateserial \
    -days 3650 \
    -out "${CERT_DIR}/server.crt" \
    -extfile "${CERT_DIR}/server.ext" \
    2>/dev/null

  # PostgreSQL requires server.key to be readable only by owner
  chmod 600 "${CERT_DIR}/server.key"

  # --- Wrong CA (for negative testing) ---
  openssl req -new -x509 -nodes \
    -days 3650 \
    -keyout "${CERT_DIR}/wrong_ca.key" \
    -out "${CERT_DIR}/wrong_ca.crt" \
    -subj "/CN=Wrong CA" \
    2>/dev/null

  chmod 600 "${CERT_DIR}/ca.key" "${CERT_DIR}/wrong_ca.key"

  # REGENERATE=1 rebuilds every fixture; otherwise only those tied to the core.
  if [[ "${REGENERATE:-}" == "1" ]]; then
    stale=("${DERIVED[@]}")
  else
    stale=("${CORE_DEPENDENT[@]}")
  fi
  for name in "${stale[@]}"; do
    rm -f "${CERT_DIR}/${name}"
  done
fi

# --- Passphrase-protected client key (password: test) ---
# The password is a fixed test value; the key is never validated against a CA.
if [[ ! -f "${CERT_DIR}/encrypted.key" ]]; then
  openssl genrsa -aes256 -passout pass:test \
    -out "${CERT_DIR}/encrypted.key" 2048 \
    2>/dev/null
  chmod 600 "${CERT_DIR}/encrypted.key"
fi

# The key of server.crt under the same password: a pair that loads. The cipher
# is spelled out since LibreSSL defaults to PBES1, which chronos cannot read.
if [[ ! -f "${CERT_DIR}/server.enc.key" ]]; then
  openssl pkcs8 -topk8 -v2 aes-256-cbc -passout pass:test \
    -in "${CERT_DIR}/server.key" -out "${CERT_DIR}/server.enc.key" \
    2>/dev/null
  chmod 600 "${CERT_DIR}/server.enc.key"
fi

# --- Legacy PEM banners (TRUSTED CERTIFICATE, PKCS#1, SEC1) ---
if [[ ! -f "${CERT_DIR}/ca.trusted.crt" ]]; then
  openssl x509 -in "${CERT_DIR}/ca.crt" -trustout -addtrust serverAuth \
    -out "${CERT_DIR}/ca.trusted.crt"
fi

if [[ ! -f "${CERT_DIR}/wrong_ca.rsa.key" ]]; then
  # -traditional is OpenSSL 3.x only; 1.1.1 and LibreSSL emit PKCS#1 by default.
  if ! openssl rsa -in "${CERT_DIR}/wrong_ca.key" -traditional \
    -out "${CERT_DIR}/wrong_ca.rsa.key" 2>/dev/null; then
    openssl rsa -in "${CERT_DIR}/wrong_ca.key" -out "${CERT_DIR}/wrong_ca.rsa.key" 2>/dev/null
  fi
  if ! grep -q "BEGIN RSA PRIVATE KEY" "${CERT_DIR}/wrong_ca.rsa.key"; then
    echo "error: openssl did not produce a PKCS#1 wrong_ca.rsa.key" >&2
    rm -f "${CERT_DIR}/wrong_ca.rsa.key"
    exit 1
  fi
  chmod 600 "${CERT_DIR}/wrong_ca.rsa.key"
fi

if [[ ! -f "${CERT_DIR}/ec.key" ]]; then
  openssl ecparam -name prime256v1 -genkey -noout \
    -out "${CERT_DIR}/ec.key"
  chmod 600 "${CERT_DIR}/ec.key"
fi

# --- Wildcard SANs on server.key: a partial label and a whole label ---
# Signed by a CA of its own: ca.key may be absent where only ca.crt was kept
# (e.g. certs copied from another checkout), and a new main CA would no longer
# match the server's copy.
if [[ ! -f "${CERT_DIR}/wildcard.crt" || ! -f "${CERT_DIR}/wildcard_ca.crt" ]]; then
  openssl req -new -x509 -nodes \
    -days 3650 \
    -keyout "${CERT_DIR}/wildcard_ca.key" \
    -out "${CERT_DIR}/wildcard_ca.crt" \
    -subj "/CN=Wildcard Test CA" \
    2>/dev/null
  openssl req -new -key "${CERT_DIR}/server.key" \
    -out "${CERT_DIR}/wildcard.csr" \
    -subj "/CN=wildcard" \
    2>/dev/null
  printf "subjectAltName=DNS:f*.partial.example,DNS:*.full.example\n" \
    >"${CERT_DIR}/wildcard.ext"
  openssl x509 -req \
    -in "${CERT_DIR}/wildcard.csr" \
    -CA "${CERT_DIR}/wildcard_ca.crt" \
    -CAkey "${CERT_DIR}/wildcard_ca.key" \
    -CAcreateserial \
    -days 3650 \
    -out "${CERT_DIR}/wildcard.crt" \
    -extfile "${CERT_DIR}/wildcard.ext" \
    2>/dev/null
fi

# --- CRLs over a certificate on server.key, by a CA of its own (as above) ---
if ! all_present crl_ca.crt crl_server.crt crl_good.pem crl_revoked.pem crl_expired.pem \
  crl_chain.crt crl_inter.pem crl_inter_revoked.pem; then
  # `openssl ca` keeps its database in files the config names: relative paths,
  # so a native Windows openssl can open them.
  crl_work="${CERT_DIR}/crl_work"
  rm -rf "${crl_work}"
  mkdir "${crl_work}"
  (
    cd "${crl_work}"
    openssl req -new -x509 -nodes \
      -days 3650 \
      -keyout ca.key \
      -out ../crl_ca.crt \
      -subj "/CN=CRL Test CA" \
      2>/dev/null
    openssl req -new -key ../server.key \
      -out server.csr \
      -subj "/CN=localhost" \
      2>/dev/null
    printf "subjectAltName=DNS:localhost,IP:127.0.0.1\n" >server.ext
    openssl x509 -req \
      -in server.csr \
      -CA ../crl_ca.crt \
      -CAkey ca.key \
      -CAcreateserial \
      -days 3650 \
      -out ../crl_server.crt \
      -extfile server.ext \
      2>/dev/null
    printf "[ca]\ndefault_ca=db\n[db]\ndatabase=index.txt\ndefault_md=sha256\n" >ca.cnf
    : >index.txt
    ca=(openssl ca -config ca.cnf -keyfile ca.key -cert ../crl_ca.crt)
    "${ca[@]}" -gencrl -crldays 3650 -out ../crl_good.pem 2>/dev/null
    "${ca[@]}" -gencrl -crlsec 1 -out ../crl_expired.pem 2>/dev/null
    "${ca[@]}" -revoke ../crl_server.crt 2>/dev/null
    "${ca[@]}" -gencrl -crldays 3650 -out ../crl_revoked.pem 2>/dev/null

    # The same server name under an intermediate CA of that root.
    openssl req -new -nodes \
      -keyout inter.key \
      -out inter.csr \
      -subj "/CN=CRL Test Intermediate CA" \
      2>/dev/null
    printf "basicConstraints=critical,CA:TRUE\n" >inter.ext
    openssl x509 -req \
      -in inter.csr \
      -CA ../crl_ca.crt \
      -CAkey ca.key \
      -CAcreateserial \
      -days 3650 \
      -out inter.crt \
      -extfile inter.ext \
      2>/dev/null
    openssl x509 -req \
      -in server.csr \
      -CA inter.crt \
      -CAkey inter.key \
      -CAcreateserial \
      -days 3650 \
      -out leaf.crt \
      -extfile server.ext \
      2>/dev/null
    cat leaf.crt inter.crt >../crl_chain.crt
    printf "[ca]\ndefault_ca=db\n[db]\ndatabase=inter.txt\ndefault_md=sha256\n" >inter.cnf
    : >inter.txt
    openssl ca -config inter.cnf -keyfile inter.key -cert inter.crt \
      -gencrl -crldays 3650 -out ../crl_inter.pem 2>/dev/null
    "${ca[@]}" -revoke inter.crt 2>/dev/null
    "${ca[@]}" -gencrl -crldays 3650 -out ../crl_inter_revoked.pem 2>/dev/null
  )
  rm -rf "${crl_work}"
  sleep 2 # let crl_expired.pem expire
fi

# Clean up intermediates
rm -f "${CERT_DIR}/server.csr" "${CERT_DIR}/server.ext" "${CERT_DIR}/ca.srl" \
  "${CERT_DIR}/wildcard.csr" "${CERT_DIR}/wildcard.ext" \
  "${CERT_DIR}/wildcard_ca.key" "${CERT_DIR}/wildcard_ca.srl" \
  "${CERT_DIR}/crl_ca.srl"

echo "Certificates generated in ${CERT_DIR}:"
ls -la "${CERT_DIR}"
