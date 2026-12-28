#!/usr/bin/env bash
# Builds the connector test stores with keytool (Java 17) from the certificates and keys in
# ../../../management/tlsstore/testdata, the ones the server TLS tests already use. openssl only
# wraps a PEM key and certificate into a PKCS12 file for keytool to import. Every store's
# password is changeit, except where the name says otherwise (see README.md).
set -euo pipefail
cd "$(dirname "$0")"

PW=changeit
SRC=../../../management/tlsstore/testdata
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

rm -f ./*.jks ./*.p12 ./*.pem

kt() { keytool "$@" -noprompt 2>/dev/null; }

# p12 NAME ALIAS: a PKCS12 file in $WORK holding NAME's key and certificate under ALIAS.
p12() {
  openssl pkcs12 -export -in "$SRC/$1.pem" -inkey "$SRC/$1-key.pem" -name "$2" \
    -passout "pass:$PW" -out "$WORK/$2.p12" -keypbe AES-256-CBC -certpbe AES-256-CBC -macalg sha256
}
# import ALIAS STORE TYPE: copies $WORK/ALIAS.p12's entry into STORE.
import() {
  kt -importkeystore -srckeystore "$WORK/$1.p12" -srcstoretype PKCS12 -srcstorepass "$PW" \
    -destkeystore "$2" -deststoretype "$3" -deststorepass "$PW" -destkeypass "$PW"
}
trust() { kt -importcert -alias ca -file "$SRC/ca.pem" -keystore "$1" -storetype "$2" -storepass "$PW"; }

p12 server server
p12 wrong wrong
# key-order-*: which key Java serves without certAlias. order1: wrong.example as key1 (imported
# first), 127.0.0.1 as alpha. order2: 127.0.0.1 as key2 (imported first), wrong.example as alpha.
# order3: wrong.example as alpha (imported first), 127.0.0.1 as key2.
p12a() { openssl pkcs12 -export -in "$SRC/$1.pem" -inkey "$SRC/$1-key.pem" -name "$2" \
  -passout "pass:$PW" -out "$WORK/$3.p12" -keypbe AES-256-CBC -certpbe AES-256-CBC -macalg sha256; }
p12a wrong key1 o1a; p12a server alpha o1b
p12a server key2 o2a; p12a wrong alpha o2b
p12a wrong alpha o3a; p12a server key2 o3b
for type in JKS PKCS12; do
  ext=jks
  [ "$type" = PKCS12 ] && ext=p12
  # server.*: the 127.0.0.1 key (alias server) only.
  import server "server.$ext" "$type"
  # server-ca.*: the 127.0.0.1 key plus the CA as a trusted entry (alias ca).
  import server "server-ca.$ext" "$type"
  trust "server-ca.$ext" "$type"
  # two-keys.*: the 127.0.0.1 key (alias server), the wrong.example key (alias wrong), and ca.
  import server "two-keys.$ext" "$type"
  import wrong "two-keys.$ext" "$type"
  trust "two-keys.$ext" "$type"
  import o1a "key-order1.$ext" "$type"
  import o1b "key-order1.$ext" "$type"
  import o2a "key-order2.$ext" "$type"
  import o2b "key-order2.$ext" "$type"
  import o3a "key-order3.$ext" "$type"
  import o3b "key-order3.$ext" "$type"
done

# upper-alias.p12: openssl's PKCS12 of the 127.0.0.1 key with the friendly name "Server-Upper".
openssl pkcs12 -export -in "$SRC/server.pem" -inkey "$SRC/server-key.pem" -name Server-Upper \
  -passout "pass:$PW" -out upper-alias.p12 -keypbe AES-256-CBC -certpbe AES-256-CBC -macalg sha256

# untrusted-client.pem/-key.pem: a self-signed client certificate no test store trusts.
openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj /CN=untrusted-client \
  -addext extendedKeyUsage=clientAuth -keyout untrusted-client-key.pem -out untrusted-client.pem 2>/dev/null
