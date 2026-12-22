#!/usr/bin/env bash
# Regenerates the committed fixtures of the Management API TLS e2e suite with keytool (Java 17+),
# using openssl only to export the server's PEM private key (keytool cannot). Modelled on
# internal/management/tlsstore/testdata/gen.sh. Password: changeit, as tlsstore.Password.
# Validity: 36500 days.
#
# Outputs (all committed, mode 0644 so the image's cassandra user can read the bind mount):
#   ca.pem                       CA the nodes trust for clients and Reaper trusts for servers
#   other-ca.pem                 CA nobody trusts
#   server.pem, server-key.pem   node certificate (CN=cassandra, signed by ca), PKCS8 key
#   global/keystore.jks          client key (CN=reaper-client, signed by ca)     reaper-global
#   global/truststore.jks        trusted ca                                      reaper-global
#   dir/testcluster-*.jks        same content as global/*                        reaper-dir
#   dir/badclient-keystore.jks   client key signed by other-ca                   reaper-badclient
#   dir/badclient-truststore.jks trusted ca                                      reaper-badclient
#   dir/badserver-keystore.jks   client key signed by ca                         reaper-badserver
#   dir/badserver-truststore.jks trusted other-ca only                           reaper-badserver
set -euo pipefail
cd "$(dirname "$0")"

PW=changeit
DAYS=36500
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

rm -f ./*.pem global/*.jks dir/*.jks
mkdir -p global dir

kt() { keytool "$@" -storepass "$PW" -noprompt 2>/dev/null; }

# make_ca NAME CN
make_ca() {
  kt -genkeypair -alias "$1" -keystore "$WORK/$1.p12" -storetype PKCS12 -keypass "$PW" \
    -keyalg RSA -keysize 2048 -validity "$DAYS" -dname "CN=$2" -ext bc:c
  kt -exportcert -rfc -alias "$1" -keystore "$WORK/$1.p12" -file "$1.pem"
}

# make_leaf NAME CN CA EXT...   leaf key in $WORK/NAME.p12 (alias NAME), chain NAME -> CA
make_leaf() {
  local name=$1 cn=$2 ca=$3
  shift 3
  local exts=()
  for e in "$@"; do exts+=(-ext "$e"); done
  kt -genkeypair -alias "$name" -keystore "$WORK/$name.p12" -storetype PKCS12 -keypass "$PW" \
    -keyalg RSA -keysize 2048 -validity "$DAYS" -dname "CN=$cn"
  kt -certreq -alias "$name" -keystore "$WORK/$name.p12" -file "$WORK/$name.csr"
  kt -gencert -alias "$ca" -keystore "$WORK/$ca.p12" -infile "$WORK/$name.csr" \
    -outfile "$WORK/$name.crt" -rfc -validity "$DAYS" "${exts[@]}"
  kt -importcert -alias "$ca" -keystore "$WORK/$name.p12" -file "$ca.pem"
  kt -importcert -alias "$name" -keystore "$WORK/$name.p12" -file "$WORK/$name.crt"
  kt -delete -alias "$ca" -keystore "$WORK/$name.p12"
}

# export_pem NAME OUT   writes OUT.pem (leaf cert) and OUT-key.pem (unencrypted PKCS8 key)
export_pem() {
  kt -exportcert -rfc -alias "$1" -keystore "$WORK/$1.p12" -file "$2.pem"
  openssl pkcs12 -in "$WORK/$1.p12" -passin "pass:$PW" -nocerts -nodes 2>/dev/null |
    openssl pkey -out "$2-key.pem"
}

# keystore NAME OUT   OUT (JKS) holds the single key entry of $WORK/NAME.p12, with its chain
keystore() {
  kt -importkeystore -srckeystore "$WORK/$1.p12" -srcstoretype PKCS12 -srcstorepass "$PW" \
    -destkeystore "$2" -deststoretype JKS -deststorepass "$PW" -destkeypass "$PW"
}

# truststore CA OUT   OUT (JKS) trusts CA.pem only
truststore() {
  kt -importcert -alias "$1" -keystore "$2" -storetype JKS -file "$1.pem"
}

make_ca ca "Reaper TLS e2e CA"
make_ca other-ca "Reaper TLS e2e Other CA"

make_leaf server cassandra ca eku=serverAuth
make_leaf client reaper-client ca eku=clientAuth
make_leaf badclient reaper-client other-ca eku=clientAuth

export_pem server server

keystore client global/keystore.jks
truststore ca global/truststore.jks
keystore client dir/testcluster-keystore.jks
truststore ca dir/testcluster-truststore.jks
keystore badclient dir/badclient-keystore.jks
truststore ca dir/badclient-truststore.jks
keystore client dir/badserver-keystore.jks
truststore other-ca dir/badserver-truststore.jks

chmod 0644 ./*.pem global/*.jks dir/*.jks
