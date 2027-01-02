#!/usr/bin/env bash
# Regenerates the committed test stores with keytool (Java 17+) the way an operator would, and
# uses openssl only to export PEM private keys (keytool cannot). Password: changeit, as
# HttpManagementConnectionFactory.KEYSTORE_PASSWORD. Validity: 36500 days.
#
# Outputs (all committed):
#   ca.pem, other-ca.pem                 CA certificates
#   keystore.jks, keystore.p12           client key (CN=reaper-client, signed by ca) + trusted ca
#   truststore.jks, truststore.p12       trusted ca only
#   other-truststore.jks                 trusted other-ca only (reload test)
#   server.pem/server-key.pem            server cert for 127.0.0.1, signed by ca
#   wrong.pem/wrong-key.pem              server cert for wrong.example, signed by ca
#   wrong.p12                            the same key and chain, the keystore of the Cassandra test
#                                        node (make cassandra-up)
#   other-server.pem/other-server-key.pem  server cert for 127.0.0.1, signed by other-ca
#   client.pem/client-key.pem            the client key entry as PEM (cert-manager-style stores are
#                                        built from it in certmanager_test.go)
set -euo pipefail
cd "$(dirname "$0")"

PW=changeit
DAYS=36500
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

rm -f ./*.jks ./*.p12 ./*.pem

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

# export_pem NAME OUT   writes OUT.pem (leaf cert) and OUT-key.pem (unencrypted key)
export_pem() {
  kt -exportcert -rfc -alias "$1" -keystore "$WORK/$1.p12" -file "$2.pem"
  openssl pkcs12 -in "$WORK/$1.p12" -passin "pass:$PW" -nocerts -nodes 2>/dev/null |
    openssl pkey -out "$2-key.pem"
}

make_ca ca "Reaper Test CA"
make_ca other-ca "Reaper Other Test CA"

make_leaf server 127.0.0.1 ca san=ip:127.0.0.1 eku=serverAuth
make_leaf wrong wrong.example ca san=dns:wrong.example eku=serverAuth
make_leaf other-server 127.0.0.1 other-ca san=ip:127.0.0.1 eku=serverAuth
make_leaf client reaper-client ca eku=clientAuth

export_pem server server
export_pem wrong wrong
export_pem other-server other-server
openssl pkcs12 -export -name node -in wrong.pem -inkey wrong-key.pem -certfile ca.pem \
  -passout "pass:$PW" -out wrong.p12
export_pem client client

# Keystores: the client key entry (alias client) plus the CA as a trusted entry (alias ca).
for type in JKS PKCS12; do
  ext=jks
  [ "$type" = PKCS12 ] && ext=p12
  kt -importkeystore -srckeystore "$WORK/client.p12" -srcstoretype PKCS12 -srcstorepass "$PW" \
    -destkeystore "keystore.$ext" -deststoretype "$type" -deststorepass "$PW" -destkeypass "$PW"
  kt -importcert -alias ca -keystore "keystore.$ext" -storetype "$type" -file ca.pem
  kt -importcert -alias ca -keystore "truststore.$ext" -storetype "$type" -file ca.pem
done
kt -importcert -alias ca -keystore other-truststore.jks -storetype JKS -file other-ca.pem
