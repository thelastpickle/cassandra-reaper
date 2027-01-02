#!/bin/sh
# Entrypoint of the test node (make cassandra-up): the image's own, after turning on CQL over TLS
# on port 9142 with a required client certificate. Port 9042 stays plain. /tls is
# internal/management/tlsstore/testdata: the node's certificate is for wrong.example, a name no
# test connects to.
set -eu
yaml=/etc/cassandra/cassandra.yaml
sed -i \
  -e '/^client_encryption_options:/,/^[^ #]/{/^  *#* *\(enabled\|optional\|keystore\|keystore_password\|require_client_auth\|truststore\|truststore_password\|store_type\):/d}' \
  -e '/^client_encryption_options:/a\
    enabled: true\
    optional: false\
    keystore: /tls/wrong.p12\
    keystore_password: changeit\
    store_type: PKCS12\
    require_client_auth: true\
    truststore: /tls/truststore.p12\
    truststore_password: changeit' \
  -e 's/^# *native_transport_port_ssl:.*/native_transport_port_ssl: 9142/' "$yaml"
grep -q '^native_transport_port_ssl: 9142' "$yaml"
exec docker-entrypoint.sh cassandra -f
