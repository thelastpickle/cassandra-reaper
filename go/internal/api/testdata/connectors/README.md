# Connector and HTTPS captures (CFG-08)

Each `<case>.yaml` is the configuration given to the Java oracle (the master jar built from
`86623305`, Dropwizard 5.0.2, Jetty 12.1.10, JDK 17, macOS), run from this directory as
`java -jar cassandra-reaper-5.3.0-SNAPSHOT.jar server <case>.yaml`. `<case>.out` is what
happened: `startup: UP` with the connector lines, or `startup: EXITED` with the error; then the
probes:

- `s_client SNI <name>`: the subject of the certificate served to
  `openssl s_client -connect 127.0.0.1:18443 -servername <name>` (`none`: `-noservername`);
  `no certificate` means the handshake failed.
- `curl …`: `curl -sk https://127.0.0.1:18443/ping` without a client certificate, with
  `client.pem` (signed by the test CA), and with `untrusted-client.pem` (self-signed): the
  status (`000` when the TLS handshake failed) and curl's exit code.

`multi.out` probes every connector over HTTP(S) instead, and on another local address of the
host (shown as `<other local address>`).

## Stores

Built by `gen.sh` (keytool) from the certificates in `../../../management/tlsstore/testdata`.
Every password is `changeit`.

| File | Entries (alias: content) |
|---|---|
| `server.jks`, `server.p12` | `server`: key for 127.0.0.1 (signed by the test CA) |
| `server-ca.jks`, `server-ca.p12` | `server`, and `ca`: the test CA as a trusted entry |
| `two-keys.jks`, `two-keys.p12` | `server`, `wrong`: key for wrong.example, and `ca` |
| `key-order1.*` | `key1`: wrong.example (imported first), `alpha`: 127.0.0.1 |
| `key-order2.*` | `key2`: 127.0.0.1 (imported first), `alpha`: wrong.example |
| `key-order3.*` | `alpha`: wrong.example (imported first), `key2`: 127.0.0.1 |
| `upper-alias.p12` | `server-upper` (written by openssl as `Server-Upper`): key for 127.0.0.1 |
| `untrusted-client.pem`, `-key.pem` | a self-signed client certificate no store trusts |

## What the captures show

- Connectors start in list order, application ones first; a failed bind (`same-port`,
  `same-port-admin`) stops the start before any connector logs `Started`, and the error is
  `Failed to bind to /127.0.0.1:18080` (`Address already in use`).
- `keyStoreType` does not have to match the file: JKS read as PKCS12 and PKCS12 read as JKS both
  serve (`jks-as-pkcs12`, `pkcs12-as-jks`; JDK 17's `keystore.type.compat`).
- Key selection (`alias-*`, `two-keys-*`, `key-order*`): an SNI name that a key entry's
  certificate matches (Jetty's `X509.matches`: DNS names and IP addresses, and the CN, which
  Jetty always adds) selects that entry, even over `certAlias`. Otherwise `certAlias` selects the entry
  with exactly that alias (`WRONG` matches nothing), and a missing alias or a trusted-certificate
  alias serves no certificate: the server starts, and the handshake fails. Without `certAlias`,
  the JDK's SunX509 key manager picks the first alias in `java.util.HashMap` order (not
  alphabetical, not file order: `key-order1` serves `key1`, `key-order2` and `key-order3` serve
  `key2`). With a single key, Jetty does no SNI selection: `alias-mixed-case-asis`
  (`certAlias: Server-Upper` on a store whose alias is `server-upper`) serves nothing even to
  SNI 127.0.0.1.
- A key store without a key (`keystore-without-key`) starts, and every handshake fails; a wrong
  key store password or a missing file stops the startup (`keystore-wrong-password`,
  `keystore-missing`).
- Client certificates (`need*`, `want*`): `needClientAuth` refuses a handshake without a
  certificate or with an untrusted one; `wantClientAuth` serves without one and refuses an
  untrusted one; both set behaves as `needClientAuth`. With no `trustStorePath` the key store's
  trusted entries are the trust store. A JKS trust store with no password loads and trusts its
  certificates; a keytool PKCS12 trust store with no password loads but trusts nothing (its
  certificates are encrypted), so every client certificate is refused.
- `docker-tls-suites.txt`: the TLS 1.2 suites Docker mode accepts today against those an https
  connector with no lists would accept (Go 1.26.12).
