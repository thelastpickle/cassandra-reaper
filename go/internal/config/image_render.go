package config

import (
	"bytes"
	"strings"
)

// RenderImageConfig builds, byte for byte, the cassandra-reaper.yml the Java image's
// entrypoint.sh builds from REAPER_* (master 86623305): the template as is, then the blocks
// configure-authentication.sh, configure-persistence.sh, configure-metrics.sh and
// configure-server.sh append, in that order. configure-jmx-credentials.sh is left out (its
// settings are warned about anyway).
//
// env is applied through ImageEnv, so the raw environment and an already wrapped one give the
// same result. Values are pasted as the shell pastes them: raw, except the read user and the
// Cassandra credentials, whose quotes are escaped. The template's ${...} placeholders, and any
// a value holds, stay for Substitute.
//
// The error is reserved: it is nil for every input today.
func RenderImageConfig(template []byte, env func(string) (string, bool)) ([]byte, error) {
	lookup := ImageEnv(env)
	get := func(name string) string {
		v, _ := lookup(name) // an unset variable reads as "" in the scripts
		return v
	}
	var b bytes.Buffer
	b.Write(template)
	appendAuthentication(&b, get)
	appendPersistence(&b, get)
	appendMetrics(&b, get)
	appendServer(&b, get)
	return b.Bytes(), nil
}

// The heredocs below are copied from the scripts. A heredoc's only expansions are ${NAME} and
// "$(echo "${NAME}" | sed 's/"/\\"/g')"; expandHeredoc performs both.

const authReadUser = `    # Read-only user configured via environment variables
    - username: "$(echo "${REAPER_READ_USER}" | sed 's/"/\\"/g')"
      password: "$(echo "${REAPER_READ_USER_PASSWORD}" | sed 's/"/\\"/g')"
      roles: ["user"]
`

// Java image: configure-authentication.sh
func appendAuthentication(b *bytes.Buffer, get func(string) string) {
	if get("REAPER_READ_USER") != "" && get("REAPER_READ_USER_PASSWORD") != "" {
		expandHeredoc(b, authReadUser, get)
	}
}

const (
	persistenceJMXTranslator = `jmxAddressTranslator:
  type: ${JMX_ADDRESS_TRANSLATOR_TYPE}
`
	persistenceJMXTranslations = `  ipTranslations:
`
	persistenceCassTranslations = `    ipTranslations:
`
	// The same item text in both loops of the script.
	persistenceMapping = `    - from: "${mapping[0]}"
      to: "${mapping[1]}"
`
	persistenceCassandra = `activateQueryLogger: ${REAPER_CASS_ACTIVATE_QUERY_LOGGER}

cassandra:
  type: basic
  sessionName: ${REAPER_CASS_CLUSTER_NAME}
  contactPoints: ${REAPER_CASS_CONTACT_POINTS}
  sessionKeyspaceName: ${REAPER_CASS_KEYSPACE}
  loadBalancingPolicy:
    type: default
    localDataCenter: ${REAPER_CASS_LOCAL_DC}
  retryPolicy:
    type: default
  schemaOptions:
    agreementIntervalMilliseconds: ${REAPER_CASS_SCHEMA_AGREEMENT_INTERVAL}
    agreementTimeoutSeconds: ${REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT}
    agreementWarnOnFailure: true
  requestOptionsFactory:
    requestTimeout: ${REAPER_CASS_REQUEST_TIMEOUT}
    requestDefaultIdempotence: true

`
	persistenceCassAuth = `  authProvider:
    type: plain-text
    username: "$(echo "${REAPER_CASS_AUTH_USERNAME}" | sed 's/"/\\"/g')"
    password: "$(echo "${REAPER_CASS_AUTH_PASSWORD}" | sed 's/"/\\"/g')"
`
	persistenceCassSSL = `  ssl:
    type: jdk
`
	persistenceCassTranslator = `  addressTranslator:
    type: ${REAPER_CASS_ADDRESS_TRANSLATOR_TYPE}
`
	persistenceMemory = `persistenceStoragePath: ${REAPER_MEMORY_STORAGE_DIRECTORY}

`
)

// Java image: configure-persistence.sh
func appendPersistence(b *bytes.Buffer, get func(string) string) {
	if get("JMX_ADDRESS_TRANSLATOR_TYPE") != "" {
		expandHeredoc(b, persistenceJMXTranslator, get)
	}
	if get("JMX_ADDRESS_TRANSLATOR_TYPE") == "multiIpPerNode" && get("JMX_ADDRESS_TRANSLATOR_MAPPING") != "" {
		b.WriteString(persistenceJMXTranslations)
		appendMappings(b, get("JMX_ADDRESS_TRANSLATOR_MAPPING"))
	}

	switch get("REAPER_STORAGE_TYPE") {
	case "cassandra":
		expandHeredoc(b, persistenceCassandra, get)
		if get("REAPER_CASS_AUTH_ENABLED") == "true" {
			expandHeredoc(b, persistenceCassAuth, get)
		}
		if get("REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED") == "true" {
			b.WriteString(persistenceCassSSL)
		}
		if get("REAPER_CASS_ADDRESS_TRANSLATOR_ENABLED") == "true" {
			expandHeredoc(b, persistenceCassTranslator, get)
		}
		if get("REAPER_CASS_ADDRESS_TRANSLATOR_TYPE") == "multiIpPerNode" && get("REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING") != "" {
			b.WriteString(persistenceCassTranslations)
			appendMappings(b, get("REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING"))
		}
	case "memory":
		expandHeredoc(b, persistenceMemory, get)
	}
}

// appendMappings is the loop of configure-persistence.sh over a mapping variable.
func appendMappings(b *bytes.Buffer, value string) {
	for _, m := range splitMappings(value) {
		expandHeredoc(b, persistenceMapping, func(name string) string {
			if name == "mapping[0]" {
				return m[0]
			}
			return m[1]
		})
	}
}

const metricsBlock = `metrics:
  frequency: ${REAPER_METRICS_FREQUENCY}
  reporters: ${REAPER_METRICS_REPORTERS}
`

// Java image: configure-metrics.sh
func appendMetrics(b *bytes.Buffer, get func(string) string) {
	if get("REAPER_METRICS_ENABLED") == "true" {
		expandHeredoc(b, metricsBlock, get)
	}
}

const (
	serverHTTP = `server:
  type: default
  applicationConnectors:
    - type: http
      port: ${REAPER_SERVER_APP_PORT}
      bindHost: ${REAPER_SERVER_APP_BIND_HOST}
  adminConnectors:
    - type: http
      port: ${REAPER_SERVER_ADMIN_PORT}
      bindHost: ${REAPER_SERVER_ADMIN_BIND_HOST}
  requestLog:
    appenders: []
`
	serverHTTPS = `server:
  type: default
  applicationConnectors:
    - type: https
      port: ${REAPER_SERVER_APP_PORT}
      bindHost: ${REAPER_SERVER_APP_BIND_HOST}
      keyStorePath: ${REAPER_SERVER_TLS_KEYSTORE_PATH}
      keyStorePassword: changeit
      trustStorePath: ${REAPER_SERVER_TLS_TRUSTSTORE_PATH}
      trustStorePassword: changeit
      needClientAuth: ${REAPER_SERVER_TLS_CLIENT_AUTH}
      disableSniHostCheck: ${REAPER_SERVER_TLS_DISABLE_SNI}
  adminConnectors:
    - type: http
      port: ${REAPER_SERVER_ADMIN_PORT}
      bindHost: ${REAPER_SERVER_ADMIN_BIND_HOST}
  requestLog:
    appenders: []
`
)

// Java image: configure-server.sh. Any non-empty REAPER_SERVER_TLS_ENABLE, "false" included,
// selects HTTPS ([ -z ]).
func appendServer(b *bytes.Buffer, get func(string) string) {
	if get("REAPER_SERVER_TLS_ENABLE") == "" {
		expandHeredoc(b, serverHTTP, get)
	} else {
		expandHeredoc(b, serverHTTPS, get)
	}
}

const (
	escapedOpen  = `$(echo "${`
	escapedClose = `}" | sed 's/"/\\"/g')`
)

// expandHeredoc writes text to b as bash expands it in an unquoted heredoc whose only
// expansions are ${NAME} (the value as is) and escapedOpen NAME escapedClose (the value through
// shellQuoteEscape). Values are pasted once: what they hold is never expanded.
func expandHeredoc(b *bytes.Buffer, text string, get func(string) string) {
	for {
		i := strings.IndexByte(text, '$')
		if i < 0 {
			b.WriteString(text)
			return
		}
		b.WriteString(text[:i])
		text = text[i:]
		if rest, ok := strings.CutPrefix(text, escapedOpen); ok {
			if name, after, ok := strings.Cut(rest, escapedClose); ok {
				b.WriteString(shellQuoteEscape(get(name)))
				text = after
				continue
			}
		}
		if rest, ok := strings.CutPrefix(text, "${"); ok {
			if name, after, ok := strings.Cut(rest, "}"); ok {
				b.WriteString(get(name))
				text = after
				continue
			}
		}
		b.WriteByte('$')
		text = text[1:]
	}
}

// shellQuoteEscape is "$(echo "${v}" | sed 's/"/\\"/g')" in bash: echo prints nothing for an
// argument made only of -n, -e and -E letters (-n, -neE, -nn), and v otherwise, without
// interpreting backslashes; sed puts a backslash before every "; $(...) strips every trailing
// newline.
func shellQuoteEscape(v string) string {
	if isEchoOptions(v) {
		return ""
	}
	return strings.TrimRight(strings.ReplaceAll(v, `"`, `\"`), "\n")
}

// isEchoOptions reports whether bash's builtin echo reads v as options: "-" then one or more
// of n, e, E.
func isEchoOptions(v string) bool {
	if len(v) < 2 || v[0] != '-' {
		return false
	}
	return strings.Trim(v[1:], "neE") == ""
}

// splitMappings is configure-persistence.sh's IFS=',' read -ra over a mapping, then IFS=':'
// read -ra over each item: only the first line is read; fields split at every separator, with
// spaces, tabs and backslashes kept; one trailing empty field is dropped. Each pair is the
// item's first two fields, "" when missing.
func splitMappings(v string) [][2]string {
	line, _, _ := strings.Cut(v, "\n")
	var out [][2]string
	for _, item := range readFields(line, ",") {
		f := readFields(item, ":")
		var m [2]string
		copy(m[:], f)
		out = append(out, m)
	}
	return out
}

// readFields is bash's read -ra with a one-character, non-whitespace IFS on one line.
func readFields(line, sep string) []string {
	f := strings.Split(line, sep)
	if f[len(f)-1] == "" {
		f = f[:len(f)-1]
	}
	return f
}
