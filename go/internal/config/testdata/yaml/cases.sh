#!/bin/bash
# Writes every <case>.yml of this directory: CFG-05's captures of Reaper's own keys.
# Run from this directory: ./cases.sh .
# Then ../../yamldoc/testdata/jackson/capture.sh <jar> . writes the matching <case>.out files.
set -eu
D=$1
REQ="storageType hangingRepairTimeoutMins incrementalRepair repairIntensity repairParallelism repairRunThreadCount"
base() { # $1 = keys to omit
  for kv in "storageType: memory" "hangingRepairTimeoutMins: 30" "incrementalRepair: false" \
    "repairIntensity: 0.9" "repairParallelism: DATACENTER_AWARE" "repairRunThreadCount: 15"; do
    case " $1 " in *" ${kv%%:*} "*) ;; *) echo "$kv";; esac
  done
}
# mk name probes omit body
mk() { { echo "# probe: $2"; base "$3"; [ -z "$4" ] || printf '%s\n' "$4"; } > "$D/$1.yml"; }
# yamlof a.b.c value: the nested mapping for a dotted path
yamlof() {
  local path=$1 value=$2 indent="" out="" k
  IFS=. read -ra parts <<< "$path"
  local last=$((${#parts[@]} - 1))
  for i in "${!parts[@]}"; do
    k=${parts[$i]}
    if [ "$i" -eq "$last" ]; then out+="$indent$k: $value"; else out+="$indent$k:"$'\n'; indent+="  "; fi
  done
  printf '%s' "$out"
}
# omitfor key: the base key it replaces, if any
omitfor() { case " $REQ " in *" $1 "*) echo "$1";; esac; }

# Every key: probe(s) and a non-default value.
# key|probes|value
KEYS='maxPendingCompactions|maxPendingCompactions|7
segmentCount|segmentCount|5
segmentCountPerNode|segmentCountPerNode|16
repairParallelism|repairParallelism|PARALLEL
repairIntensity|repairIntensity|0.5
incrementalRepair|incrementalRepair|true
subrangeIncrementalRepair|subrangeIncrementalRepair|true
blacklistTwcsTables|blacklistTwcsTables|true
scheduleDaysBetween|scheduleDaysBetween|3
useAddressTranslator|useAddressTranslator|true
jmxAddressTranslator|jmxAddressTranslator|{}
repairRunThreadCount|repairRunThreadCount|4
maxParallelRepairs|maxParallelRepairs|5
hangingRepairTimeoutMins|hangingRepairTimeoutMins|45
storageType|storageType|sqlite
enableCrossOrigin|enableCrossOrigin, isEnableCrossOrigin()|TRUE
jmxPorts|jmxPorts|{h1: 7199}
jmxCredentials|jmxCredentials|{c1: {username: u, password: p}}
jmxAuth|jmxAuth.username, jmxAuth.password|{username: u, password: p}
httpManagement|httpManagement.enabled, httpManagement.managementApiPort|{enabled: true}
httpManagement.enabled|httpManagement.enabled|true
httpManagement.keystore|httpManagement.keystore|/ks
httpManagement.truststore|httpManagement.truststore|/ts
httpManagement.truststoresDir|httpManagement.truststoresDir|/tsd
httpManagement.mgmtApiMetricsPort|httpManagement.mgmtApiMetricsPort|9100
httpManagement.managementApiPort|httpManagement.managementApiPort|8090
httpManagement.metricsTLSEnabled|httpManagement.metricsTLSEnabled|true
autoScheduling|autoScheduling.enabled, autoScheduling.excludedKeyspaces, autoScheduling.adaptive|{enabled: false}
autoScheduling.enabled|autoScheduling.enabled|true
autoScheduling.initialDelayPeriod|autoScheduling.initialDelayPeriod|PT1M
autoScheduling.periodBetweenPolls|autoScheduling.periodBetweenPolls|PT5M
autoScheduling.timeBeforeFirstSchedule|autoScheduling.timeBeforeFirstSchedule|PT10M
autoScheduling.scheduleSpreadPeriod|autoScheduling.scheduleSpreadPeriod|PT2H
autoScheduling.excludedKeyspaces|autoScheduling.excludedKeyspaces|[a, b]
autoScheduling.excludedClusters|autoScheduling.excludedClusters|[c]
autoScheduling.adaptive|autoScheduling.adaptive|true
autoScheduling.incremental|autoScheduling.incremental|true
autoScheduling.subrangeIncrementalRepair|autoScheduling.subrangeIncrementalRepair|true
autoScheduling.percentUnrepairedThreshold|autoScheduling.percentUnrepairedThreshold|20
enableDynamicSeedList|enableDynamicSeedList|false
repairManagerSchedulingIntervalSeconds|repairManagerSchedulingIntervalSeconds|10
activateQueryLogger|activateQueryLogger|true
jmxConnectionTimeoutInSeconds|jmxConnectionTimeoutInSeconds|30
clusterTimeoutInDays|clusterTimeoutInDays|3
datacenterAvailability|datacenterAvailability|LOCAL
repairThreadCount|repairThreadCount|4
purgeRecordsAfterInDays|purgeRecordsAfterInDays|0
numberOfRunsToKeepPerUnit|numberOfRunsToKeepPerUnit|10
cassandra|getCassandraFactory().sessionName|{type: basic, sessionName: s}
enforcedLocalNode|enforcedLocalNode|n1
enforcedLocalClusterName|enforcedLocalClusterName|c1
enforcedLocalDatacenter|enforcedLocalDatacenter|dc1
enableConcurrentMigrations|enableConcurrentMigrations|false
percentRepairedCheckIntervalMinutes|percentRepairedCheckIntervalMinutes|15
httpClientConfiguration|getHttpClientConfiguration().timeout|{timeout: 1s}
cryptograph|cryptograph.salt, cryptograph.systemPropertySecret|{type: symmetric, salt: s, cipher: c, cipherType: t, algorithm: a, iterationCount: 1, keyStrength: 128, systemPropertySecret: X}
persistenceStoragePath|persistenceStoragePath|/data
scheduleRetryOnError|scheduleRetryOnError|true
scheduleRetryDelay|scheduleRetryDelay|PT5M
accessControl|accessControl.enabled, accessControl.sessionTimeout, accessControl.jwt, accessControl.users|{}
accessControl.enabled|accessControl.enabled|false
accessControl.sessionTimeout|accessControl.sessionTimeout|PT30M
accessControl.jwt|accessControl.jwt.secret|{secret: s}
accessControl.jwt.secret|accessControl.jwt.secret|s
accessControl.users|accessControl.users[0].username, accessControl.users[0].password, accessControl.users[0].roles|[{username: u, password: p, roles: [operator]}]
metrics|getMetricsFactory().frequency, getMetricsFactory().reporters, getMetricsFactory().reportOnStop|{}
metrics.frequency|getMetricsFactory().frequency|30s
metrics.reporters|getMetricsFactory().reporters|[]
metrics.reportOnStop|getMetricsFactory().reportOnStop|true
admin|getAdminFactory().healthChecks.servletEnabled, getAdminFactory().tasks.printStackTraceOnError|{}
admin.healthChecks|getAdminFactory().healthChecks.servletEnabled|{}
admin.healthChecks.servletEnabled|getAdminFactory().healthChecks.servletEnabled|false
admin.healthChecks.minThreads|getAdminFactory().healthChecks.minThreads|2
admin.healthChecks.maxThreads|getAdminFactory().healthChecks.maxThreads|8
admin.healthChecks.workQueueSize|getAdminFactory().healthChecks.workQueueSize|4
admin.tasks|getAdminFactory().tasks.printStackTraceOnError|{}
admin.tasks.printStackTraceOnError|getAdminFactory().tasks.printStackTraceOnError|true
health|getHealthFactory().enabled, getHealthFactory().healthCheckUrlPaths|{}
health.enabled|getHealthFactory().enabled|false
health.healthChecks|getHealthFactory().healthCheckConfigurations|[]
health.initialOverallState|getHealthFactory().initialOverallState|false
health.delayedShutdownHandlerEnabled|getHealthFactory().delayedShutdownHandlerEnabled|true
health.shutdownWaitPeriod|getHealthFactory().shutdownWaitPeriod|5s
health.healthCheckUrlPaths|getHealthFactory().healthCheckUrlPaths|[/hc]
health.responseProvider|getHealthFactory().enabled|{type: json}
health.responder|getHealthFactory().healthResponderFactory.cacheControlValue|{type: servlet}'

ALL=""
while IFS='|' read -r key probes value; do
  case "$key" in *.*) ;; *) ALL+="${ALL:+, }$probes";; esac
  n=${key//./_}
  mk "val_$n" "$probes" "$(omitfor "$key")" "$(yamlof "$key" "$value")"
  mk "null_$n" "$probes" "$(omitfor "$key")" "$(yamlof "$key" "~")"
  case "$key" in *.*) mk "absent_$n" "$probes" "" "$(yamlof "${key%.*}" "{}")";; esac
done <<< "$KEYS"
# Every key absent: every top-level probe on the base file.
mk absent_all "$ALL" "" ""
for k in $REQ; do mk "absent_$k" "$k" "$k" ""; done

# Validation, alone and together (Dropwizard sorts and joins them).
mk invalid_intensity_0 repairIntensity repairIntensity "repairIntensity: 0"
mk invalid_intensity_1 repairIntensity repairIntensity "repairIntensity: 1"
mk invalid_intensity_over repairIntensity repairIntensity "repairIntensity: 1.0000001"
mk invalid_intensity_neg repairIntensity repairIntensity "repairIntensity: -0.5"
mk invalid_intensity_tiny repairIntensity repairIntensity "repairIntensity: 1e-300"
mk invalid_storage_empty storageType storageType "storageType: ''"
mk invalid_storage_blank storageType storageType "storageType: ' '"
mk invalid_several "" "repairIntensity storageType repairParallelism" "repairIntensity: 2
storageType: ''"
mk invalid_all_absent "" "$REQ" ""
{ echo "# probe: "; echo "{}"; } > "$D/invalid_empty_map.yml"
mk invalid_unknown_and_missing "" "repairRunThreadCount" "fooBar: 1"
mk invalid_type_and_missing "" "repairRunThreadCount" "segmentCount: abc"
mk invalid_crypt_missing "" "" "cryptograph: {type: symmetric}"
mk invalid_health_paths "" "" "health: {healthCheckUrlPaths: []}"
mk invalid_metrics_frequency_null "" "" "metrics: {frequency: ~}"
mk invalid_metrics_reporters_null "" "" "metrics: {reporters: ~}"

# Enums.
for v in parallel Parallel sequential dc_parallel bogus 1 "''"; do
  mk "enum_parallelism_$(echo "$v" | tr -dc 'A-Za-z0-9_')" repairParallelism repairParallelism "repairParallelism: $v"
done
for v in local Local each sidecar all bogus 1 "''"; do
  mk "enum_dc_$(echo "$v" | tr -dc 'A-Za-z0-9_')" datacenterAvailability "" "datacenterAvailability: $v"
done

# Users.
mk users_two "accessControl.users[0].username, accessControl.users[1].username, accessControl.users[1].roles" "" "accessControl:
  users:
    - {username: a, password: p, roles: [operator]}
    - {username: b, password: q, roles: [user]}"
mk users_no_password "accessControl.users[0].password" "" "accessControl:
  users: [{username: a, roles: [operator]}]"
mk users_no_roles "accessControl.users[0].roles" "" "accessControl:
  users: [{username: a, password: p}]"
mk users_roles_null "accessControl.users[0].roles" "" "accessControl:
  users: [{username: a, password: p, roles: ~}]"
mk users_unknown_role "accessControl.users[0].roles" "" "accessControl:
  users: [{username: a, password: p, roles: [admin]}]"
mk users_duplicate "accessControl.users[0].password, accessControl.users[1].password" "" "accessControl:
  users:
    - {username: a, password: p, roles: [operator]}
    - {username: a, password: q, roles: [user]}"
mk users_null "accessControl.users" "" "accessControl:
  users: ~"
mk users_unknown_key "" "" "accessControl:
  users: [{username: a, password: p, fooBar: 1}]"
mk users_item_null "accessControl.users" "" "accessControl:
  users: [~]"
mk users_scalar "" "" "accessControl:
  users: a"
mk users_item_scalar "" "" "accessControl:
  users: [a]"
mk users_roles_scalar "" "" "accessControl:
  users: [{username: a, roles: operator}]"
mk jwt_unknown "" "" "accessControl:
  jwt: {secret: s, fooBar: 1}"
mk jwt_scalar "" "" "accessControl:
  jwt: s"
mk access_unknown "" "" "accessControl: {fooBar: 1}"
mk access_scalar "" "" "accessControl: x"

# JMX family shapes.
mk jmxports_unknown_value "" "" "jmxPorts: {h1: abc}"
mk jmxports_list "" "" "jmxPorts: [1]"
mk jmxcreds_unknown "" "" "jmxCredentials: {c1: {username: u, fooBar: 1}}"
mk jmxcreds_null_item "jmxCredentials" "" "jmxCredentials: {c1: ~}"
mk jmxcreds_null_username "" "" "jmxCredentials: {c1: {username: ~}}"
mk jmxauth_unknown "" "" "jmxAuth: {username: u, fooBar: 1}"
mk jmxauth_null_password "" "" "jmxAuth: {password: ~}"
mk jmxauth_scalar "" "" "jmxAuth: x"
mk jmxat_multi "" "" "jmxAddressTranslator: {type: multiIpPerNode}"
mk jmxat_ec2 "" "" "jmxAddressTranslator: {type: ec2MultiRegion}"
mk jmxat_scalar "" "" "jmxAddressTranslator: x"
mk jmxat_unknown "" "" "jmxAddressTranslator: {fooBar: 1}"
mk crypt_unknown "" "" "cryptograph: {type: symmetric, fooBar: 1}"
mk crypt_bogus "" "" "cryptograph: {type: bogus}"
mk crypt_notype "" "" "cryptograph: {salt: s}"
mk crypt_scalar "" "" "cryptograph: x"
mk crypt_iteration_text "" "" "cryptograph: {type: symmetric, iterationCount: abc}"

# cassandra: any shape (Java's outcome is recorded; Go accepts any shape).
mk cassandra_nonsense "" "" "cassandra: {foo: [1, {bar: 2}]}"
mk cassandra_scalar "" "" "cassandra: x"
mk cassandra_unknown_key "" "" "cassandra: {type: basic, fooBar: 1}"

# httpClient: Java's key is httpClientConfiguration.
mk httpclient_key "" "" "httpClient: {timeout: 1s}"
mk httpclientconf_unknown "" "" "httpClientConfiguration: {fooBar: 1}"
mk httpclientconf_tls "getHttpClientConfiguration().tlsConfiguration.protocol" "" "httpClientConfiguration: {tls: {protocol: TLSv1.3}}"
mk httpclientconf_bad_type "" "" "httpClientConfiguration: {timeout: 5}"

# metrics, admin, health shapes.
mk metrics_reporters_log "getMetricsFactory().reporters[0].frequency" "" "metrics:
  reporters: [{type: log}]"
mk metrics_unknown "" "" "metrics: {fooBar: 1}"
mk metrics_reporter_bogus "" "" "metrics:
  reporters: [{type: bogus}]"
mk metrics_frequency_bare "" "" "metrics: {frequency: 30}"
mk admin_unknown "" "" "admin: {fooBar: 1}"
mk admin_hc_unknown "" "" "admin: {healthChecks: {fooBar: 1}}"
mk admin_tasks_unknown "" "" "admin: {tasks: {fooBar: 1}}"
mk health_unknown "" "" "health: {fooBar: 1}"
mk health_bogus_type "" "" "health: {type: bogus}"
mk health_default_type "getHealthFactory().enabled" "" "health: {type: default}"
mk health_check_item "getHealthFactory().healthCheckConfigurations[0].name" "" "health:
  healthChecks: [{name: reaper, critical: true}]"
mk health_check_unknown "" "" "health:
  healthChecks: [{name: reaper, fooBar: 1}]"

# Blocks: null, empty, scalar.
for b in httpManagement autoScheduling accessControl metrics admin health jmxAuth jmxPorts jmxCredentials cryptograph; do
  mk "block_scalar_$b" "" "" "$b: x"
done

# Nested Dropwizard shapes and their validation.
mk health_check_name_empty "" "" "health:
  enabled: false
  healthChecks: [{name: ''}]"
mk health_check_noname "" "" "health:
  enabled: false
  healthChecks: [{critical: true}]"
mk health_check_type "getHealthFactory().healthCheckConfigurations[0].type" "" "health:
  enabled: false
  healthChecks: [{name: a, type: alive, initialState: false, schedule: {checkInterval: 1s, downtimeInterval: 2s, initialDelay: 3s, failureAttempts: 1, successAttempts: 1}}]"
mk health_check_type_bogus "" "" "health:
  healthChecks: [{name: a, type: bogus}]"
mk health_schedule_negative "" "" "health:
  enabled: false
  healthChecks: [{name: a, schedule: {failureAttempts: -1, successAttempts: -2}}]"
mk health_schedule_null "" "" "health:
  enabled: false
  healthChecks: [{name: a, schedule: ~}]"
mk health_schedule_unknown "" "" "health:
  healthChecks: [{name: a, schedule: {fooBar: 1}}]"
mk health_responder_bogus "getHealthFactory().healthResponderFactory.cacheControlValue" "" "health:
  responder: {type: bogus}"
mk health_responder_keys "getHealthFactory().healthResponderFactory.cacheControlValue" "" "health:
  responder: {type: servlet, cacheControlEnabled: false, cacheControlValue: x}"
mk health_responder_unknown "" "" "health:
  responder: {type: servlet, fooBar: 1}"
mk health_provider_unknown "" "" "health:
  responseProvider: {type: json, fooBar: 1}"
mk health_enabled_text "" "" "health: {enabled: abc}"
mk metrics_reporter_unknown_key "" "" "metrics:
  reporters: [{type: log, fooBar: 1}]"
mk metrics_reporter_graphite "getMetricsFactory().reporters[0].frequency" "" "metrics:
  reporters: [{type: graphite, host: h, port: 1, prefix: p, transport: udp, frequency: 10s}]"
mk metrics_reporter_console "getMetricsFactory().reporters[0].frequency" "" "metrics:
  reporters: [{type: console, output: stderr, timeZone: UTC, locale: en, durationUnit: seconds, rateUnit: minutes}]"
mk metrics_reporter_csv "getMetricsFactory().reporters[0].frequency" "" "metrics:
  reporters: [{type: csv, file: /tmp/m, excludes: [a], includes: [b], useRegexFilters: true, useSubstringMatching: true, excludesAttributes: [p50], includesAttributes: [count]}]"
mk metrics_reporter_log_keys "getMetricsFactory().reporters[0].frequency" "" "metrics:
  reporters: [{type: log, logger: m, markerName: k}]"
mk metrics_reporter_notype "" "" "metrics:
  reporters: [{logger: m}]"
mk metrics_reporter_null_unit "" "" "metrics:
  reporters: [{type: log, durationUnit: ~}]"
mk metrics_reportonstop_text "" "" "metrics: {reportOnStop: abc}"
mk admin_hc_text "" "" "admin: {healthChecks: {minThreads: abc}}"
mk admin_servlet_text "" "" "admin: {healthChecks: {servletEnabled: abc}}"
mk httpclientconf_proxy_unknown "" "" "httpClientConfiguration: {proxy: {host: h, port: 8, fooBar: 1}}"
mk httpclientconf_tls_unknown "" "" "httpClientConfiguration: {tls: {fooBar: 1}}"
mk httpclientconf_all "getHttpClientConfiguration().retries" "" "httpClientConfiguration:
  timeout: 1s
  connectionTimeout: 1s
  connectionRequestTimeout: 1s
  timeToLive: 1h
  cookiesEnabled: true
  maxConnections: 2
  maxConnectionsPerRoute: 2
  keepAlive: 1s
  retries: 3
  userAgent: ua
  validateAfterInactivityPeriod: 1s
  protocolUpgradeEnabled: false
  proxy: {host: h, port: 8, scheme: https, auth: {username: u, password: p, authScheme: NTLM, realm: r, hostname: hn, domain: d, credentialType: NT}, nonProxyHosts: [x]}
  tls: {protocol: TLSv1.3, provider: p, keyStorePath: /k, keyStorePassword: kp, keyStoreType: PKCS12, keyStoreProvider: kpr, trustStorePath: /t, trustStorePassword: tp, trustStoreType: JKS, trustStoreProvider: tpr, trustSelfSignedCertificates: true, verifyHostname: false, supportedProtocols: [TLSv1.3], supportedCiphers: [c], certAlias: a}"
mk httpclientconf_retries_text "" "" "httpClientConfiguration: {retries: abc}"
mk httpclientconf_retries_invalid "" "" "httpClientConfiguration: {retries: 5000}"
mk jmxports_null_value "jmxPorts" "" "jmxPorts: {h1: ~}"
mk jmxat_null_inside "" "" "jmxAddressTranslator: ~"
mk crypt_all_null "" "" "cryptograph: {type: symmetric, salt: ~}"
mk users_password_number "accessControl.users[0].password" "" "accessControl:
  users: [{username: a, password: 1234, roles: [operator]}]"
mk access_enabled_text "" "" "accessControl: {enabled: abc}"
mk session_timeout_text "" "" "accessControl: {sessionTimeout: abc}"
mk session_timeout_seconds "accessControl.sessionTimeout" "" "accessControl: {sessionTimeout: 90}"
mk autoscheduling_list_scalar "" "" "autoScheduling: {excludedKeyspaces: a}"
mk autoscheduling_duration_text "" "" "autoScheduling: {initialDelayPeriod: 10s}"
mk segment_count_text "" "" "segmentCount: abc"
mk repair_thread_count_text "" "" "repairThreadCount: abc"
mk cross_origin_number "isEnableCrossOrigin(), enableCrossOrigin" "" "enableCrossOrigin: yes"

# Dropwizard's fuzzy enums: blanks dropped, - and . read as _, any case; or toString in any case.
i=0
for v in datacenter-aware '"data center_aware"' DC_Parallel datacenter.aware '"dc-parallel"' '"Data_Center_Aware"' '" parallel"' ; do
  i=$((i+1)); mk "enum_fuzzy_$(printf %02d $i)" repairParallelism repairParallelism "repairParallelism: $v"
done
mk enum_fuzzy_dc datacenterAvailability "" "datacenterAvailability: '  lo-cal'"

# repairIntensity: values a double holds beyond plain numbers.
mk invalid_intensity_nan repairIntensity repairIntensity "repairIntensity: .nan"
mk invalid_intensity_inf repairIntensity repairIntensity "repairIntensity: .inf"
mk invalid_intensity_neginf repairIntensity repairIntensity "repairIntensity: -.inf"
mk invalid_intensity_text_empty repairIntensity repairIntensity "repairIntensity: ''"
mk invalid_intensity_negzero repairIntensity repairIntensity "repairIntensity: -0.0"

# Bounds: @Min(0) passes 0; the admin thread pool sizes have no constraint.
mk health_schedule_zero "" "" "health:
  enabled: false
  healthChecks: [{name: a, schedule: {failureAttempts: 0, successAttempts: 0}}]"
mk admin_negative_threads "getAdminFactory().healthChecks.minThreads" "" "admin: {healthChecks: {minThreads: -1}}"

# The Dropwizard server block (CFG-07). sv name probes body: body is the server block's content.
sv() { mk "server-$1" "$2" "" "server:
$3"; }
SP="server@class, server.shutdownGracePeriod"
C0="server.applicationConnectors[0]@class, server.applicationConnectors[0].port, server.applicationConnectors[0].bindHost"
C1="server.applicationConnectors[1]@class, server.applicationConnectors[1].port, server.applicationConnectors[1].bindHost"
A0="server.adminConnectors[0]@class, server.adminConnectors[0].port, server.adminConnectors[0].bindHost"
A1="server.adminConnectors[1]@class, server.adminConnectors[1].port, server.adminConnectors[1].bindHost"
H1="server.applicationConnectors[1].keyStorePath, server.applicationConnectors[1].keyStorePassword, server.applicationConnectors[1].keyStoreType, server.applicationConnectors[1].trustStorePath, server.applicationConnectors[1].trustStorePassword, server.applicationConnectors[1].trustStoreType, server.applicationConnectors[1].certAlias, server.applicationConnectors[1].needClientAuth, server.applicationConnectors[1].wantClientAuth, server.applicationConnectors[1].disableSniHostCheck, server.applicationConnectors[1].supportedProtocols, server.applicationConnectors[1].supportedCipherSuites, server.applicationConnectors[1].excludedProtocols, server.applicationConnectors[1].excludedCipherSuites"
H0=${H1//\[1\]/[0]}
mk server-absent "$SP, $C0, $A0" "" ""
mk server-null "$SP, $C0, $A0" "" "server: ~"
mk server-empty "$SP, $C0, $A0" "" "server: {}"
mk server-scalar "" "" "server: x"
sv type-default "$SP, $C0, $A0" "  type: default"
sv type-simple "server@class" "  type: simple"
sv type-simple-keys "server@class" "  type: simple
  connector: {type: http, port: 9090}
  applicationContextPath: /app
  adminContextPath: /adm"
sv type-simple-unknown "" "  type: simple
  applicationConnectors: []"
sv type-bogus "server@class" "  type: bogus"
sv type-null "server@class" "  type: ~"
sv two-of-each "$SP, $C0, $C1, $H1, $A0, $A1" "  applicationConnectors:
    - type: http
      port: 8080
    - type: https
      port: 8443
      bindHost: 127.0.0.1
      keyStorePath: /ks.jks
      keyStorePassword: kspass
      keyStoreType: PKCS12
      trustStorePath: /ts.jks
      trustStorePassword: tspass
      trustStoreType: JKS
      certAlias: reaper
      needClientAuth: true
      wantClientAuth: true
      disableSniHostCheck: true
      supportedProtocols: [TLSv1.2, TLSv1.3]
      supportedCipherSuites: [TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, TLS_AES_128_GCM_SHA256]
  adminConnectors:
    - type: http
      port: 8081
      bindHost: 127.0.0.1
    - type: http
      port: 9081"
sv https-defaults "$C0, $H0" "  applicationConnectors:
    - {type: https, keyStorePath: /ks, keyStorePassword: p}"
sv connector-notype "" "  applicationConnectors:
    - {port: 9090}"
sv connector-bogus "" "  applicationConnectors:
    - {type: bogus}"
sv connector-null-item "" "  applicationConnectors: [~]"
sv connector-scalar-item "" "  applicationConnectors: [x]"
sv connectors-scalar "" "  applicationConnectors: x"
sv connectors-empty "$SP, server.applicationConnectors[0]@class" "  applicationConnectors: []"
sv connectors-null "" "  applicationConnectors: ~"
sv admin-empty "server.adminConnectors[0]@class" "  adminConnectors: []"
sv admin-null "" "  adminConnectors: ~"
sv admin-no-port "$A0" "  adminConnectors: [{type: http}]"
sv admin-same-port "$C0, $A0" "  applicationConnectors: [{type: http, port: 9000}]
  adminConnectors: [{type: http, port: 9000}]"
for p in 0 -1 1 65535 65536 abc; do  # -1 is server-port--1
  sv "port-$(echo "$p" | tr -dc 'A-Za-z0-9-')" "$C0" "  applicationConnectors: [{type: http, port: $p}]"
done
sv port-null "$C0" "  applicationConnectors: [{type: http, port: ~}]"
sv port-empty "$C0" "  applicationConnectors: [{type: http, port: ''}]"
sv bindhost-ipv4 "$C0" "  applicationConnectors: [{type: http, bindHost: 127.0.0.1}]"
sv bindhost-ipv6 "$C0" "  applicationConnectors: [{type: http, bindHost: '::1'}]"
sv bindhost-name "$C0" "  applicationConnectors: [{type: http, bindHost: localhost}]"
sv bindhost-empty "$C0" "  applicationConnectors: [{type: http, bindHost: ''}]"
sv bindhost-null "$C0" "  applicationConnectors: [{type: http, bindHost: ~}]"
sv connector-unknown "" "  applicationConnectors: [{type: http, fooBar: 1}]"
sv https-unknown "" "  applicationConnectors: [{type: https, keyStorePath: /k, keyStorePassword: p, fooBar: 1}]"
sv http-https-key "" "  applicationConnectors: [{type: http, keyStorePath: /k}]"
sv unknown "" "  fooBar: 1"

# HTTPS validation.
HX="type: https, port: 8443"
sv https-nopath "$H0" "  applicationConnectors: [{$HX, keyStorePassword: p}]"
sv https-nopassword "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k}]"
sv https-emptypassword "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: ''}]"
sv https-none "$H0" "  applicationConnectors: [{$HX}]"
sv https-windows "$H0" "  applicationConnectors: [{$HX, keyStoreType: Windows-MY}]"
sv https-windows-root "$H0" "  applicationConnectors: [{$HX, keyStoreType: Windows-ROOT, keyStorePath: /k, keyStorePassword: p}]"
# Names carry a suffix: the file system may not tell jks from JKS.
for t in jks:lower JKS:upper pkcs12:lower PKCS12:upper Pkcs12:mixed JCEKS:jceks BKS:bks; do
  sv "https-storetype-${t#*:}-$(echo "${t%%:*}" | tr 'A-Z' 'a-z')" "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, keyStoreType: ${t%%:*}}]"
  sv "https-truststoretype-${t#*:}-$(echo "${t%%:*}" | tr 'A-Z' 'a-z')" "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, trustStorePath: /t, trustStoreType: ${t%%:*}}]"
done
sv https-storetype-empty "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, keyStoreType: ''}]"
sv https-storetype-null "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, keyStoreType: ~}]"
sv https-truststoretype-empty "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, trustStoreType: ''}]"
sv https-truststoretype-null "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, trustStoreType: ~}]"
sv https-truststore-nopassword "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, trustStorePath: /t}]"
sv https-null-bools "$H0" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, needClientAuth: ~, wantClientAuth: ~, disableSniHostCheck: ~}]"
sv https-bool-text "" "  applicationConnectors: [{$HX, keyStorePath: /k, keyStorePassword: p, needClientAuth: abc}]"
sv https-admin "$A0, ${H0//applicationConnectors/adminConnectors}" "  adminConnectors: [{type: https, port: 8444, keyStorePath: /k, keyStorePassword: p}]"
HK="$HX, keyStorePath: /k, keyStorePassword: p"
for v in "both:[TLSv1.2, TLSv1.3]" "13:[TLSv1.3]" "ssl3:[SSLv3]" "10:[TLSv1]" "11:[TLSv1.1]" "12:[TLSv1.2]" "bogus:[bogus]" "empty:[]" "null:~" "regex:['TLSv1\\.[23]']" "lower:[tlsv1.2]"; do
  sv "https-protocols-${v%%:*}" "$H0" "  applicationConnectors: [{$HK, supportedProtocols: ${v#*:}}]"
done
for v in "ecdhe:[TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256]" "tls13:[TLS_AES_128_GCM_SHA256]" "3des:[TLS_RSA_WITH_3DES_EDE_CBC_SHA]" "dhe:[TLS_DHE_RSA_WITH_AES_128_GCM_SHA256]" "bogus:[BOGUS_SUITE]" "empty:[]" "null:~" "regex:['TLS_ECDHE_.*']" "ssl:[SSL_RSA_WITH_3DES_EDE_CBC_SHA]"; do
  sv "https-ciphers-${v%%:*}" "$H0" "  applicationConnectors: [{$HK, supportedCipherSuites: ${v#*:}}]"
done
sv https-excluded "$H0" "  applicationConnectors: [{$HK, excludedProtocols: [TLSv1.2], excludedCipherSuites: ['.*_CBC_.*']}]"
sv https-excluded-empty "$H0" "  applicationConnectors: [{$HK, excludedProtocols: [], excludedCipherSuites: []}]"
sv https-excluded-null "$H0" "  applicationConnectors: [{$HK, excludedProtocols: ~}]"
sv https-protocols-scalar "" "  applicationConnectors: [{$HK, supportedProtocols: TLSv1.2}]"
sv https-other-keys "server.applicationConnectors[0].keyManagerPassword, server.applicationConnectors[0].validatePeers, server.applicationConnectors[0].maxCertPathLength, server.applicationConnectors[0].ocspResponderUrl, server.applicationConnectors[0].crlPath" "  applicationConnectors:
    - type: https
      keyStorePath: /k
      keyStorePassword: p
      keyStoreProvider: SUN
      trustStoreProvider: SUN
      keyManagerPassword: kmp
      crlPath: /crl
      enableCRLDP: true
      enableOCSP: true
      maxCertPathLength: 3
      ocspResponderUrl: http://ocsp
      jceProvider: BC
      validateCerts: true
      validatePeers: true
      allowRenegotiation: false
      endpointIdentificationAlgorithm: HTTPS"
sv https-ocsp-bad "" "  applicationConnectors: [{$HK, ocspResponderUrl: 'a b'}]"
sv https-certpath-text "" "  applicationConnectors: [{$HK, maxCertPathLength: abc}]"

# Context paths and the root path.
sv rootpath "server.jerseyRootPath" "  rootPath: /api/*"
sv rootpath-null "server.jerseyRootPath" "  rootPath: ~"
sv appcontext "server.applicationContextPath" "  applicationContextPath: /reaper"
sv appcontext-root "server.applicationContextPath" "  applicationContextPath: /"
sv appcontext-empty "" "  applicationContextPath: ''"
sv appcontext-null "" "  applicationContextPath: ~"
sv admincontext "server.adminContextPath" "  adminContextPath: /admin"
sv admincontext-empty "" "  adminContextPath: ''"

# Jetty tuning at the server.
sv tuning "server.maxThreads, server.minThreads, server.idleThreadTimeout, server.adminMaxThreads, server.adminMinThreads" "  maxThreads: 200
  minThreads: 10
  idleThreadTimeout: 2 minutes
  adminMaxThreads: 8
  adminMinThreads: 2
  enableVirtualThreads: true
  enableAdminVirtualThreads: true
  enableThreadNameFilter: false
  dumpAfterStart: true
  dumpBeforeStop: true
  nofileSoftLimit: 1000
  nofileHardLimit: 2000"
sv tuning-invalid "" "  maxThreads: 3
  minThreads: 0
  adminMaxThreads: -1
  adminMinThreads: 0
  idleThreadTimeout: 0s
  nofileSoftLimit: 0
  nofileHardLimit: -5"
sv tuning-minmax "" "  maxThreads: 8
  minThreads: 9"
sv tuning-null "server.maxThreads" "  maxThreads: ~
  minThreads: ~"
sv tuning-text "" "  maxThreads: abc"
sv idle-bare "" "  idleThreadTimeout: 60"
sv setuid "server.user, server.uid" "  uid: 1000
  gid: 1000
  user: reaper
  group: reaper
  umask: '022'
  startsAsRoot: false"
sv other "server.registerDefaultExceptionMappers, server.detailedJsonProcessingExceptionMapper, server.responseMeteredLevel, server.metricPrefix, server.allowedMethods" "  registerDefaultExceptionMappers: false
  detailedJsonProcessingExceptionMapper: true
  responseMeteredLevel: ALL
  metricPrefix: reaper
  allowedMethods: [GET, POST]"
sv metered-bogus "" "  responseMeteredLevel: bogus"
sv metered-lower "server.responseMeteredLevel" "  responseMeteredLevel: detailed"
sv allowed-null "" "  allowedMethods: ~"
sv allowed-default "server.allowedMethods" "  allowedMethods: [GET, POST, PUT, DELETE, HEAD, OPTIONS, PATCH]"
for g in 5s:5s 0s:0s "1 minute:1minute" 30:bare "~:null" "-1s:negative" "5 SECONDS:upper"; do
  sv "grace-${g#*:}" "server.shutdownGracePeriod" "  shutdownGracePeriod: ${g%%:*}"
done

# gzip.
sv gzip "server.gzipFilterFactory.enabled" "  gzip:
    enabled: false
    minimumEntitySize: 1KiB
    bufferSize: 16KiB
    compressedMimeTypes: [text/plain]
    excludedMimeTypes: [image/png]
    includedMethods: [GET]
    excludedPaths: [/a]
    includedPaths: [/b]
    deflateCompressionLevel: 9
    syncFlush: true"
sv gzip-invalid "" "  gzip: {deflateCompressionLevel: 10}"
sv gzip-invalid-low "" "  gzip: {deflateCompressionLevel: -2}"
sv gzip-null "" "  gzip: ~"
sv gzip-unknown "" "  gzip: {fooBar: 1}"
sv gzip-size-null "" "  gzip: {bufferSize: ~}"

# Connector tuning.
CT="type: http, port: 8080"
CTB="type: http
      port: 8080"
sv conn-tuning "server.applicationConnectors[0].acceptQueueSize, server.applicationConnectors[0].idleTimeout, server.applicationConnectors[0].httpCompliance" "  applicationConnectors:
    - $CTB
      inheritChannel: false
      headerCacheSize: 1KiB
      outputBufferSize: 64KiB
      maxRequestHeaderSize: 16KiB
      maxResponseHeaderSize: 16KiB
      inputBufferSize: 16KiB
      idleTimeout: 1 minute
      minResponseDataPerSecond: 1 byte
      minRequestDataPerSecond: 1 byte
      minBufferPoolSize: 128 bytes
      bufferPoolIncrement: 2KiB
      maxBufferPoolSize: 128KiB
      acceptorThreads: 2
      selectorThreads: 4
      acceptQueueSize: 128
      reuseAddress: false
      useServerHeader: true
      useDateHeader: false
      useForwardedHeaders: true
      useProxyProtocol: false
      httpCompliance: RFC2616
      uriCompliance: LEGACY
      requestCookieCompliance: RFC2965
      responseCookieCompliance: RFC2965"
sv conn-tuning-invalid "" "  applicationConnectors:
    - $CTB
      headerCacheSize: 127 bytes
      outputBufferSize: 7KiB
      maxRequestHeaderSize: 1023 bytes
      maxResponseHeaderSize: 0KiB
      inputBufferSize: 1000 bytes
      idleTimeout: 0ms
      minBufferPoolSize: 0 bytes
      bufferPoolIncrement: 0 bytes
      maxBufferPoolSize: 0 bytes
      acceptorThreads: 0
      selectorThreads: -1
      acceptQueueSize: -1"
sv conn-tuning-null "" "  applicationConnectors:
    - $CTB
      headerCacheSize: ~
      idleTimeout: ~
      minResponseDataPerSecond: ~
      acceptorThreads: ~
      acceptQueueSize: ~
      httpCompliance: ~"
sv conn-violations-two "" "  applicationConnectors: [{type: http, port: -1}, {type: http, port: 70000}]
  adminConnectors: [{type: http, port: -2}, {type: https, port: 0}]"
sv conn-violations-https "" "  applicationConnectors: [{type: https}, {type: https, keyStorePath: /k}]"
sv conn-type-null "" "  applicationConnectors: [{type: ~, port: 1}]"
sv conn-type-number "" "  applicationConnectors: [{type: 1}]"
sv conn-type-upper "" "  applicationConnectors: [{type: HTTP}]"
sv rl-type-null "" "  requestLog: {type: ~}"
sv conn-compliance-bogus "" "  applicationConnectors: [{$CT, httpCompliance: bogus}]"
sv conn-uri-bogus "" "  applicationConnectors: [{$CT, uriCompliance: bogus}]"
sv conn-cookie-bogus "" "  applicationConnectors: [{$CT, requestCookieCompliance: bogus}]"
sv conn-compliance-empty "server.applicationConnectors[0].httpCompliance" "  applicationConnectors: [{$CT, httpCompliance: ''}]"
sv conn-inherit "" "  applicationConnectors: [{$CT, inheritChannel: true}]"
sv conn-proxy "" "  applicationConnectors: [{$CT, useProxyProtocol: true}]"
sv conn-size-bare "" "  applicationConnectors: [{$CT, headerCacheSize: 512}]"
sv conn-idle-bare "" "  applicationConnectors: [{$CT, idleTimeout: 30}]"
sv conn-acceptor-text "" "  applicationConnectors: [{$CT, acceptorThreads: abc}]"

# requestLog.
sv rl-absent "server.getRequestLogFactory()@class, server.getRequestLogFactory().appenders" "  type: default"
sv rl-null "server.getRequestLogFactory()@class, server.getRequestLogFactory().appenders" "  requestLog: ~"
sv rl-empty "server.getRequestLogFactory()@class, server.getRequestLogFactory().appenders" "  requestLog: {}"
sv rl-appenders-empty "server.getRequestLogFactory().appenders" "  requestLog: {appenders: []}"
sv rl-appenders-null "" "  requestLog: {appenders: ~}"
sv rl-console "server.getRequestLogFactory().appenders" "  requestLog:
    appenders: [{type: console}]"
sv rl-file "server.getRequestLogFactory().appenders" "  requestLog:
    appenders: [{type: file, currentLogFilename: /tmp/r.log, archive: false}]"
sv rl-logformat "server.getRequestLogFactory().appenders" "  requestLog:
    appenders: [{type: console, logFormat: '%h %l'}]"
sv rl-unknown "" "  requestLog: {fooBar: 1}"
sv rl-classic "server.getRequestLogFactory()@class" "  requestLog: {type: classic, appenders: [], timeZone: UTC}"
sv rl-classic-console "server.getRequestLogFactory()@class" "  requestLog: {type: classic, appenders: [{type: console}]}"
sv rl-external "server.getRequestLogFactory()@class" "  requestLog: {type: external}"
sv rl-external-off "server.getRequestLogFactory()@class" "  requestLog: {type: external, enabled: false}"
sv rl-logback-access "server.getRequestLogFactory()@class" "  requestLog: {type: logback-access, appenders: []}"
sv rl-bogus-type "server.getRequestLogFactory()@class" "  requestLog: {type: bogus}"
sv rl-scalar "" "  requestLog: x"
sv rl-appender-bogus "" "  requestLog:
    appenders: [{type: bogus}]"
sv rl-appender-unknown "" "  requestLog:
    appenders: [{type: console, fooBar: 1}]"
# Nulls whose handling the source alone does not settle.
sv metered-null "" "  responseMeteredLevel: ~"
sv rl-classic-timezone-null "" "  requestLog: {type: classic, appenders: [], timeZone: ~}"
sv gzip-minsize-null "" "  gzip: {minimumEntitySize: ~}"
sv simple-connector-null "" "  type: simple
  connector: ~"
sv metricprefix-null "server.metricPrefix" "  metricPrefix: ~"
sv rl-external-enabled-null "server.getRequestLogFactory().enabled" "  requestLog: {type: external, enabled: ~}"
