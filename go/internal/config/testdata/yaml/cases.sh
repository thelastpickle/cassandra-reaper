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
# Request log appenders (CFG-14).
RA="server.getRequestLogFactory().appenders"
sv rl-filter-uri "$RA" "  requestLog:
    appenders: [{type: console, filterFactories: [{type: uri, uris: [/ping, /x]}]}]"
sv rl-filter-uris-absent "$RA" "  requestLog:
    appenders: [{type: console, filterFactories: [{type: uri}]}]"
sv rl-filter-uris-null "" "  requestLog:
    appenders: [{type: console, filterFactories: [{type: uri, uris: ~}]}]"
sv rl-filter-bogus "" "  requestLog:
    appenders: [{type: console, filterFactories: [{type: bogus}]}]"
sv rl-filter-null "" "  requestLog:
    appenders: [{type: console, filterFactories: ~}]"
sv rl-classic-filter "$RA" "  requestLog:
    type: classic
    appenders: [{type: console, filterFactories: [{type: uri, uris: [/ping]}]}]"
sv rl-threshold "$RA" "  requestLog:
    appenders: [{type: console, threshold: ERROR}]"
sv rl-timezone-pst "$RA" "  requestLog:
    appenders: [{type: console, timeZone: PST}]"
sv rl-file-invalid "" "  requestLog:
    appenders: [{type: file, archive: false}]"
sv rl-null-item "$RA" "  requestLog:
    appenders: [~]"
sv rl-classic-timezone-bogus "server.getRequestLogFactory().timeZone.ID" "  requestLog: {type: classic, timeZone: Bogus/Zone}"
sv rl-classic-timezone-system "server.getRequestLogFactory().timeZone.ID" "  requestLog: {type: classic, timeZone: system}"
sv rl-external-appenders "" "  requestLog: {type: external, appenders: []}"
sv rl-classic-logformat "$RA" "  requestLog:
    type: classic
    appenders: [{type: console, logFormat: '%msg'}]"
# Nulls whose handling the source alone does not settle.
sv metered-null "" "  responseMeteredLevel: ~"
sv rl-classic-timezone-null "" "  requestLog: {type: classic, appenders: [], timeZone: ~}"
sv gzip-minsize-null "" "  gzip: {minimumEntitySize: ~}"
sv simple-connector-null "" "  type: simple
  connector: ~"
sv metricprefix-null "server.metricPrefix" "  metricPrefix: ~"
sv rl-external-enabled-null "server.getRequestLogFactory().enabled" "  requestLog: {type: external, enabled: ~}"

# The Dropwizard logging block (CFG-11). lg name probes body: body is the logging block's
# content. logging@configure runs DefaultLoggingFactory.configure, as Dropwizard does at startup,
# and logback:<name>@<attr> then reads logback's logger <name>.
lg() { mk "logging-$1" "$2" "" "logging:
$3"; }
LP="logging@class, logging.level@level, logging@configure, logging.appenders[0]@class"
CA="logging.appenders[0].threshold, logging.appenders[0].logFormat, logging.appenders[0].timeZone.ID, logging.appenders[0].target"
CA1=${CA//\[0\]/[1]}
FA="logging.appenders[0].currentLogFilename, logging.appenders[0].archive, logging.appenders[0].archivedLogFilenamePattern, logging.appenders[0].archivedFileCount, logging.appenders[0].maxFileSize.toBytes(), logging.appenders[0].totalSizeCap.toBytes()"
lb() { local out="" n; for n in "$@"; do out+="${out:+, }logback:$n@level, logback:$n@effective, logback:$n@additive, logback:$n@appenders"; done; printf '%s' "$out"; }
mk logging-absent "$LP, $CA, $(lb ROOT)" "" ""
mk logging-null "$LP, $CA, $(lb ROOT)" "" "logging: ~"
mk logging-empty "$LP, $CA, $(lb ROOT)" "" "logging: {}"
mk logging-scalar "" "" "logging: x"
mk logging-list "" "" "logging: [x]"
lg type-default "$LP" "  type: default"
lg type-external "logging@class" "  type: external"
lg type-external-keys "" "  type: external
  level: DEBUG"
lg type-bogus "$LP" "  type: bogus"
lg type-null "" "  type: ~"
lg unknown "" "  fooBar: 1"
# Case-only variants get their own suffix: the file names must differ on a case-insensitive disk.
for l in ALL TRACE DEBUG INFO WARN ERROR OFF bogus 5; do
  lg "level-$l" "$LP, $(lb ROOT)" "  level: $l"
done
lg level-lower "$LP, $(lb ROOT)" "  level: debug"
lg level-mixed "$LP, $(lb ROOT)" "  level: Warn"
lg level-off-unquoted "$LP, $(lb ROOT)" "  level: off"
lg level-off-quoted "$LP, $(lb ROOT)" "  level: 'off'"
lg level-on "$LP, $(lb ROOT)" "  level: on"
lg level-empty "$LP, $(lb ROOT)" "  level: ''"
lg level-spaces "$LP, $(lb ROOT)" "  level: ' debug '"
lg level-null "" "  level: ~"
lg level-list "" "  level: [DEBUG]"
# loggers
lg loggers-null "" "  loggers: ~"
lg loggers-empty "$LP, $(lb ROOT a)" "  loggers: {}"
lg loggers-scalar "" "  loggers: x"
lg loggers-list "" "  loggers: [a]"
lg loggers-strings "logging@configure, $(lb a a.b c d e f g)" "  loggers:
    a: DEBUG
    a.b: off
    c: on
    d: bogus
    e: ''
    f: 'off'
    g: Warn"
lg loggers-hierarchy "logging@configure, $(lb ROOT a a.b a.b.c a.bc b a\$b)" "  level: WARN
  loggers:
    a: DEBUG
    a.b: ERROR"
lg loggers-root "logging@configure, $(lb ROOT)" "  level: WARN
  loggers:
    ROOT: DEBUG"
lg loggers-root-lower "logging@configure, $(lb ROOT root)" "  level: WARN
  loggers:
    root: ERROR"
lg loggers-root-object "logging@configure, $(lb ROOT)" "  level: WARN
  loggers:
    ROOT: {level: TRACE, additive: false, appenders: [{type: console}]}"
lg loggers-trailing-dot "logging@configure, $(lb a. a a.x)" "  loggers:
    a.: DEBUG"
lg loggers-empty-name "logging@configure, $(lb ROOT)" "  level: WARN
  loggers:
    '': DEBUG"
lg logger-object "logging@configure, $(lb a ROOT)" "  loggers:
    a:
      level: DEBUG
      additive: false
      appenders: [{type: console, threshold: WARN}]"
lg logger-object-nolevel "logging@configure, $(lb a)" "  loggers:
    a: {additive: false}"
lg logger-object-empty "logging@configure, $(lb a)" "  loggers:
    a: {}"
lg logger-object-level-null "logging@configure, $(lb a)" "  loggers:
    a: {level: ~}"
lg logger-object-level-off "logging@configure, $(lb a)" "  loggers:
    a: {level: off}"
lg logger-additive-maybe "logging@configure" "  loggers:
    a: {additive: maybe}"
lg logger-additive-null "logging@configure, $(lb a)" "  loggers:
    a: {additive: ~}"
lg logger-unknown "logging@configure" "  loggers:
    a: {level: DEBUG, fooBar: 1}"
lg logger-null "logging@configure" "  loggers:
    a: ~"
lg logger-number "logging@configure" "  loggers:
    a: 5"
lg logger-list "logging@configure" "  loggers:
    a: [DEBUG]"
lg logger-appenders-null "logging@configure" "  loggers:
    a: {appenders: ~}"
lg logger-appenders-scalar "logging@configure" "  loggers:
    a: {appenders: x}"
lg logger-appender-bogus "logging@configure" "  loggers:
    a: {appenders: [{type: bogus}]}"
lg logger-appender-notype "logging@configure" "  loggers:
    a: {appenders: [{threshold: INFO}]}"
lg logger-appender-unknown "logging@configure" "  loggers:
    a: {appenders: [{type: console, fooBar: 1}]}"
lg logger-appender-target-null "logging@configure" "  loggers:
    a: {appenders: [{type: console, target: ~}]}"
lg logger-appender-queue0 "logging@configure, $(lb a)" "  loggers:
    a: {appenders: [{type: console, queueSize: 0}]}"
lg logger-appender-rate0 "logging@configure" "  loggers:
    a: {appenders: [{type: console, messageRate: 0s}]}"
lg logger-appender-rate-over "logging@configure, $(lb a)" "  loggers:
    a: {appenders: [{type: console, messageRate: 2 minutes}]}"
lg logger-appender-lenient "logging@configure, $(lb a)" "  loggers:
    a: {appenders: [{type: console, threshold: ~, timeZone: bogus, discardingThreshold: -5}]}"
lg logger-appender-timezone-null "logging@configure" "  loggers:
    a: {appenders: [{type: console, timeZone: ~}]}"
lg logger-appender-filters-null "logging@configure" "  loggers:
    a: {appenders: [{type: console, filterFactories: ~}]}"
lg logger-appender-layout "logging@configure" "  loggers:
    a: {appenders: [{type: console, layout: {type: json}}]}"
lg logger-appender-null-item "logging@configure" "  loggers:
    a: {appenders: [~]}"
lg logger-level-list "logging@configure" "  loggers:
    a: {level: [DEBUG]}"
lg logger-level-number "logging@configure, $(lb a)" "  loggers:
    a: {level: 5}"
lg logger-additive-text "logging@configure, $(lb a)" "  loggers:
    a: {additive: 'false'}"
lg logger-additive-number "logging@configure, $(lb a)" "  loggers:
    a: {additive: 0}"
lg logger-appender-syslog "logging@configure, $(lb a)" "  loggers:
    a: {appenders: [{type: syslog}]}"
lg logger-appender-file "" "  loggers:
    a: {appenders: [{type: file, archive: false, currentLogFilename: /tmp/cfg11.log}]}"
# CFG-13: logger objects are bound without Bean Validation, so FileAppenderFactory's
# @ValidationMethods do not run for their file appenders.
lg logger-appender-file-nopattern "logging@configure, $(lb a)" "  loggers:
    a: {appenders: [{type: file, currentLogFilename: /tmp/cfg13-nopattern.log}]}"
lg logger-appender-file-maxsize-noi "logging@configure, $(lb a)" "  loggers:
    a: {appenders: [{type: file, currentLogFilename: /tmp/cfg13-noi.log, archivedLogFilenamePattern: /tmp/cfg13-%d.log, maxFileSize: 1MiB}]}"
# appenders
lg appenders-null "" "  appenders: ~"
lg appenders-empty "$LP, $(lb ROOT)" "  appenders: []"
lg appenders-scalar "" "  appenders: x"
lg appenders-null-item "logging@configure" "  appenders: [~]"
lg appender-notype "" "  appenders: [{threshold: INFO}]"
lg appender-type-null "" "  appenders: [{type: ~}]"
lg appender-bogus "" "  appenders: [{type: bogus}]"
lg appender-upper "" "  appenders: [{type: CONSOLE}]"
for t in syslog tcp udp tls; do
  lg "appender-$t" "logging.appenders[0]@class" "  appenders: [{type: $t}]"
done
lg appender-unknown "" "  appenders: [{type: console, fooBar: 1}]"
lg console-defaults "$LP, $CA" "  appenders: [{type: console}]"
lg console-two "$LP, $CA, logging.appenders[1]@class, $CA1, $(lb ROOT)" "  appenders: [{type: console}, {type: console, target: stderr}]"
for v in stdout STDERR; do lg "console-target-$v" "$CA" "  appenders: [{type: console, target: $v}]"; done
lg console-target-mixed "$CA" "  appenders: [{type: console, target: Stderr}]"
lg console-target-bogus "" "  appenders: [{type: console, target: bogus}]"
lg console-target-null "" "  appenders: [{type: console, target: ~}]"
lg console-target-dash "$CA" "  appenders: [{type: console, target: ' std-err '}]"
for v in WARN OFF ALL bogus; do lg "console-threshold-$v" "$CA" "  appenders: [{type: console, threshold: $v}]"; done
lg console-threshold-lower "$CA" "  appenders: [{type: console, threshold: debug}]"
lg console-threshold-off-unquoted "$CA" "  appenders: [{type: console, threshold: off}]"
lg console-threshold-null "$CA" "  appenders: [{type: console, threshold: ~}]"
lg console-logformat "$CA" "  appenders: [{type: console, logFormat: '%-5level %logger: %msg%n'}]"
lg console-logformat-empty "$CA" "  appenders: [{type: console, logFormat: ''}]"
lg console-logformat-null "$CA" "  appenders: [{type: console, logFormat: ~}]"
lg console-timezone-lower-utc "$CA" "  appenders: [{type: console, timeZone: utc}]"
lg console-timezone-lower-paris "$CA" "  appenders: [{type: console, timeZone: europe/paris}]"
for v in UTC Europe/Paris Etc/UTC bogus system GMT GMT+2 GMT-05:30 UTC+2 PST EST Z Local ''; do
  lg "console-timezone-$(echo "$v" | tr -dc 'A-Za-z0-9+-')" "$CA" "  appenders: [{type: console, timeZone: '$v'}]"
done
lg console-timezone-null "" "  appenders: [{type: console, timeZone: ~}]"
lg console-timezone-number "$CA" "  appenders: [{type: console, timeZone: 5}]"
lg console-queuesize "logging.appenders[0].queueSize" "  appenders: [{type: console, queueSize: 10}]"
lg console-queuesize-0 "" "  appenders: [{type: console, queueSize: 0}]"
lg console-queuesize-null "logging.appenders[0].queueSize" "  appenders: [{type: console, queueSize: ~}]"
lg console-queuesize-text "" "  appenders: [{type: console, queueSize: abc}]"
lg console-discarding "logging.appenders[0].discardingThreshold" "  appenders: [{type: console, discardingThreshold: 0}]"
lg console-discarding-default "logging.appenders[0].discardingThreshold" "  appenders: [{type: console, discardingThreshold: -1}]"
lg console-neverblock "" "  appenders: [{type: console, neverBlock: true}]"
lg console-neverblock-false "" "  appenders: [{type: console, neverBlock: false}]"
lg console-messagerate "logging.appenders[0].messageRate" "  appenders: [{type: console, messageRate: 1s}]"
lg console-messagerate-0 "" "  appenders: [{type: console, messageRate: 0s}]"
lg console-messagerate-max "logging.appenders[0].messageRate" "  appenders: [{type: console, messageRate: 1 minute}]"
lg console-messagerate-over "" "  appenders: [{type: console, messageRate: 2 minutes}]"
lg console-messagerate-null "logging.appenders[0].messageRate" "  appenders: [{type: console, messageRate: ~}]"
lg console-messagerate-bare "" "  appenders: [{type: console, messageRate: 5}]"
lg console-callerdata "logging.appenders[0].includeCallerData" "  appenders: [{type: console, includeCallerData: true}]"
lg console-callerdata-false "logging.appenders[0].includeCallerData" "  appenders: [{type: console, includeCallerData: false}]"
lg console-filters-empty "logging.appenders[0].filterFactories" "  appenders: [{type: console, filterFactories: []}]"
lg console-filters-uri "" "  appenders: [{type: console, filterFactories: [{type: uri, uris: [/ping]}]}]"
lg console-filters-bogus "" "  appenders: [{type: console, filterFactories: [{type: bogus}]}]"
lg console-filters-null "" "  appenders: [{type: console, filterFactories: ~}]"
lg console-layout-null "logging.appenders[0].layout" "  appenders: [{type: console, layout: ~}]"
lg console-layout-json "" "  appenders: [{type: console, layout: {type: json}}]"
lg console-layout-empty "" "  appenders: [{type: console, layout: {}}]"
lg console-violations "" "  appenders: [{type: console, queueSize: 0, messageRate: 0s, target: ~}, {type: console, queueSize: -1}]"
# file appenders
lg file-all "$LP, $FA" "  appenders:
    - type: file
      currentLogFilename: /var/log/reaper.log
      archive: true
      archivedLogFilenamePattern: /var/log/reaper-%d-%i.log.gz
      archivedFileCount: 7
      maxFileSize: 10MiB
      totalSizeCap: 1GiB
      bufferSize: 16KiB
      immediateFlush: false
      threshold: INFO
      timeZone: Europe/Paris
      logFormat: '%m%n'"
lg file-defaults "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%d.log}]"
lg file-noarchive "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false}]"
lg file-noarchive-noname "" "  appenders: [{type: file, archive: false}]"
lg file-noname "$FA" "  appenders: [{type: file, archivedLogFilenamePattern: /r-%d.log}]"
lg file-nopattern "" "  appenders: [{type: file, currentLogFilename: /r.log}]"
lg file-count-0 "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%d.log, archivedFileCount: 0}]"
lg file-count-neg "" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%d.log, archivedFileCount: -1}]"
lg file-count-null "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%d.log, archivedFileCount: ~}]"
lg file-maxsize-i "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%i.log, maxFileSize: 1MB}]"
lg file-maxsize-noi "" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%d.log, maxFileSize: 1MB}]"
lg file-i-nomaxsize "" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%i.log}]"
lg file-cap-i "" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%i.log, maxFileSize: 1MB, totalSizeCap: 10MB}]"
lg file-cap-d "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archivedLogFilenamePattern: /r-%d.log, totalSizeCap: 10MB}]"
lg file-maxsize-bare "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, maxFileSize: 1024}]"
lg file-maxsize-null "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, maxFileSize: ~}]"
lg file-buffer-0 "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, bufferSize: 0B}]"
lg file-buffer-null "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, bufferSize: ~}]"
lg file-buffer "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, bufferSize: 1KiB}]"
lg file-flush "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, immediateFlush: false}]"
lg file-archive-null "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archive: ~}]"
lg file-name-null "$FA" "  appenders: [{type: file, archivedLogFilenamePattern: /r-%d.log, currentLogFilename: ~}]"
lg file-unknown "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, fooBar: 1}]"
lg file-target "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, target: stdout}]"
lg file-violations "" "  appenders: [{type: file, archivedFileCount: -1, bufferSize: 0B, archivedLogFilenamePattern: /r-%i.log}]"
lg file-buffer-1 "" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, bufferSize: 1B}]"
lg file-noarchive-pattern-i "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, archivedLogFilenamePattern: /r-%i.log}]"
lg file-noarchive-max "$FA" "  appenders: [{type: file, currentLogFilename: /r.log, archive: false, maxFileSize: 1MiB, totalSizeCap: 1GiB}]"
lg file-max-cap "$FA" "  appenders: [{type: file, archivedLogFilenamePattern: /r-%d-%i.log, maxFileSize: 1MiB, totalSizeCap: 1GiB}]"
for z in GMT+10 GMT+:30 GMT++2 GMT+2a GMT+123:00 /UTC Europe/ Europe//Paris GMT+1:5a; do
  n=$(printf '%s' "$z" | tr '/+:' 'spc'); lg "console-timezone-x-$n" "$CA" "  appenders: [{type: console, timeZone: '$z'}]"
done

# cassandra-* (CAS-03): the cassandra block, read as dropwizard-cassandra 4.0.0 binds it, with
# storageType: cassandra. ReaperApplicationConfiguration has no @Valid on it: Java checks no
# constraint inside the block, so these record Jackson's binding and the bound values.
G="getCassandraFactory()"
# cs name probes block-lines: a case with Cassandra storage and the given cassandra block body.
# The block gets what Java needs to start (a keyspace, a contact point, a local datacenter)
# unless the body sets that key itself.
cs() {
  local body=$3 k
  for k in "sessionKeyspaceName: reaper_db" "contactPoints: [{host: 127.0.0.1, port: 9042}]" \
    "loadBalancingPolicy: {type: default, localDataCenter: dc1}"; do
    case $'\n'"$body" in *$'\n'"  ${k%%:*}:"*) ;; *) body+=$'\n'"  $k";; esac
  done
  mk "cassandra-$1" "$2" storageType "storageType: cassandra
cassandra:
$body"
}
# The block with every honored key set; cfull omits the key $1 and adds the lines $2.
FULL_KEYS="type sessionName sessionKeyspaceName contactPoints loadBalancingPolicy retryPolicy schemaOptions requestOptionsFactory authProvider ssl"
full_line() {
  case $1 in
    type) echo "  type: basic";;
    sessionName) echo "  sessionName: s";;
    sessionKeyspaceName) echo "  sessionKeyspaceName: reaper_db";;
    contactPoints) echo "  contactPoints: [{host: h1, port: 9042}, {host: h2, port: 9043}]";;
    loadBalancingPolicy) echo "  loadBalancingPolicy: {type: default, localDataCenter: dc1}";;
    retryPolicy) echo "  retryPolicy: {type: default}";;
    schemaOptions) echo "  schemaOptions: {agreementIntervalMilliseconds: 2000, agreementTimeoutSeconds: 20, agreementWarnOnFailure: false}";;
    requestOptionsFactory) echo "  requestOptionsFactory: {requestTimeout: 10s, requestDefaultIdempotence: true}";;
    authProvider) echo "  authProvider: {type: plain-text, username: u, password: p}";;
    ssl) echo "  ssl: {type: jdk}";;
  esac
}
cfull() { for k in $FULL_KEYS; do [ "$k" = "${1:-}" ] || full_line "$k"; done; [ -z "${2:-}" ] || printf '%s\n' "$2"; }
FP="$G@class, $G.sessionName, $G.sessionKeyspaceName, $G.contactPoints[0].host, $G.contactPoints[0].port, $G.contactPoints[1].host, $G.contactPoints[1].port, $G.contactPoints[2].host, $G.loadBalancingPolicy@class, $G.loadBalancingPolicy.localDataCenter, $G.retryPolicy@class, $G.schemaOptions.agreementIntervalMilliseconds, $G.schemaOptions.agreementTimeoutSeconds, $G.schemaOptions.agreementWarnOnFailure, $G.requestOptionsFactory.requestTimeout, $G.requestOptionsFactory.requestDefaultIdempotence, $G.authProvider@class, $G.authProvider.username, $G.authProvider.password, $G.ssl@class, $G.addressTranslator@class"
cs full "$FP" "$(cfull)"
for k in $FULL_KEYS; do
  cs "null-$k" "$FP" "$(cfull "$k" "  $k: ~")"
  mk "cassandra-absent-$k" "$FP" storageType "storageType: cassandra
cassandra:
$(cfull "$k")"
done
# Java's defaults: no block, an empty one, type only.
DP="$G@class, $G.sessionName, $G.sessionKeyspaceName, $G.contactPoints[0].host, $G.loadBalancingPolicy@class, $G.retryPolicy, $G.schemaOptions, $G.requestOptionsFactory, $G.authProvider, $G.ssl, $G.addressTranslator, $G.metricsEnabled, $G.validationQuery, $G.compression, $G.protocolVersion, $G.shutdownGracePeriod, $G.healthCheckTimeout, $G.timestampGenerator@class, $G.reconnectionPolicyFactory@class, $G.reconnectionPolicyFactory.baseConnectionDelay, $G.reconnectionPolicyFactory.maxReconnectionDelay, $G.speculativeExecutionPolicy, $G.poolingOptions, $G.cassandraOptions, $G.sessionMetrics, $G.nodeMetrics"
mk cassandra-block-absent "$DP" storageType "storageType: cassandra"
mk cassandra-block-null "$G" storageType "storageType: cassandra
cassandra: ~"
mk cassandra-block-empty "" storageType "storageType: cassandra
cassandra: {}"
mk cassandra-block-scalar "" storageType "storageType: cassandra
cassandra: x"
mk cassandra-block-list "" storageType "storageType: cassandra
cassandra: [1, 2]"
cs type-only "$DP" "  type: basic"
cs type-bogus "" "  type: bogus"
cs type-null "" "  type: ~
  contactPoints: [{host: h, port: 9042}]"
cs type-upper "" "  type: Basic"
cs type-last "$G@class, $G.sessionName" "  sessionName: s
  type: basic"
cs unknown-key "" "  type: basic
  fooBar: 1"
# Honored scalars, typed wrong.
cs sessionname-number "$G.sessionName" "  type: basic
  sessionName: 5"
cs sessionname-list "" "  type: basic
  sessionName: [a]"
cs keyspace-empty "$G.sessionKeyspaceName" "  type: basic
  sessionKeyspaceName: ''"
# contactPoints.
CP="$G.contactPoints[0].host, $G.contactPoints[0].port"
cs cp-empty "$G.contactPoints, $CP" "  type: basic
  contactPoints: []"
cs cp-no-port "$CP" "  type: basic
  contactPoints: [{host: h}]"
cs cp-no-host "$CP" "  type: basic
  contactPoints: [{port: 9042}]"
cs cp-port-string "$CP" "  type: basic
  contactPoints: [{host: h, port: '9042'}]"
cs cp-port-text "" "  type: basic
  contactPoints: [{host: h, port: abc}]"
cs cp-port-range "$CP" "  type: basic
  contactPoints: [{host: h, port: 70000}]"
cs cp-port-zero "$CP" "  type: basic
  contactPoints: [{host: h, port: 0}]"
cs cp-port-null "$CP" "  type: basic
  contactPoints: [{host: h, port: ~}]"
cs cp-port-float "$CP" "  type: basic
  contactPoints: [{host: h, port: 9042.0}]"
cs cp-host-null "$CP" "  type: basic
  contactPoints: [{host: ~, port: 9042}]"
cs cp-host-empty "$CP" "  type: basic
  contactPoints: [{host: '', port: 9042}]"
cs cp-host-number "$CP" "  type: basic
  contactPoints: [{host: 10, port: 9042}]"
cs cp-item-null "$CP" "  type: basic
  contactPoints: [~]"
cs cp-scalar "" "  type: basic
  contactPoints: h"
cs cp-item-scalar "" "  type: basic
  contactPoints: [h]"
cs cp-mapping "" "  type: basic
  contactPoints: {host: h, port: 9042}"
cs cp-unknown "" "  type: basic
  contactPoints: [{host: h, port: 9042, fooBar: 1}]"
# loadBalancingPolicy.
LB="$G.loadBalancingPolicy@class, $G.loadBalancingPolicy.localDataCenter, $G.loadBalancingPolicy.slowAvoidance, $G.loadBalancingPolicy.dataCenterFailoverAllowLocalConsistencyLevels, $G.loadBalancingPolicy.dcFailoverMaxNodesPerRemoteDc"
cs lb-default-nodc "$LB" "  type: basic
  loadBalancingPolicy: {type: default}"
cs lb-basic "$LB" "  type: basic
  loadBalancingPolicy: {type: basic, localDataCenter: dc1}"
cs lb-inferring "$LB" "  type: basic
  loadBalancingPolicy: {type: data-center-inferring, localDataCenter: dc1}"
cs lb-bogus "" "  type: basic
  loadBalancingPolicy: {type: bogus}"
cs lb-notype "" "  type: basic
  loadBalancingPolicy: {localDataCenter: dc1}"
cs lb-dc-null "$LB" "  type: basic
  loadBalancingPolicy: {type: default, localDataCenter: ~}"
cs lb-dc-empty "$LB" "  type: basic
  loadBalancingPolicy: {type: default, localDataCenter: ''}"
cs lb-slow "$LB" "  type: basic
  loadBalancingPolicy: {type: default, slowAvoidance: false}"
cs lb-failover-local "$LB" "  type: basic
  loadBalancingPolicy: {type: default, dataCenterFailoverAllowLocalConsistencyLevels: true}"
cs lb-failover-nodes "$LB" "  type: basic
  loadBalancingPolicy: {type: default, dcFailoverMaxNodesPerRemoteDc: 2}"
cs lb-unknown "" "  type: basic
  loadBalancingPolicy: {type: default, fooBar: 1}"
cs lb-scalar "" "  type: basic
  loadBalancingPolicy: default"
# retryPolicy.
cs retry-default "$G.retryPolicy@class" "  type: basic
  retryPolicy: {type: default}"
cs retry-downgrading "$G.retryPolicy@class" "  type: basic
  retryPolicy: {type: consistency-downgrading}"
cs retry-bogus "" "  type: basic
  retryPolicy: {type: bogus}"
cs retry-empty "" "  type: basic
  retryPolicy: {}"
cs retry-unknown "" "  type: basic
  retryPolicy: {type: default, fooBar: 1}"
# schemaOptions.
SO="$G.schemaOptions.agreementIntervalMilliseconds, $G.schemaOptions.agreementTimeoutSeconds, $G.schemaOptions.agreementWarnOnFailure"
cs schema-empty "$SO" "  type: basic
  schemaOptions: {}"
cs schema-nulls "$SO" "  type: basic
  schemaOptions: {agreementIntervalMilliseconds: ~, agreementTimeoutSeconds: ~, agreementWarnOnFailure: ~}"
cs schema-text "" "  type: basic
  schemaOptions: {agreementTimeoutSeconds: abc}"
cs schema-string-number "$SO" "  type: basic
  schemaOptions: {agreementTimeoutSeconds: '15', agreementIntervalMilliseconds: '300', agreementWarnOnFailure: 'false'}"
cs schema-negative "$SO" "  type: basic
  schemaOptions: {agreementTimeoutSeconds: -1, agreementIntervalMilliseconds: 0}"
cs schema-duration "" "  type: basic
  schemaOptions: {agreementTimeoutSeconds: 10s}"
cs schema-unknown "" "  type: basic
  schemaOptions: {fooBar: 1}"
cs schema-scalar "" "  type: basic
  schemaOptions: x"
# requestOptionsFactory.
RO="$G.requestOptionsFactory.requestTimeout, $G.requestOptionsFactory.requestDefaultIdempotence, $G.requestOptionsFactory.requestConsistency, $G.requestOptionsFactory.requestPageSize, $G.requestOptionsFactory.requestSerialConsistency"
cs request-empty "$RO" "  type: basic
  requestOptionsFactory: {}"
cs request-nulls "$RO" "  type: basic
  requestOptionsFactory: {requestTimeout: ~, requestDefaultIdempotence: ~}"
cs request-timeout-bare "" "  type: basic
  requestOptionsFactory: {requestTimeout: 10}"
cs request-timeout-ms "$RO" "  type: basic
  requestOptionsFactory: {requestTimeout: 1500ms}"
cs request-timeout-minutes "$RO" "  type: basic
  requestOptionsFactory: {requestTimeout: 2 minutes}"
cs request-timeout-iso "" "  type: basic
  requestOptionsFactory: {requestTimeout: PT10S}"
cs request-timeout-zero "$RO" "  type: basic
  requestOptionsFactory: {requestTimeout: 0s}"
cs request-idempotence-false "$RO" "  type: basic
  requestOptionsFactory: {requestDefaultIdempotence: false}"
cs request-idempotence-text "" "  type: basic
  requestOptionsFactory: {requestDefaultIdempotence: maybe}"
cs request-consistency "$RO" "  type: basic
  requestOptionsFactory: {requestConsistency: QUORUM}"
cs request-serial "$RO" "  type: basic
  requestOptionsFactory: {requestSerialConsistency: SERIAL}"
cs request-pagesize "$RO" "  type: basic
  requestOptionsFactory: {requestPageSize: 100}"
cs request-unknown "" "  type: basic
  requestOptionsFactory: {fooBar: 1}"
cs request-typed "" "  type: basic
  requestOptionsFactory: {type: default}"
# authProvider (the password is a sentinel: it must never be printed by Go).
AP="$G.authProvider@class, $G.authProvider.username, $G.authProvider.password"
cs auth-no-password "$AP" "  type: basic
  authProvider: {type: plain-text, username: u}"
cs auth-no-username "$AP" "  type: basic
  authProvider: {type: plain-text, password: s3cr3t-sentinel}"
cs auth-nulls "$AP" "  type: basic
  authProvider: {type: plain-text, username: ~, password: ~}"
cs auth-bogus "" "  type: basic
  authProvider: {type: bogus, username: u, password: s3cr3t-sentinel}"
cs auth-notype "" "  type: basic
  authProvider: {username: u, password: s3cr3t-sentinel}"
cs auth-unknown "" "  type: basic
  authProvider: {type: plain-text, username: u, password: s3cr3t-sentinel, fooBar: 1}"
cs auth-password-list "" "  type: basic
  authProvider: {type: plain-text, username: u, password: [s3cr3t-sentinel]}"
cs auth-password-number "$AP" "  type: basic
  authProvider: {type: plain-text, username: u, password: 12345}"
# ssl.
cs ssl-default "$G.ssl@class" "  type: basic
  ssl: {type: default, keyStorePath: /ks, keyStorePassword: s3cr3t-sentinel, trustStorePath: /ts, trustStorePassword: s3cr3t-sentinel, hostValidation: true, cipherSuites: [a]}"
cs ssl-sni "$G.ssl@class" "  type: basic
  ssl: {type: sni}"
cs ssl-bogus "" "  type: basic
  ssl: {type: bogus}"
cs ssl-empty "" "  type: basic
  ssl: {}"
cs ssl-unknown "" "  type: basic
  ssl: {type: jdk, fooBar: 1}"
cs ssl-scalar "" "  type: basic
  ssl: jdk"
# addressTranslator (multiIpPerNode is what the image writes).
cs at-multi "$G.addressTranslator@class" "  type: basic
  addressTranslator: {type: multiIpPerNode}"
cs at-multi-translations "$G.addressTranslator@class, $G.addressTranslator.addressTranslations" "  type: basic
  addressTranslator:
    type: multiIpPerNode
    ipTranslations:
      - {from: 10.0.0.1, to: h1}
      - {from: 10.0.0.2, to: h2}"
cs at-multi-from-empty "$G.addressTranslator@class" "  type: basic
  addressTranslator: {type: multiIpPerNode, ipTranslations: [{from: '', to: h1}]}"
cs at-ec2 "$G.addressTranslator@class" "  type: basic
  addressTranslator: {type: ec2-multi-region}"
cs at-bogus "" "  type: basic
  addressTranslator: {type: bogus}"
cs at-empty "" "  type: basic
  addressTranslator: {}"
cs at-ec2-unknown "" "  type: basic
  addressTranslator: {type: ec2-multi-region, fooBar: 1}"
# The fields Go does not honor, each set to a value that is not its default (and the defaults).
cs metrics-enabled "$G.metricsEnabled" "  type: basic
  metricsEnabled: false"
cs metrics-enabled-null "$G.metricsEnabled" "  type: basic
  metricsEnabled: ~"
cs validation-query "$G.validationQuery" "  type: basic
  validationQuery: SELECT now() FROM system.local"
cs validation-query-null "$G.validationQuery" "  type: basic
  validationQuery: ~"
cs compression-none "$G.compression" "  type: basic
  compression: none"
cs compression-snappy "$G.compression" "  type: basic
  compression: snappy"
cs compression-lz4 "$G.compression" "  type: basic
  compression: lz4"
cs compression-upper "$G.compression" "  type: basic
  compression: LZ4"
cs compression-null "$G.compression" "  type: basic
  compression: ~"
cs protocol-default "$G.protocolVersion@class, $G.protocolVersion.version" "  type: basic
  protocolVersion: {type: default, version: V4}"
cs protocol-dse "$G.protocolVersion@class, $G.protocolVersion.version" "  type: basic
  protocolVersion: {type: dse, version: DSE_V2}"
cs protocol-bogus-version "" "  type: basic
  protocolVersion: {type: default, version: V99}"
cs protocol-bogus "" "  type: basic
  protocolVersion: {type: bogus}"
cs protocol-null "$G.protocolVersion" "  type: basic
  protocolVersion: ~"
cs options-empty "$G.cassandraOptions" "  type: basic
  cassandraOptions: []"
cs options-null "$G.cassandraOptions" "  type: basic
  cassandraOptions: ~"
cs options-string "$G.cassandraOptions[0]@class, $G.cassandraOptions[0].name, $G.cassandraOptions[0].value" "  type: basic
  cassandraOptions: [{type: string, name: basic.request.consistency, value: ONE}]"
cs options-duration "$G.cassandraOptions[0]@class, $G.cassandraOptions[0].value" "  type: basic
  cassandraOptions: [{type: duration, name: basic.request.timeout, value: PT5S}]"
cs options-bogus "" "  type: basic
  cassandraOptions: [{type: bogus, name: a, value: b}]"
cs speculative-none "$G.speculativeExecutionPolicy@class" "  type: basic
  speculativeExecutionPolicy: {type: none}"
cs speculative-constant "$G.speculativeExecutionPolicy@class" "  type: basic
  speculativeExecutionPolicy: {type: constant, delay: 1s, maxSpeculativeExecutions: 2}"
cs speculative-constant-zero "$G.speculativeExecutionPolicy@class" "  type: basic
  speculativeExecutionPolicy: {type: constant, maxSpeculativeExecutions: 0}"
cs speculative-null "$G.speculativeExecutionPolicy" "  type: basic
  speculativeExecutionPolicy: ~"
cs pooling-empty "$G.poolingOptions@class" "  type: basic
  poolingOptions: {}"
cs pooling-set "$G.poolingOptions.maxRequestsPerConnection, $G.poolingOptions.heartbeatInterval" "  type: basic
  poolingOptions: {maxRequestsPerConnection: 10, maxRemoteConnections: 1, maxLocalConnections: 2, heartbeatInterval: 30s, connectionConnectTimeout: 5s}"
cs pooling-null "$G.poolingOptions" "  type: basic
  poolingOptions: ~"
cs pooling-unknown "" "  type: basic
  poolingOptions: {fooBar: 1}"
cs shutdown-grace "$G.shutdownGracePeriod" "  type: basic
  shutdownGracePeriod: 5s"
cs shutdown-grace-null "$G.shutdownGracePeriod" "  type: basic
  shutdownGracePeriod: ~"
cs shutdown-grace-iso "" "  type: basic
  shutdownGracePeriod: PT5S"
cs healthcheck-timeout "$G.healthCheckTimeout" "  type: basic
  healthCheckTimeout: 1s"
cs healthcheck-timeout-null "$G.healthCheckTimeout" "  type: basic
  healthCheckTimeout: ~"
cs timestamp-server "$G.timestampGenerator@class" "  type: basic
  timestampGenerator: {type: server}"
cs timestamp-thread "$G.timestampGenerator@class" "  type: basic
  timestampGenerator: {type: thread}"
cs timestamp-atomic "$G.timestampGenerator@class" "  type: basic
  timestampGenerator: {type: atomic}"
cs timestamp-null "$G.timestampGenerator" "  type: basic
  timestampGenerator: ~"
cs timestamp-bogus "" "  type: basic
  timestampGenerator: {type: bogus}"
cs reconnection-constant "$G.reconnectionPolicyFactory@class, $G.reconnectionPolicyFactory.delay" "  type: basic
  reconnectionPolicyFactory: {type: constant, delay: 1s}"
cs reconnection-exponential "$G.reconnectionPolicyFactory@class, $G.reconnectionPolicyFactory.baseConnectionDelay, $G.reconnectionPolicyFactory.maxReconnectionDelay" "  type: basic
  reconnectionPolicyFactory: {type: exponential}"
cs reconnection-exponential-set "$G.reconnectionPolicyFactory.baseConnectionDelay, $G.reconnectionPolicyFactory.maxReconnectionDelay" "  type: basic
  reconnectionPolicyFactory: {type: exponential, baseConnectionDelay: 2s, maxReconnectionDelay: 2 minutes}"
cs reconnection-null "$G.reconnectionPolicyFactory" "  type: basic
  reconnectionPolicyFactory: ~"
cs reconnection-bogus "" "  type: basic
  reconnectionPolicyFactory: {type: bogus}"
cs session-metrics "$G.sessionMetrics" "  type: basic
  sessionMetrics: [cql-requests]"
cs node-metrics "$G.nodeMetrics" "  type: basic
  nodeMetrics: [pool.open-connections]"
cs session-metrics-null "$G.sessionMetrics" "  type: basic
  sessionMetrics: ~"
cs session-metrics-scalar "$G.sessionMetrics" "  type: basic
  sessionMetrics: cql-requests"
# The storage-related top-level keys with Cassandra storage, and storageType's case.
TOP="activateQueryLogger, enableConcurrentMigrations, enforcedLocalNode, enforcedLocalClusterName, enforcedLocalDatacenter"
mk cassandra-top-val "$TOP" storageType "storageType: cassandra
activateQueryLogger: true
enableConcurrentMigrations: false
enforcedLocalNode: n1
enforcedLocalClusterName: c1
enforcedLocalDatacenter: dc1
cassandra:
$(cfull)"
mk cassandra-top-null "$TOP" storageType "storageType: cassandra
activateQueryLogger: ~
enableConcurrentMigrations: ~
enforcedLocalNode: ~
enforcedLocalClusterName: ~
enforcedLocalDatacenter: ~
cassandra:
$(cfull)"
mk cassandra-top-empty "$TOP" storageType "storageType: cassandra
enforcedLocalNode: ''
enforcedLocalClusterName: ''
enforcedLocalDatacenter: ''
cassandra:
$(cfull)"
mk cassandra-top-absent "$TOP" storageType "storageType: cassandra
cassandra:
$(cfull)"
mk cassandra-top-text "" storageType "storageType: cassandra
enableConcurrentMigrations: maybe
cassandra:
$(cfull)"
mk cassandra-top-enforced-list "" storageType "storageType: cassandra
enforcedLocalNode: [a]
cassandra:
$(cfull)"
# Case-only variants get their own suffix: the file names must differ on a case-insensitive disk.
for v in Cassandra:mixed CASSANDRA:upper cassandra:lower; do
  mk "cassandra-storage-${v#*:}" "storageType, $G.sessionName" storageType "storageType: ${v%:*}
cassandra:
$(cfull)"
done
# The block after storageType (document order of errors) and before it.
mk cassandra-before-storage "" storageType "cassandra:
  type: basic
  fooBar: 1
storageType: cassandra
segmentCount: abc"
# A memory-storage file keeps any cassandra block (warned).
mk cassandra-memory-list "" "" "cassandra: [1, 2]"
