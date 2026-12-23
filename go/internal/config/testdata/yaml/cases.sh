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
