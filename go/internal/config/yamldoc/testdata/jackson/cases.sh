#!/bin/bash
# Writes every <case>.yml of this directory. Run from this directory: ./cases.sh .
# Then ./capture.sh <jar> writes the matching <case>.out files.
set -eu
D=$1
base() { # $1 = key to omit (or "")
  for kv in "storageType: memory" "hangingRepairTimeoutMins: 30" "incrementalRepair: false" \
    "repairIntensity: 0.9" "repairParallelism: DATACENTER_AWARE" "repairRunThreadCount: 15"; do
    case " $1 " in *" ${kv%%:*} "*) ;; *) echo "$kv";; esac
  done
}
# mk name probe omit body
mk() { { echo "# probe: $2"; base "$3"; printf '%s\n' "$4"; } > "$D/$1.yml"; }
raw() { printf '%s' "$2" > "$D/$1.yml"; }

# vals group field omit values... : one case per value, numbered
vals() {
  local g=$1 f=$2 o=$3; shift 3; local i=0
  for v in "$@"; do i=$((i+1)); mk "${g}_$(printf %02d $i)" "$f" "$o" "$f: $v"; done
}
vals bool incrementalRepair incrementalRepair true True TRUE '"true"' yes no on off 1 0 maybe '"yes"' y n FALSE '[true]' \
  Yes YES ON Off yEs 2 -1 1.0 '"True"' '"1"' '""' '"0"' '"null"' '~' '" true "' tRUE '"tRUE"' 0x1 '{a: 1}'
vals boolw scheduleRetryOnError "" true '""' '~' '"null"' yes 1 0 2 '"True"' '"yes"' maybe 1.5
vals int hangingRepairTimeoutMins hangingRepairTimeoutMins 1.0 1.5 '"5"' 1e3 0x1F 1_000 2147483647 2147483648 -2147483649 abc '[1]' '{a: 1}' \
  '"1.0"' 010 0o10 +5 '" 5"' 1.0e0 -0 '""' true '"0x1F"' '"+5"' '"1_000"' '"010"' '"-5"' '"2147483648"' '"1e3"' \
  0b101 1:30 -0x1F 1__0 0x_1F 1e10 2147483647.5 -1.9 '"null"' '~' 0xFFFFFFFF 99999999999999999999 0777 -2147483648 '" "' \
  '!!str 5' '!!int "7"' 1_0.5 +0x10 0b_1 '"- 5"' '"５"'
vals intw purgeRecordsAfterInDays "" '""' '~' '"null"' 1.5 '"5"' abc '" "'
vals float repairIntensity repairIntensity 1 '"0.5"' .5 1e-1 .nan abc .inf '"NaN"' 0x10 1_0.5 '"1e-1"' true \
  '"abc"' '""' '~' '"null"' 1:30 '"1_0.5"' '"0x10"' 1e400 '"Infinity"' -.inf .NaN '"0x1p-1"' '"0.5d"' '"0.5f"' '" 0.5 "' \
  '"-INF"' '"+INF"' 0.5e1 1:30.5 +.5 5. 0.1_0 '"1."' '".5"' '"1e"'
vals str persistenceStoragePath "" 123 true '~' null Null '' "''" 1.50 '[a]' '{a: 1}' 0x1F yes '!!binary aGk=' '2001-12-14' \
  1e3 1_000 010 0b11 +5 -0 1.0 0x1f 1:30 '"~"' 'NULL' 'nULL' 1e400 0.1 1e-5 1e7 1e6 123456789.123 1e22 99999999999999999999 \
  -0.0 2147483648 0o10 '!!str 0x10' '!!int 0x10' '!!float 1' '!!bool yes' '!!null x' '!!foo bar' '"a\tb"' 'a  b' .5 0.000123 \
  'Off' "'yes'" '!!str' '!!int ""' 2.5e-3 100.0 1e16 123456789012345678 1.7976931348623157e308 4.9e-324
vals stropt enforcedLocalNode "" '~' 42 "''" yes
# multi-line string case
mk str_block persistenceStoragePath "" "persistenceStoragePath: |
  ab
  cd"
mk str_folded persistenceStoragePath "" "persistenceStoragePath: >-
  ab
  cd"
mk str_nan_elsewhere persistenceStoragePath "" "persistenceStoragePath: .nan"
mk str_inf_elsewhere persistenceStoragePath "" "persistenceStoragePath: -.Inf"
mk str_b60float_elsewhere persistenceStoragePath "" "persistenceStoragePath: 1:30.5"
# enum
vals enum repairParallelism repairParallelism sequential PARALLEL bogus Parallel 1 '"parallel"' ' datacenter_aware' '~'
# required null
vals required repairRunThreadCount repairRunThreadCount '~' null '' '"null"'
mk required_absent repairRunThreadCount repairRunThreadCount ""
# java.time.Duration
vals iso scheduleRetryDelay "" PT10S 10s P1D 10 pt10s PT1.5S '"PT10S"' P1W -PT1S 1.5 '~' '"10"' '"1.5"' -10 1e3 0x10 '""' \
  '" PT10S "' PT0.0000000001S P106751D P106752D PT-0.5S 'P1DT1H' true '[PT1S]' 1e30 '"abc"' 'P+1D' 9223372036854775807 9223372036854775808
mk iso_absent scheduleRetryDelay "" ""
# Dropwizard Duration
i=0
for v in 30s '30 seconds' '1 minute' 1m 10 '10 parsecs' -1s '" 30s"' 30S '30  s' '9223372036854775807 days' '9223372036854775808 s' '1 MINUTE' '0s' '"30s "' \
  '"10"' '1 ns' '5 us' '5ms' '2 hours' '3d' '1 min' '2 mins' '"30\ts"' '~' '""' 'true' '[30s]' '1.5s' '1_000s' '0x10s' '1 h' '"30s\n"'; do
  i=$((i+1)); mk "dwduration_$(printf %02d $i)" server.shutdownGracePeriod "" "server:
  shutdownGracePeriod: $v"
done
# DataSize
i=0
for v in 10MB '10 MiB' '100 KiB' 1KB 1kb 10 '10 XB' -1MB '1 byte' 0B '9223372036854775807 PB' '10 mib' '" 10MB"' '10mB' \
  '"10"' '10 bytes' '1 K' '2 kilobytes' '3 GiB' '4 tebibytes' '5 P' '"10MB "' '~' '""' '1.5MB' '10  MB' '9223372036854775807 B' '9223372036854775808 B' '"10\tMB"' '1 KIBIBYTE'; do
  i=$((i+1)); mk "datasize_$(printf %02d $i)" "logging.appenders[0].maxFileSize" "" "logging:
  appenders:
    - type: file
      currentLogFilename: /tmp/reaper-capture.log
      archive: false
      maxFileSize: $v"
done
# level
i=0
for v in DEBUG debug OFF off bogus false on true '~' warn 1 ALL Warn '" debug"' '[x]' 5000 '"off"' '""' trace Error 'INFO ' '"WARNING"' 'yes' 'n' 0x10; do
  i=$((i+1)); mk "level_$(printf %02d $i)" "logging.level, logging.level@level" "" "logging:
  level: $v"
done
# string list
mk list_flow autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: [a, b]"
mk list_block autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces:
    - a
    - b"
mk list_scalar autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: a"
mk list_empty autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: []"
mk list_null autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: ~"
mk list_items "autoScheduling.excludedKeyspaces" "" "autoScheduling:
  excludedKeyspaces: [1, true, ~, 1.5]"
mk list_nested autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: [[a]]"
mk list_map autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: {a: b}"
mk list_scalar_empty autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: ''"
# maps
mk map_loggers_flow "logging.loggers.io.cassandrareaper, logging.loggers.org" "" "logging:
  loggers: {io.cassandrareaper: DEBUG, org: off}"
mk map_loggers_block "logging.loggers.io.cassandrareaper" "" "logging:
  loggers:
    io.cassandrareaper: DEBUG"
mk map_loggers_scalar "logging.loggers" "" "logging:
  loggers: DEBUG"
mk map_loggers_unknown "logging.loggers" "" "logging:
  loggers:
    io.cassandrareaper:
      level: DEBUG
      fooBar: 1"
mk map_jmxports "jmxPorts.127.0.0.1" "" "jmxPorts:
  127.0.0.1: 7100"
mk map_jmxports_scalar "jmxPorts" "" "jmxPorts: x"
# unknown keys
mk unknown_top "" "" "fooBar: 1"
mk unknown_nested "" "" "server: {fooBar: 1}"
mk unknown_seq_item "" "" "server:
  applicationConnectors:
    - type: http
      port: 8080
      fooBar: 1"
mk unknown_case "" storageType "StorageType: memory"
mk unknown_deep "" "" "autoScheduling:
  enabled: false
  fooBar: 1"
mk unknown_null_value "" "" "fooBar: ~"
# polymorphic
mk poly_console_filekey "" "" "logging:
  appenders:
    - type: console
      currentLogFilename: /tmp/x.log"
mk poly_bogus "" "" "logging:
  appenders:
    - type: bogus"
mk poly_missing_type "" "" "logging:
  appenders:
    - threshold: INFO"
mk poly_connector_bogus "" "" "server:
  applicationConnectors:
    - type: bogus"
# duplicates
mk dup_same storageType storageType "storageType: memory
storageType: memory"
mk dup_bogus storageType storageType "storageType: memory
storageType: bogus"
mk dup_nested server.shutdownGracePeriod "" "server:
  shutdownGracePeriod: 10s
  shutdownGracePeriod: 20s"
# documents and roots
{ echo "# probe: storageType"; base ""; echo "---"; base ""; } > "$D/doc_two.yml"
{ echo "# probe: storageType"; echo "---"; base ""; } > "$D/doc_leading_marker.yml"
{ echo "# probe: storageType"; base ""; echo "..."; } > "$D/doc_end_marker.yml"
raw doc_empty ""
raw doc_comment_only "# nothing here
"
raw doc_list "- a
- b
"
raw doc_scalar "hello
"
raw doc_null "~
"
raw doc_malformed "storageType: memory
  bad: [
"
raw doc_tab "storageType:	memory
"
# anchors and merge
mk anchor_block "autoScheduling.excludedKeyspaces, autoScheduling.excludedClusters" "" "autoScheduling:
  excludedKeyspaces: &ks [a, b]
  excludedClusters: *ks"
mk anchor_merge "server.applicationConnectors[0].port, server.adminConnectors[0].port, server.adminConnectors[0].bindHost" "" "server:
  applicationConnectors:
    - &base
      type: http
      port: 8080
      bindHost: h
  adminConnectors:
    - <<: *base
      port: 9090"
mk anchor_merge_unknown "" "" "server:
  applicationConnectors:
    - <<: {type: http, fooBar: 1}
      port: 9090"
mk anchor_scalar "hangingRepairTimeoutMins, repairRunThreadCount" "hangingRepairTimeoutMins repairRunThreadCount" "hangingRepairTimeoutMins: &r 31
repairRunThreadCount: *r"
mk anchor_merge_ok "server.applicationConnectors[0].port, server.applicationConnectors[0].bindHost" "" "server:
  applicationConnectors:
    - <<: [{type: http, port: 1}, {bindHost: h, port: 2}]
      port: 9090"
mk anchor_merge_override "server.applicationConnectors[0].port" "" "server:
  applicationConnectors:
    - <<: {type: http, port: 1}"
# more structure
mk alias_str persistenceStoragePath storageType "storageType: &s memory
persistenceStoragePath: *s"
mk alias_list_item autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: [&a x, *a]"
mk alias_map_value "" "" "autoScheduling: &as
  enabled: false
jmxAuth: *as"
mk merge_plain "" "" "autoScheduling:
  <<: {enabled: false}"
mk anchor_def_ok autoScheduling.enabled "" "autoScheduling: &as {enabled: true}"
{ echo "# probe: storageType"; base ""; echo "---"; echo "fooBar: 1"; } > "$D/doc_two_diff.yml"
{ echo "# probe: storageType"; base ""; echo "---"; echo "a: [b"; } > "$D/doc_two_malformed.yml"
{ echo "# probe: storageType"; echo "---"; echo "---"; base ""; } > "$D/doc_first_empty.yml"
raw doc_only_marker "---
"
raw doc_empty_map "{}
"
raw doc_bom "$(printf '\xef\xbb\xbf')storageType: memory
"
mk dup_map "server.shutdownGracePeriod, server.adminMinThreads" "" "server:
  shutdownGracePeriod: 10s
server:
  adminMinThreads: 2"
mk dup_unknown_then_known "" "" "fooBar: 1
fooBar: 2"
mk map_jmxcreds_unknown "" "" "jmxCredentials:
  c1.example:
    username: a
    fooBar: 1"
mk map_jmxcreds_ok "jmxCredentials.c1.example.username" "" "jmxCredentials:
  c1.example:
    username: a"
mk unknown_int_key "" "" "1: x"
mk unknown_quoted_key "" "" "\"fooBar\": 1"
mk unknown_null_key "" "" "~: 1"
mk unknown_in_list_second "" "" "server:
  applicationConnectors:
    - type: http
      port: 8080
    - type: http
      port: 8081
      fooBar: 1"
mk unknown_two "" "" "fooBar: 1
barFoo: 2"
mk unknown_after_type_error "" "" "hangingRepairTimeoutMins: abc
fooBar: 1"
mk type_error_after_unknown "" "" "fooBar: 1
hangingRepairTimeoutMins: abc"
mk known_key_null_block "" "" "server:"
mk known_block_scalar "" "" "server: x"
mk loggers_null "logging.loggers" "" "logging:
  loggers: ~"
mk loggers_list "logging.loggers" "" "logging:
  loggers: [a]"
mk loggers_values "logging.loggers.a, logging.loggers.b, logging.loggers.c" "" "logging:
  loggers: {a: 1, b: ~, c: [x]}"
mk list_items_map autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: [{a: 1}]"
mk list_items_quoted autoScheduling.excludedKeyspaces "" "autoScheduling:
  excludedKeyspaces: ['', 0x10, 1e3, yes]"
# tabs: SnakeYAML refuses a tab where a token starts
i=0
for body in 'persistenceStoragePath:\tb' 'persistenceStoragePath: b\t' 'persistenceStoragePath: b\t# c' 'persistenceStoragePath: b\tc' \
  '\tpersistenceStoragePath: b' 'persistenceStoragePath: b\n\t\nenforcedLocalNode: c' 'autoScheduling:\n  excludedKeyspaces: [b,\tc]' \
  'persistenceStoragePath: "b\t"' '# comment\twith tab' 'autoScheduling:\n  excludedKeyspaces:\n\t- b' 'persistenceStoragePath: |\n  x\ty' \
  'persistenceStoragePath: b \t' 'persistenceStoragePath\t: b' 'autoScheduling:\n  excludedKeyspaces:\n  - a\t' 'persistenceStoragePath: b\n\t# c' \
  'persistenceStoragePath: b \t\t' 'autoScheduling:\n  excludedKeyspaces: [b\t, c]' 'autoScheduling:\n  excludedKeyspaces: [\tb]' \
  'autoScheduling: {enabled:\tfalse}' 'persistenceStoragePath: b\n  \tc' 'persistenceStoragePath: >\n  x\n\ty' 'persistenceStoragePath:\n\tb' \
  "persistenceStoragePath: 'b\n\tc'" 'persistenceStoragePath: &a\tb' 'autoScheduling:\n  excludedKeyspaces:\n  -\tb' 'persistenceStoragePath: |\n\tx'; do
  i=$((i+1)); mk "tab_$(printf %02d $i)" "persistenceStoragePath, autoScheduling.excludedKeyspaces" "" "$(printf "$body")"
done
mk alias_unknown persistenceStoragePath "" "persistenceStoragePath: *nope"
# CFG-04: a double-quoted value continued at column 0, as the image scripts write a value with a
# newline (testdata/image read_user_multiline, read_user_trailing_newlines, cassandra_auth_echo)
mk dq_col0_map "jmxCredentials.c1.username, jmxCredentials.c1.password" "" 'jmxCredentials:
  c1:
    username: "line1
line2"
    password: "\"a\"
\"b\""'
mk dq_col0_list autoScheduling.excludedKeyspaces "" 'autoScheduling:
  excludedKeyspaces:
    - "line1
line2"
    - "a

b
"'
