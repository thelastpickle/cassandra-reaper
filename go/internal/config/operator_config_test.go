package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// operatorConfigDir holds Docker mode's Config for the operator's environments, the empty
// environment and the Dockerfile's, captured with Load before CFG-15 replaced it (base
// 86746dda); operator_cassandra's Cassandra block since CAS-04. Logging is left out: it changes by decision (the image pattern, per-logger levels).
const operatorConfigDir = "testdata/operator-config"

// operatorConfigEnvs returns the environments pinned in operatorConfigDir, by golden name.
func operatorConfigEnvs(t *testing.T) map[string]map[string]string {
	t.Helper()
	envs := map[string]map[string]string{
		"empty":      {},
		"dockerfile": dockerfileEnv(t),
	}
	for _, name := range []string{"operator_local", "operator_cassandra"} {
		raw, err := os.ReadFile(filepath.Join(imageCaseDir, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		var env map[string]string
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		envs[name] = env
	}
	return envs
}

// dumpConfig prints c as one "path = value" line per leaf, fields by name in declaration
// order, pointers followed, slices by index (nil and empty told apart), map keys sorted,
// durations as Go prints them and zones by name. Config.Logging and LoggingEnvLoggers are
// skipped (see operatorConfigDir).
func dumpConfig(c *Config) string {
	var b strings.Builder
	v := reflect.ValueOf(c).Elem()
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if f.Name == "Logging" || f.Name == "LoggingEnvLoggers" {
			continue
		}
		dumpValue(&b, f.Name, v.Field(i))
	}
	return b.String()
}

var (
	durationType = reflect.TypeOf(time.Duration(0))
	locationType = reflect.TypeOf((*time.Location)(nil))
)

func dumpValue(b *strings.Builder, path string, v reflect.Value) {
	line := func(s string) { fmt.Fprintf(b, "%s = %s\n", path, s) }
	switch {
	case v.Type() == durationType:
		line(time.Duration(v.Int()).String())
		return
	case v.Type() == locationType:
		if v.IsNil() {
			line("nil")
		} else {
			line(fmt.Sprintf("%q", v.Interface().(*time.Location).String()))
		}
		return
	}
	switch v.Kind() {
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			dumpValue(b, path+"."+v.Type().Field(i).Name, v.Field(i))
		}
	case reflect.Pointer:
		if v.IsNil() {
			line("nil")
			return
		}
		dumpValue(b, path, v.Elem())
	case reflect.Slice:
		if v.IsNil() {
			line("nil")
			return
		}
		line(fmt.Sprintf("len %d", v.Len()))
		for i := 0; i < v.Len(); i++ {
			dumpValue(b, fmt.Sprintf("%s[%d]", path, i), v.Index(i))
		}
	case reflect.Map:
		if v.IsNil() {
			line("nil")
			return
		}
		keys := v.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return fmt.Sprint(keys[i]) < fmt.Sprint(keys[j]) })
		line(fmt.Sprintf("len %d", v.Len()))
		for _, k := range keys {
			dumpValue(b, fmt.Sprintf("%s[%v]", path, k), v.MapIndex(k))
		}
	case reflect.String:
		line(fmt.Sprintf("%q", v.String()))
	case reflect.Bool:
		line(fmt.Sprint(v.Bool()))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		line(fmt.Sprint(v.Int()))
	case reflect.Float32, reflect.Float64:
		line(fmt.Sprint(v.Float()))
	default:
		panic("dumpConfig: unsupported kind " + v.Kind().String() + " at " + path)
	}
}

func TestDumpConfig(t *testing.T) {
	c := &Config{
		ScheduleRetryDelay: 90 * time.Minute,
		RepairIntensity:    0.5,
		AccessControl:      AccessControl{Users: []User{{Username: "u", Roles: []string{}}}},
		Server:             Server{ApplicationConnectors: []Connector{{Type: "https", HTTPS: &HTTPSConnector{KeyStorePath: "/k"}}}},
	}
	c.Server.RequestLog.TimeZone = time.UTC
	got := dumpConfig(c)
	for _, want := range []string{
		"ScheduleRetryDelay = 1h30m0s\n",
		"RepairIntensity = 0.5\n",
		"AccessControl.Users = len 1\n",
		`AccessControl.Users[0].Username = "u"` + "\n",
		"AccessControl.Users[0].Roles = len 0\n",
		"AccessControl.Users[0].Password = \"\"\n",
		"AutoScheduling.ExcludedKeyspaces = nil\n",
		`Server.ApplicationConnectors[0].HTTPS.KeyStorePath = "/k"` + "\n",
		"Server.AdminConnectors = nil\n",
		`Server.RequestLog.TimeZone = "UTC"` + "\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("dump lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "Logging") {
		t.Errorf("dump holds Logging:\n%s", got)
	}
}

// TestFromImage_operatorConfig checks Docker mode's Config for the pinned environments against
// the goldens captured with Load (CFG-15: the operator's environment gives the same Config).
func TestFromImage_operatorConfig(t *testing.T) {
	for name, env := range operatorConfigEnvs(t) {
		t.Run(name, func(t *testing.T) {
			want, err := os.ReadFile(filepath.Join(operatorConfigDir, name+".txt"))
			if err != nil {
				t.Fatal(err)
			}
			c, _, err := FromImage(envOf(env))
			if err != nil {
				t.Fatal(err)
			}
			if got := dumpConfig(c); got != string(want) {
				t.Errorf("Config differs from %s.txt:\n%s", name, lineDiff([]byte(got), want))
			}
		})
	}
}
