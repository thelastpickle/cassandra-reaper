package config

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// cassandraEnv is a Docker environment with Cassandra storage that Go accepts, with over on top.
func cassandraEnv(over map[string]string) map[string]string {
	env := map[string]string{
		"REAPER_STORAGE_TYPE":           "cassandra",
		"REAPER_HTTP_MANAGEMENT_ENABLE": "true",
		"REAPER_CASS_CONTACT_POINTS":    `[{"host": "cass1", "port": 9042}]`,
		"REAPER_CASS_LOCAL_DC":          "dc1",
	}
	maps.Copy(env, over)
	return env
}

func TestFromImage_cassandra(t *testing.T) {
	idempotent := true
	base := Cassandra{
		Type: "basic", SessionKeyspaceName: "reaper_db", LocalDataCenter: "dc1",
		ContactPoints:  []ContactPoint{{Host: "cass1", Port: 9042}},
		Schema:         SchemaOptions{AgreementTimeout: 10 * time.Second, AgreementInterval: 2 * time.Second, AgreementWarnOnFailure: true},
		RequestTimeout: 10 * time.Second, RequestDefaultIdempotence: &idempotent,
	}
	for _, c := range []struct {
		name string
		env  map[string]string
		want func(*Cassandra)
	}{
		{"defaults", nil, func(*Cassandra) {}},
		{"contact points", map[string]string{"REAPER_CASS_CONTACT_POINTS": `[{"host": "a", "port": 9042}, {"host": "b", "port": 9043}]`},
			func(c *Cassandra) { c.ContactPoints = []ContactPoint{{Host: "a", Port: 9042}, {Host: "b", Port: 9043}} }},
		{"options", map[string]string{"REAPER_CASS_KEYSPACE": "ks", "REAPER_CASS_REQUEST_TIMEOUT": "20s",
			"REAPER_CASS_SCHEMA_AGREEMENT_INTERVAL": "1000", "REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT": "30"}, func(c *Cassandra) {
			c.SessionKeyspaceName, c.RequestTimeout = "ks", 20*time.Second
			c.Schema.AgreementInterval, c.Schema.AgreementTimeout = time.Second, 30*time.Second
		}},
		{"auth", map[string]string{"REAPER_CASS_AUTH_ENABLED": "true", "REAPER_CASS_AUTH_USERNAME": "u", "REAPER_CASS_AUTH_PASSWORD": `p"w: #1`},
			func(c *Cassandra) { c.Auth = &PlainTextAuth{Username: "u", Password: `p"w: #1`} }},
		{"auth not enabled", map[string]string{"REAPER_CASS_AUTH_USERNAME": "u"}, func(*Cassandra) {}},
		{"ssl", map[string]string{"REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED": "true"}, func(c *Cassandra) { c.SSL = true }},
	} {
		cfg, _ := mustFromImage(t, cassandraEnv(c.env))
		want := base
		c.want(&want)
		if !reflect.DeepEqual(cfg.Cassandra, &want) {
			t.Errorf("%s:\n got %+v\nwant %+v", c.name, cfg.Cassandra, &want)
		}
		if err := Validate(cfg); err != nil {
			t.Errorf("%s: Validate: %v", c.name, err)
		}
	}
}

// Go refuses what Java refuses (cassandra-check.txt), and beyond it only what Java binds and then
// fails to start with: the image's empty contact points or datacenter.
func TestFromImage_cassandraJavaVerdicts(t *testing.T) {
	b, err := os.ReadFile(filepath.Join(imageCaseDir, "cassandra-check.txt"))
	if err != nil {
		t.Fatal(err)
	}
	verdicts := map[string]string{}
	for line := range strings.Lines(string(b)) {
		if name, verdict, ok := strings.Cut(strings.TrimSpace(line), ": "); ok && !strings.HasPrefix(line, "#") {
			verdicts[name] = verdict
		}
	}
	seen := 0
	for _, c := range readImageCases(t) {
		verdict, ok := verdicts[c.name]
		if !ok {
			if strings.Contains(c.name, "cassandra") {
				t.Errorf("%s has no Java verdict", c.name)
			}
			continue
		}
		seen++
		_, _, err := FromImage(envOf(c.env))
		var refusal *StartupError
		switch {
		case verdict != "ok":
			if err == nil {
				t.Errorf("%s: Go accepts it, Java: %s", c.name, verdict)
			}
		case err == nil:
		case !errors.As(err, &refusal) || (refusal.Var != "REAPER_CASS_CONTACT_POINTS" && refusal.Var != "REAPER_CASS_LOCAL_DC"):
			t.Errorf("%s: Java accepts it, Go: %v", c.name, err)
		}
	}
	if seen != len(verdicts) || seen == 0 {
		t.Errorf("%d cases of %d verdicts", seen, len(verdicts))
	}
}

func TestFromImage_cassandraErrorsNameVariables(t *testing.T) {
	const cp, tr = "REAPER_CASS_CONTACT_POINTS", "REAPER_CASS_ADDRESS_TRANSLATOR_"
	mapping := map[string]string{tr + "TYPE": "multiIpPerNode", tr + "MAPPING": "10.0.0.1:1.2.3.4"}
	with := func(m map[string]string, name string) map[string]string {
		m = maps.Clone(m)
		m[name] = "true"
		return m
	}
	for _, c := range []struct {
		env  map[string]string
		want string
	}{
		{map[string]string{cp: ""}, cp}, // the image's default
		{map[string]string{cp: "[{host: h, port: 70000}]"}, cp},
		{map[string]string{cp: "[{port: 9042}]"}, cp},
		{map[string]string{cp: "[h]"}, cp},
		{map[string]string{cp: "h"}, cp},
		{map[string]string{"REAPER_CASS_LOCAL_DC": ""}, "REAPER_CASS_LOCAL_DC"}, // the image's default
		{map[string]string{"REAPER_CASS_KEYSPACE": ""}, "REAPER_CASS_KEYSPACE"},
		{map[string]string{"REAPER_CASS_REQUEST_TIMEOUT": "soon"}, "REAPER_CASS_REQUEST_TIMEOUT"},
		{map[string]string{"REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT": "x"}, "REAPER_CASS_SCHEMA_AGREEMENT_TIMEOUT"},
		{map[string]string{tr + "ENABLED": "true", tr + "TYPE": "ec2-multi-region"}, tr + "TYPE"},
		{map[string]string{tr + "ENABLED": "true", tr + "TYPE": "ec2MultiRegion"}, tr + "TYPE"},
		{map[string]string{tr + "ENABLED": "true"}, tr + "TYPE"},
		{with(mapping, tr+"ENABLED"), tr + "TYPE"},
		// Without ENABLED the script writes the mapping under the block before it.
		{mapping, tr + "MAPPING"},
		{with(mapping, "REAPER_CASS_AUTH_ENABLED"), tr + "MAPPING"},
		{with(mapping, "REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED"), tr + "MAPPING"},
		// configure-persistence.sh writes the block for "cassandra" in lower case only.
		{map[string]string{"REAPER_STORAGE_TYPE": "Cassandra"}, "REAPER_STORAGE_TYPE"},
	} {
		_, _, err := FromImage(envOf(cassandraEnv(c.env)))
		if err == nil || !strings.HasPrefix(err.Error(), c.want+": ") {
			t.Errorf("%v: err = %v, want it to start with %s", c.env, err, c.want)
		}
	}
	_, _, err := FromImage(envOf(cassandraEnv(map[string]string{"REAPER_STORAGE_TYPE": "Cassandra"})))
	if err == nil || !strings.Contains(err.Error(), "lower case") {
		t.Errorf("Cassandra: err = %v, want it to give the spelling", err)
	}
}

// A template of one's own may hold the block: the storage type's case is then Java's (any).
func TestFromImage_cassandraOwnTemplate(t *testing.T) {
	template := string(embeddedTemplate) + "cassandra: {type: basic, sessionKeyspaceName: own, contactPoints: [{host: h, port: 1}], " +
		"loadBalancingPolicy: {type: default, localDataCenter: d}}\n"
	cfg, _, err := fromImage([]byte(template), envOf(map[string]string{"REAPER_STORAGE_TYPE": "Cassandra"}))
	if err != nil || cfg.Cassandra == nil || cfg.Cassandra.SessionKeyspaceName != "own" {
		t.Errorf("cfg %+v, err %v", cfg, err)
	}
}

// Cassandra storage reads REAPER_CASS_*, so IgnoredVarWarnings names none: the decoder's warnings
// stay, under the variable's name. The image always writes retryPolicy, and Java warns about it.
func TestFromImage_cassandraWarnings(t *testing.T) {
	const retry = "cassandra.retryPolicy"
	for _, c := range []struct {
		env  map[string]string
		want []string
	}{
		{nil, []string{retry}},
		{map[string]string{"REAPER_CASS_CLUSTER_NAME": "clustername"}, []string{retry}}, // the Dockerfile's
		{map[string]string{"REAPER_CASS_CLUSTER_NAME": "prod"}, []string{"REAPER_CASS_CLUSTER_NAME", retry}},
	} {
		cfg, warnings := mustFromImage(t, cassandraEnv(c.env))
		var got []string
		for _, w := range append(warnings, IgnoredVarWarnings(environOf(cassandraEnv(c.env)), cfg)...) {
			got = append(got, w.Var)
			if !strings.HasPrefix(w.Message, w.Var+" is set but ignored by Go Reaper (") || strings.Contains(w.Message, "prod") {
				t.Errorf("%v: message %q", c.env, w.Message)
			}
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%v: warnings %v, want %v", c.env, got, c.want)
		}
	}
	// SQLite keeps one warning per variable.
	env := map[string]string{"REAPER_CASS_CLUSTER_NAME": "prod", "REAPER_HTTP_MANAGEMENT_ENABLE": "true"}
	cfg, warnings := mustFromImage(t, env)
	if iw := IgnoredVarWarnings(environOf(env), cfg); len(warnings) != 0 || len(iw) != 1 || cfg.Cassandra != nil {
		t.Errorf("SQLite: %v, %v, %v", warnings, iw, cfg.Cassandra)
	}
}

// The credentials never reach an error, a warning or the redacted configuration.
func TestFromImage_cassandraPasswordNeverPrinted(t *testing.T) {
	const secret = "s3cr3t"
	for _, password := range []string{secret, secret + `"`, secret + `\`, `\` + secret, secret + "\nx: y", "${" + secret + "}", "${HOME}" + secret} {
		for _, broken := range []map[string]string{
			nil,
			{"REAPER_CASS_CONTACT_POINTS": ""},
			{"REAPER_CASS_ADDRESS_TRANSLATOR_TYPE": "multiIpPerNode", "REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING": "a:b"},
			{"REAPER_CASS_CLUSTER_NAME": "my: cluster"},
		} {
			env := cassandraEnv(broken)
			env["REAPER_CASS_AUTH_ENABLED"], env["REAPER_CASS_AUTH_PASSWORD"] = "true", password
			cfg, warnings, err := FromImage(envOf(env))
			text := fmt.Sprint(warnings, err)
			if cfg != nil {
				text += fmt.Sprintf("%+v", cfg.Redacted())
				if cfg.Cassandra != nil {
					text += fmt.Sprintf("%+v", cfg.Redacted().Cassandra)
					if cfg.Redacted().Cassandra.Auth != nil {
						text += fmt.Sprintf("%+v", *cfg.Redacted().Cassandra.Auth)
					}
				}
			}
			if strings.Contains(text, secret) {
				t.Errorf("password %q with %v is printed: %s", password, broken, text)
			}
		}
	}
}
