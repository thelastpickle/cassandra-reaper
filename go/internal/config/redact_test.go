package config

import (
	"bytes"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
)

const sentinel = "s3cr3t-SENTINEL-value-0123456789abcdef"

// setSecrets sets every string field whose name says password or secret, at any depth (slices
// included), to sentinel, and returns how many it set. A secret field added later is covered.
func setSecrets(v reflect.Value) int {
	n := 0
	switch v.Kind() {
	case reflect.Pointer:
		return setSecrets(v.Elem())
	case reflect.Slice:
		for i := range v.Len() {
			n += setSecrets(v.Index(i))
		}
	case reflect.Struct:
		for i := range v.NumField() {
			f, name := v.Field(i), strings.ToLower(v.Type().Field(i).Name)
			if f.Kind() == reflect.String && (strings.Contains(name, "password") || strings.Contains(name, "secret")) {
				f.SetString(sentinel)
				n++
				continue
			}
			n += setSecrets(f)
		}
	}
	return n
}

func secretConfig(t *testing.T) *Config {
	t.Helper()
	cfg := &Config{AccessControl: AccessControl{Enabled: true, Users: []User{
		{Username: "admin", Roles: []string{"operator"}},
		{Username: "reader", Roles: []string{"user"}},
	}}}
	cfg.Server.ApplicationConnectors = []Connector{{Type: "https", HTTPS: &HTTPSConnector{}}}
	cfg.Server.AdminConnectors = []Connector{{Type: "https", HTTPS: &HTTPSConnector{}}}
	if n := setSecrets(reflect.ValueOf(cfg)); n < 7 {
		t.Fatalf("set %d secret fields, want at least 7 (JWT secret, two passwords, two store passwords per connector)", n)
	}
	return cfg
}

func TestConfig_LogValueRedactsSecrets(t *testing.T) {
	for name, newHandler := range map[string]func(*bytes.Buffer) slog.Handler{
		"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
		"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
	} {
		cfg := secretConfig(t)
		var buf bytes.Buffer
		slog.New(newHandler(&buf)).Info("Effective configuration", "config", cfg)
		out := buf.String()
		if strings.Contains(out, sentinel) {
			t.Errorf("%s: a secret leaked: %s", name, out)
		}
		// Java: "ACCESS CONTROL: Using JWT secret: [REDACTED - length: N]".
		if want := "[REDACTED - length: 38]"; !strings.Contains(out, want) {
			t.Errorf("%s: output lacks %q: %s", name, want, out)
		}
		if !strings.Contains(out, "admin") || !strings.Contains(out, "reader") {
			t.Errorf("%s: usernames missing: %s", name, out)
		}
	}
}

func TestConfig_RedactedLeavesOriginal(t *testing.T) {
	cfg := secretConfig(t)
	r := cfg.Redacted()
	if cfg.AccessControl.JWTSecret != sentinel || cfg.AccessControl.Users[0].Password != sentinel {
		t.Fatal("Redacted changed the original config")
	}
	if r.AccessControl.Users[1].Password != "[REDACTED]" {
		t.Errorf("password = %q, want [REDACTED]", r.AccessControl.Users[1].Password)
	}
	empty := (&Config{}).Redacted()
	if empty.AccessControl.JWTSecret != "" {
		t.Errorf("empty secret redacted to %q, want empty", empty.AccessControl.JWTSecret)
	}
}

func TestHTTPSConnector_String(t *testing.T) {
	h := &HTTPSConnector{KeyStorePath: "/ks.jks", KeyStorePassword: "kspw", TrustStorePassword: "tspw", NeedClientAuth: true}
	got := fmt.Sprintf("%+v", Connector{Type: "https", Port: 8443, HTTPS: h})
	for _, want := range []string{"KeyStorePath:/ks.jks", "KeyStorePassword:[REDACTED]", "TrustStorePassword:[REDACTED]", "NeedClientAuth:true"} {
		if !strings.Contains(got, want) {
			t.Errorf("%s lacks %s", got, want)
		}
	}
	if strings.Contains(got, "kspw") || strings.Contains(got, "tspw") || strings.Contains(got, "0x") {
		t.Errorf("%s shows a password or a pointer", got)
	}
	if h.KeyStorePassword != "kspw" {
		t.Error("String changed the connector")
	}
	if got := (*HTTPSConnector)(nil).String(); got != "<nil>" {
		t.Errorf("nil: %q", got)
	}
}
