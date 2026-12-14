package tlsstore

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSettings_UseTLS(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    Settings
		want bool
	}{
		{"nothing", Settings{}, false},
		{"truststore only", Settings{Truststore: "/ts.jks"}, false},
		{"keystore only", Settings{Keystore: "/ks.jks"}, true},
		{"keystore and truststore", Settings{Keystore: "/ks.jks", Truststore: "/ts.jks"}, true},
		{"truststores dir only", Settings{TruststoresDir: "/stores"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.s.UseTLS(); got != tc.want {
				t.Errorf("UseTLS() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestSettings_ComponentPath(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"prod-truststore.jks", "prod-keystore.jks", "my cluster-truststore.jks"} {
		if err := os.WriteFile(filepath.Join(dir, f), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, "a"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a", "b-truststore.jks"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	global := Settings{Keystore: "/etc/ks.jks", Truststore: "/etc/ts.jks"}
	perCluster := Settings{Keystore: "/etc/ks.jks", Truststore: "/etc/ts.jks", TruststoresDir: dir}

	for _, tc := range []struct {
		name      string
		s         Settings
		cluster   string
		component string
		want      string
	}{
		{"global truststore", global, "prod", TruststoreComponent, "/etc/ts.jks"},
		{"global keystore", global, "prod", KeystoreComponent, "/etc/ks.jks"},
		{"empty cluster uses global", perCluster, "", TruststoreComponent, "/etc/ts.jks"},
		{"per-cluster truststore", perCluster, "prod", TruststoreComponent, filepath.Join(dir, "prod-truststore.jks")},
		{"per-cluster keystore", perCluster, "prod", KeystoreComponent, filepath.Join(dir, "prod-keystore.jks")},
		{"space used as is", perCluster, "my cluster", TruststoreComponent, filepath.Join(dir, "my cluster-truststore.jks")},
		{"slash used as is", perCluster, "a/b", TruststoreComponent, filepath.Join(dir, "a", "b-truststore.jks")},
		{"missing per-cluster file, no fallback", perCluster, "staging", TruststoreComponent, filepath.Join(dir, "staging-truststore.jks")},
		{"relative global made absolute", Settings{Truststore: "conf/ts.jks"}, "prod", TruststoreComponent, filepath.Join(cwd, "conf", "ts.jks")},
		{"relative dir made absolute", Settings{TruststoresDir: "stores"}, "prod", TruststoreComponent, filepath.Join(cwd, "stores", "prod-truststore.jks")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.s.ComponentPath(tc.cluster, tc.component)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("ComponentPath(%q, %q) = %q, want %q", tc.cluster, tc.component, got, tc.want)
			}
		})
	}
}

// Java calls Paths.get(null) (NullPointerException) when the global store is not configured;
// Go returns an error instead.
func TestSettings_ComponentPath_unsetGlobal(t *testing.T) {
	for _, tc := range []struct {
		s         Settings
		component string
	}{
		{Settings{Keystore: "/ks.jks"}, TruststoreComponent},
		{Settings{Truststore: "/ts.jks"}, KeystoreComponent},
		{Settings{Keystore: "/ks.jks", TruststoresDir: "/stores"}, TruststoreComponent}, // cluster "" → global
	} {
		if got, err := tc.s.ComponentPath("", tc.component); err == nil {
			t.Errorf("%+v ComponentPath(%q) = %q, want an error", tc.s, tc.component, got)
		}
	}
}
