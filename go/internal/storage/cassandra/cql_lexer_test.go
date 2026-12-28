package cassandra

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"
)

// The SHA-256 of git show 86623305:src/server/src/main/resources/db/cassandra/034_init_reaper_db.cql.
const initScriptSHA256 = "8f49e0a2d67707ecdb95f1288fa92e6659a466ac01974eb0903ba4fbded9538f"

func TestInitScript_matchesJavaCopy(t *testing.T) {
	sum := sha256.Sum256([]byte(initScript))
	if got := hex.EncodeToString(sum[:]); got != initScriptSHA256 {
		t.Errorf("schema/%s SHA-256 = %s, want %s (Java master 86623305)", initScriptName, got, initScriptSHA256)
	}
}

// The library's cql/SimpleCQLLexer has no tests in its sources jar: one case per branch of
// getCqlQueries.
func TestSplitStatements(t *testing.T) {
	for _, tc := range []struct {
		name   string
		script string
		want   []string
	}{
		{"empty", "", []string{}},
		{"blank", " \n\t ", []string{}},
		{"one", "SELECT 1;", []string{"SELECT 1;"}},
		{"no final semicolon", "SELECT 1", []string{"SELECT 1"}},
		{"two, trimmed", "  A;\n  B ;  ", []string{"A;", "B ;"}},
		{"newline becomes space", "CREATE TABLE t (\na int\n);", []string{"CREATE TABLE t ( a int );"}},
		{"carriage return kept", "A\r\nB;", []string{"A\r B;"}},
		{"dash comment", "A; -- x; y\nB;", []string{"A;", "B;"}},
		{"slash comment", "A // x; y\n;", []string{"A ;"}},
		{"comment to end of text", "A; -- x", []string{"A;"}},
		{"block comment", "A /* x; \n y */B;", []string{"A B;"}},
		{"unclosed block comment", "A; /* x; y", []string{"A;"}},
		{"star inside block comment", "/* x*y */B;", []string{"B;"}},
		{"slash star slash opens a block comment", "/*/ x */B;", []string{"B;"}},
		{"slash at the end", "A /", []string{"A /"}},
		{"single slash and dash", "A / 2 - 1;", []string{"A / 2 - 1;"}},
		{"single quotes", "INSERT 'a;b--c/*d';", []string{"INSERT 'a;b--c/*d';"}},
		{"escaped single quote", "'it''s;';B;", []string{"'it''s;';", "B;"}},
		{"double quotes", `"a;b" x;`, []string{`"a;b" x;`}},
		{"escaped double quote", `"a"";b";`, []string{`"a"";b";`}},
		{"newline kept in quotes", "'a\nb';", []string{"'a\nb';"}},
		{"unclosed quote", "'a;b", []string{"'a;b"}},
		{"star outside block comment", "SELECT * FROM t;", []string{"SELECT * FROM t;"}},
		{"NUL ends the text", "A;\x00B;", []string{"A;"}},
		{"dollar bodies are not special", "$$a;b$$;", []string{"$$a;", "b$$;"}},
		{"multi-byte text", "INSERT 'é;';", []string{"INSERT 'é;';"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := splitStatements(tc.script)
			if len(got) == 0 && len(tc.want) == 0 {
				return
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("splitStatements(%q) = %q, want %q", tc.script, got, tc.want)
			}
		})
	}
}

func TestMigrationScript(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
	}{
		{"dash comment lines dropped", "-- a\nA;\n  -- b\nB;\n", "A;\nB;"},
		{"slash comment lines dropped", "// a\nA;\n\t// b", "A;"},
		{"comment after code kept", "A; -- a", "A; -- a"},
		{"empty lines kept", "\nA;\n\nB;", "\nA;\n\nB;"},
		{"CRLF and CR line ends", "A;\r\nB;\rC;", "A;\nB;\nC;"},
		{"no final line end", "A;", "A;"},
		{"final CR", "A;\r", "A;"},
		{"only the last line end ends no line", "A;\n\n", "A;\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := migrationScript(tc.raw); got != tc.want {
				t.Errorf("migrationScript(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

type javaSchemaMigrationRow struct {
	AppliedSuccessful bool   `json:"applied_successful"`
	Version           int    `json:"version"`
	ScriptName        string `json:"script_name"`
	Script            string `json:"script"`
}

// javaSchemaMigrationRows reads the schema_migration rows Java wrote (testdata/java-schema).
func javaSchemaMigrationRows(t *testing.T) []javaSchemaMigrationRow {
	t.Helper()
	data, err := os.ReadFile("testdata/java-schema/schema_migration.jsonl")
	if err != nil {
		t.Fatalf("read capture: %v", err)
	}
	var rows []javaSchemaMigrationRow
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var row javaSchemaMigrationRow
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			t.Fatalf("decode capture line: %v", err)
		}
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		t.Fatal("capture has no rows")
	}
	return rows
}

// The script column Java's library stores is the script as MigrationRepository loads it.
func TestMigrationScript_initScriptEqualsJavaRow(t *testing.T) {
	rows := javaSchemaMigrationRows(t)
	if got := migrationScript(initScript); got != rows[0].Script {
		t.Errorf("migrationScript(init script) differs from Java's script column (%d vs %d bytes)",
			len(got), len(rows[0].Script))
	}
}

// The init script has 19 CREATE TABLE and one CREATE INDEX statements.
func TestSplitStatements_initScript(t *testing.T) {
	statements := splitStatements(migrationScript(initScript))
	if len(statements) != 20 {
		t.Fatalf("got %d statements, want 20", len(statements))
	}
	for i, s := range statements {
		if !strings.HasPrefix(s, "CREATE TABLE IF NOT EXISTS ") && !strings.HasPrefix(s, "CREATE INDEX IF NOT EXISTS ") {
			t.Errorf("statement %d = %.60q, want a CREATE … IF NOT EXISTS", i, s)
		}
		if !strings.HasSuffix(s, ";") {
			t.Errorf("statement %d does not end with a semicolon: %.60q", i, s)
		}
	}
}
