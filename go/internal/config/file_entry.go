package config

import (
	"errors"
	"io/fs"
	"os"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// FromFile is file mode's configuration (reaper server <file>): the file at path read, decoded
// as JDK 17 decodes UTF-8 (DecodeSource), substituted with env (Dropwizard's ${…}, a lookup
// like os.LookupEnv), parsed and decoded by FromYAML, then validated (validateFile). Relative
// paths, the file's own and those inside it, are relative to the working directory, as in Java.
// Warnings and refusals name YAML paths; no REAPER_* variable counts but through ${…}. Every
// error is a *FileError, printed as Dropwizard prints it.
func FromFile(path string, env func(string) (string, bool)) (*Config, []Warning, error) {
	b, err := readConfigFile(path)
	if err != nil {
		return nil, nil, &FileError{File: path, Err: err, bare: true}
	}
	var used substituted
	src, err := Substitute(DecodeSource(b), used.record(env))
	if err != nil {
		return nil, nil, &FileError{File: path, Err: err, bare: true}
	}
	cfg, warnings, err := fromFileSource(src)
	if err != nil {
		return nil, nil, &FileError{File: path, Err: err, hide: used}
	}
	for i, w := range warnings {
		warnings[i] = Warning{Var: used.hide(w.Var), Message: used.hide(w.Message)}
	}
	return cfg, warnings, nil
}

// fromFileSource is FromFile's steps after the substitution.
func fromFileSource(src string) (*Config, []Warning, error) {
	root, err := yamldoc.Parse([]byte(src))
	if err != nil {
		return nil, nil, err
	}
	cfg, warnings, err := FromYAML(root)
	if err != nil {
		return nil, nil, err
	}
	if err := validateFile(cfg); err != nil {
		return nil, nil, err
	}
	return cfg, warnings, nil
}

// substituted are the variables a substitution filled in, in lookup order.
type substituted []struct{ name, value string }

// record wraps env to append every variable it finds to s.
func (s *substituted) record(env func(string) (string, bool)) func(string) (string, bool) {
	return func(name string) (string, bool) {
		v, ok := env(name)
		if ok && v != "" {
			*s = append(*s, struct{ name, value string }{name, v})
		}
		return v, ok
	}
}

// hide replaces in text each whole-word occurrence of a substituted value with its ${NAME}
// (the longest value first), so that no error or warning prints a value the environment gave
// (spec anti-goal: passwords and secrets come in this way). A value that happens to equal
// another word of the text hides it too: the message is less exact, never revealing.
func (s substituted) hide(text string) string {
	vars := slices.Clone(s)
	slices.SortStableFunc(vars, func(a, b struct{ name, value string }) int { return len(b.value) - len(a.value) })
	for _, v := range vars {
		text = replaceWord(text, v.value, "${"+v.name+"}")
	}
	return text
}

// replaceWord replaces the occurrences of old in s that no letter or digit adjoins.
func replaceWord(s, old, repl string) string {
	var b strings.Builder
	for {
		i := strings.Index(s, old)
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		end := i + len(old)
		before, _ := utf8.DecodeLastRuneInString(s[:i])
		after, _ := utf8.DecodeRuneInString(s[end:])
		b.WriteString(s[:i])
		if isWordRune(before) || isWordRune(after) {
			b.WriteString(old)
		} else {
			b.WriteString(repl)
		}
		s = s[end:]
	}
}

func isWordRune(r rune) bool { return unicode.IsLetter(r) || unicode.IsDigit(r) }

// readConfigFile reads path with the JDK's messages: FileConfigurationSourceProvider's "File
// <path> not found" when it does not exist, FileInputStream's "<path> (<reason>)" otherwise.
func readConfigFile(path string) ([]byte, error) {
	b, err := os.ReadFile(path) //nolint:gosec // G304: the operator's own configuration file, named on the command line
	if err == nil {
		return b, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errors.New("File " + path + " not found")
	}
	reason := err.Error()
	var pe *fs.PathError
	if errors.As(err, &pe) {
		reason = pe.Err.Error()
	}
	return nil, errors.New(path + " (" + capitalize(reason) + ")")
}

// capitalize is s with its first letter upper case, as the JDK prints strerror's text.
func capitalize(s string) string {
	r, n := utf8.DecodeRuneInString(s)
	return string(unicode.ToUpper(r)) + s[n:]
}

// FileError is an error of the configuration file File, printed as Dropwizard prints it: a
// ConfigurationException's "<file> has an error:" and the error, or "<file> has the following
// errors:" and one line per violation; a read or substitution error without the header.
type FileError struct {
	File string
	Err  error
	bare bool        // printed without the header
	hide substituted // values the text must not print
}

func (e *FileError) Error() string { return e.hide.hide(e.text()) }

func (e *FileError) text() string {
	if e.bare {
		return e.Err.Error()
	}
	var ve *ValidationError
	if errors.As(e.Err, &ve) {
		if len(ve.Violations) > 1 {
			return e.File + " has the following errors:\n" + ve.Error()
		}
		return e.File + " has an error:\n" + ve.Error()
	}
	return e.File + " has an error:\n  * " + e.message()
}

// message is the error's line under the header: Dropwizard's text for an unknown key and an
// empty file, Go's "<path>: <message>" otherwise.
func (e *FileError) message() string {
	var pe *yamldoc.PathError
	if errors.As(e.Err, &pe) {
		switch {
		case yamldoc.IsUnrecognized(pe.Err):
			return "Unrecognized field at: " + pe.Path
		case errors.Is(pe.Err, yamldoc.ErrEmpty):
			return "Configuration at " + e.File + " must not be empty"
		}
	}
	return e.Err.Error()
}

func (e *FileError) Unwrap() error { return e.Err }
