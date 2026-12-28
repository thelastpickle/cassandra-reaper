package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// FromImage is Docker mode's configuration: the image template (LoadImageTemplate of
// ImageTemplatePath) rendered from env as the Java image's scripts render it, substituted with
// the Dockerfile's defaults under env, parsed and decoded by FromYAML. Validate and
// IgnoredVarWarnings are left to the caller. env is a lookup like os.LookupEnv.
//
// Docker mode differs from a file in these ways (CFG-15):
//   - JMX_ADDRESS_TRANSLATOR_* are hidden from the render: the image's translator blocks, which
//     Java fails to start with, are never written (IgnoredVarWarnings names the variables).
//   - Errors name the variable they come from, never its value: a rendered text that does not
//     substitute or parse names the variables whose removal makes it parse; a decode error, a
//     refusal or a violation at a path TemplateVarFor maps names its variable.
//   - A REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT that Go refuses is warned about, and the
//     image default pattern is used instead.
//   - A template warning is kept only when env sets the variable its path comes from to a value
//     other than the Dockerfile's, under that variable's name, and not when IgnoredVarWarnings
//     names the variable already. A warning at a path no placeholder holds (a template of one's
//     own) is kept as it is.
//   - REAPER_SERVER_TLS_ENABLE other than true is warned about: any non-empty value enables TLS.
//   - Storage type sqlite (any case, Go only) keeps REAPER_MEMORY_STORAGE_DIRECTORY, which the
//     image writes only for memory.
func FromImage(env func(string) (string, bool)) (*Config, []Warning, error) {
	template, err := LoadImageTemplate(ImageTemplatePath)
	if err != nil {
		return nil, nil, err
	}
	return fromImage(template, env)
}

// jmxTranslatorPrefix names the variables Docker mode hides from the render.
const jmxTranslatorPrefix = "JMX_ADDRESS_TRANSLATOR_"

// logFormatPath is where the template pastes REAPER_LOGGING_APPENDERS_CONSOLE_LOG_FORMAT.
const logFormatPath = "logging.appenders.[0].logFormat"

func fromImage(template []byte, env func(string) (string, bool)) (*Config, []Warning, error) {
	hidden := func(name string) (string, bool) {
		if strings.HasPrefix(name, jmxTranslatorPrefix) {
			return "", false
		}
		return env(name)
	}
	root, err := renderImage(template, hidden)
	if err != nil {
		return nil, nil, nameCulprits(template, hidden, err)
	}
	cfg, warnings, err := fromYAML(root, true)
	var refusal *StartupError
	if errors.As(err, &refusal) && refusal.Var == logFormatPath && isSet(env, envLoggingConsoleLogFormat) {
		cfg, warnings, err = fromImage(template, without(env, envLoggingConsoleLogFormat))
		if err != nil {
			return nil, nil, err
		}
		return cfg, append([]Warning{{Var: envLoggingConsoleLogFormat, Message: envLoggingConsoleLogFormat +
			" is set but ignored by Go Reaper (" + refusal.Message + "; the image default pattern is used)"}}, warnings...), nil
	}
	if err != nil {
		return nil, nil, nameVariables(err)
	}
	out := imageWarnings(warnings, env)
	if v, ok := env(envServerTLSEnable); ok && v != "" && !strings.EqualFold(strings.TrimSpace(v), "true") {
		out = append(out, Warning{Var: envServerTLSEnable,
			Message: fmt.Sprintf("value %q enables server TLS: the Java image enables it for any non-empty value", v)})
	}
	// configure-persistence.sh writes persistenceStoragePath only for storage type "memory";
	// "sqlite" (any case) is the Go-only alias from RGO-03 and gets the directory too.
	if strings.EqualFold(cfg.StorageType, "sqlite") && cfg.PersistenceStoragePath == "" {
		dir, _ := ImageEnv(hidden)(envMemoryStorageDirectory)
		cfg.PersistenceStoragePath = strings.TrimSpace(dir)
	}
	return cfg, out, nil
}

// renderImage is the render, substitute and parse steps of Docker mode.
func renderImage(template []byte, env func(string) (string, bool)) (*yamldoc.Node, error) {
	rendered, err := RenderImageConfig(template, env)
	if err != nil {
		return nil, err
	}
	src, err := Substitute(DecodeSource(rendered), ImageEnv(env))
	if err != nil {
		return nil, err
	}
	return yamldoc.Parse([]byte(src))
}

// nameCulprits names the variables env sets that the template or the scripts read and without
// which the render parses, one at a time; with none, cause is returned unchanged.
func nameCulprits(template []byte, env func(string) (string, bool), cause error) error {
	var names []string
	for _, name := range imageVarCandidates(template) {
		if !isSet(env, name) {
			continue
		}
		if _, err := renderImage(template, without(env, name)); err == nil {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return cause
	}
	return fmt.Errorf("%s: the value makes the image configuration invalid: %w", strings.Join(names, ", "), cause)
}

// imageScriptVars are the variables the image scripts test without pasting them (see
// RenderImageConfig); JMX_ADDRESS_TRANSLATOR_* are hidden and left out.
var imageScriptVars = []string{
	"REAPER_READ_USER", "REAPER_READ_USER_PASSWORD", "REAPER_STORAGE_TYPE", "REAPER_CASS_AUTH_ENABLED",
	"REAPER_CASS_NATIVE_PROTOCOL_SSL_ENCRYPTION_ENABLED", "REAPER_CASS_ADDRESS_TRANSLATOR_ENABLED",
	"REAPER_CASS_ADDRESS_TRANSLATOR_TYPE", "REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING", "REAPER_METRICS_ENABLED",
	"REAPER_SERVER_TLS_ENABLE",
}

// imageVarCandidates returns, sorted, the variables the template's placeholders, the heredocs'
// placeholders and the scripts' tests read.
func imageVarCandidates(template []byte) []string {
	names := slices.Clone(imageScriptVars)
	for _, v := range templateVarPaths() {
		names = append(names, v)
	}
	for _, m := range plainPlaceholderRE.FindAllStringSubmatch(string(template), -1) {
		names = append(names, m[1])
	}
	names = slices.DeleteFunc(names, func(n string) bool { return strings.HasPrefix(n, jmxTranslatorPrefix) })
	slices.Sort(names)
	return slices.Compact(names)
}

// nameVariables puts the variable TemplateVarFor finds in place of a path: before a
// *yamldoc.PathError's text, as a *StartupError's Var, as each violation's path.
func nameVariables(err error) error {
	var ve *ValidationError
	if errors.As(err, &ve) {
		d := &decoder{}
		for _, v := range ve.Violations {
			if name, ok := TemplateVarFor(strings.ReplaceAll(v.Path, "[", ".[")); ok {
				v.Path = name
			}
			d.violations = append(d.violations, v)
		}
		return d.validation()
	}
	var se *StartupError
	if errors.As(err, &se) {
		if name, ok := TemplateVarFor(se.Var); ok {
			return &StartupError{Var: name, Message: se.Message}
		}
		return err
	}
	var pe *yamldoc.PathError
	if errors.As(err, &pe) {
		if name, ok := TemplateVarFor(pe.Path); ok {
			return &varError{Var: name, Err: err}
		}
	}
	return err
}

// varError is an error about the value of the variable Var.
type varError struct {
	Var string
	Err error
}

func (e *varError) Error() string { return e.Var + ": " + e.Err.Error() }

func (e *varError) Unwrap() error { return e.Err }

// imageWarnings keeps the template warnings Docker mode logs (see FromImage), named after their
// variables.
func imageWarnings(warnings []Warning, env func(string) (string, bool)) []Warning {
	var out []Warning
	for _, w := range warnings {
		name, ok := TemplateVarFor(w.Var)
		switch {
		case !ok:
			out = append(out, w)
		case !setOffDefault(env, name) || ignoredVar(name):
		default:
			out = append(out, Warning{Var: name, Message: name + strings.TrimPrefix(w.Message, w.Var)})
		}
	}
	return out
}

// setOffDefault reports whether env sets name to a value other than the Dockerfile's: the image's
// ENV block sets every variable it lists, so a value equal to it is no setting of the
// operator's (IgnoredVarWarnings skips such values too).
func setOffDefault(env func(string) (string, bool), name string) bool {
	v, ok := env(name)
	if def, listed := imageEnvDefaults[name]; listed && v == def {
		return false
	}
	return ok
}

func isSet(env func(string) (string, bool), name string) bool {
	_, ok := env(name)
	return ok
}

// without is env with name unset.
func without(env func(string) (string, bool), name string) func(string) (string, bool) {
	return func(n string) (string, bool) {
		if n == name {
			return "", false
		}
		return env(n)
	}
}
