package config

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// TemplateVarFor returns the variable whose ${NAME} placeholder sits at path (Jackson's form,
// "server.applicationConnectors.[0].port") in the embedded image template or in the blocks the
// image scripts append, so that Docker mode's errors and warnings can name REAPER_* variables.
// A path under a placeholder's path maps to it too, since the value was pasted there
// ("logging.loggers.io.cassandrareaper" is REAPER_LOGGING_LOGGERS). A scalar holding two
// placeholders, or text around one, maps to the first name. The https application connector's
// type maps to REAPER_SERVER_TLS_ENABLE, which selects it. The Cassandra address translator maps to
// its type's variable, and its translations to theirs where configure-persistence.sh writes them
// when the translator is not enabled: under the block before it. The table is built once from the
// embedded template, never from a template mounted at ImageTemplatePath.
func TemplateVarFor(path string) (string, bool) {
	vars := templateVarPaths()
	for p := path; p != ""; {
		if name, ok := vars[p]; ok {
			return name, true
		}
		i := strings.LastIndexByte(p, '.')
		if i < 0 {
			break
		}
		p = p[:i]
	}
	return "", false
}

// templateVarPaths is the table behind TemplateVarFor: path to variable name.
var templateVarPaths = sync.OnceValue(func() map[string]string {
	const mapping = "REAPER_CASS_ADDRESS_TRANSLATOR_MAPPING"
	vars := map[string]string{
		"server.applicationConnectors.[0].type":          envServerTLSEnable,
		"cassandra.addressTranslator":                    "REAPER_CASS_ADDRESS_TRANSLATOR_TYPE",
		"cassandra.requestOptionsFactory.ipTranslations": mapping,
		"cassandra.authProvider.ipTranslations":          mapping,
		"cassandra.ssl.ipTranslations":                   mapping,
	}
	// The template and the heredocs in the order the scripts append them. The memory and http
	// blocks exclude the cassandra and https ones, so they make a second document.
	docs := []string{
		string(embeddedTemplate) + authReadUser + persistenceJMXTranslator + persistenceCassandra +
			persistenceCassAuth + persistenceCassSSL + persistenceCassTranslator + metricsBlock + serverHTTPS,
		persistenceMemory + serverHTTP,
	}
	for _, doc := range docs {
		marked, names := markPlaceholders(doc)
		root, err := yamldoc.Parse([]byte(marked))
		if err != nil {
			panic("config: the image template does not parse: " + err.Error())
		}
		collectMarkers(root, names, vars)
	}
	return vars
})

// placeholderMarker stands for the n-th placeholder of a document; it is a plain YAML scalar
// that neither the template nor the heredocs hold.
const placeholderMarker = "zzplaceholder%dzz"

var (
	escapedPlaceholderRE = regexp.MustCompile(regexp.QuoteMeta(escapedOpen) + `([A-Za-z0-9_]+)` + regexp.QuoteMeta(escapedClose))
	plainPlaceholderRE   = regexp.MustCompile(`\$\{([A-Za-z0-9_]+)(?::-[^}]*)?\}`)
	markerRE             = regexp.MustCompile(`zzplaceholder(\d+)zz`)
)

// markPlaceholders replaces every placeholder of doc, the escaped heredoc form first, with a
// numbered marker and returns the variable names by marker number.
func markPlaceholders(doc string) (string, []string) {
	var names []string
	mark := func(re *regexp.Regexp) {
		doc = re.ReplaceAllStringFunc(doc, func(m string) string {
			names = append(names, re.FindStringSubmatch(m)[1])
			return fmt.Sprintf(placeholderMarker, len(names)-1)
		})
	}
	mark(escapedPlaceholderRE)
	mark(plainPlaceholderRE)
	return doc, names
}

// collectMarkers records, for every scalar under n holding a marker, its path and the first
// marker's variable.
func collectMarkers(n *yamldoc.Node, names []string, vars map[string]string) {
	if n.Kind == yamldoc.KindScalar {
		if m := markerRE.FindStringSubmatch(n.Value); m != nil {
			i, _ := strconv.Atoi(m[1])
			vars[n.Path] = names[i]
		}
	}
	for _, e := range n.Entries() {
		collectMarkers(e.Node, names, vars)
	}
	for _, it := range n.Items() {
		collectMarkers(it, names, vars)
	}
}
