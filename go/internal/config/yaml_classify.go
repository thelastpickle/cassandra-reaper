package config

import (
	"github.com/thelastpickle/cassandra-reaper/go/internal/config/yamldoc"
)

// The reasons a key is read and ignored, next to ignoredReasons' (the REAPER_* variables).
const (
	reasonSidecar      = "sidecar mode needs Cassandra storage"
	reasonDiagnostics  = "diagnostic events are not supported"
	reasonHealthPool   = "Go has no health-check thread pool"
	reasonAdminTasks   = "Go serves no admin tasks"
	reasonHealthOff    = "the health block is disabled"
	defaultRunThreads  = 15 // the image's REAPER_REPAIR_RUN_THREADS: warned about only when it differs
	reasonKeyJMX       = "REAPER_JMX_"
	reasonKeyCassandra = "REAPER_CASS_"
)

// jmxKeys only matter when Reaper reaches Cassandra over JMX, which Validate refuses.
var jmxKeys = map[string]bool{
	"jmxPorts": true, "jmxCredentials": true, "jmxAuth": true, "jmxAddressTranslator": true,
	"jmxConnectionTimeoutInSeconds": true, "useAddressTranslator": true, "cryptograph": true,
}

// cassandraKeys only matter with Cassandra storage.
var cassandraKeys = map[string]bool{"cassandra": true, "activateQueryLogger": true, "enableConcurrentMigrations": true}

var sidecarKeys = map[string]bool{"enforcedLocalNode": true, "enforcedLocalClusterName": true, "enforcedLocalDatacenter": true}

// classify warns about, or refuses, the keys Go reads and does not support, under the rule:
// refuse when ignoring the key changes what Reaper does or exposes, or loses data or access;
// warn when ignoring it is harmless. Warnings come in file order, only for keys present and
// non-null, and never hold a value.
func classify(d *decoder, root *yamldoc.Node, c *Config) {
	for _, e := range root.Entries() {
		n, key := e.Node, e.Key
		switch {
		case n.IsAbsent():
		case jmxKeys[key]:
			if c.HTTPManagement.Enabled { // otherwise Validate refuses JMX
				d.warn(key, ignoredReasons[reasonKeyJMX])
			}
		case sidecarKeys[key]:
			if isSQLiteStorage(c.StorageType) { // Cassandra storage reads them; Validate refuses other types
				d.warn(key, reasonSidecar)
			}
		case cassandraKeys[key]:
			if isSQLiteStorage(c.StorageType) { // Cassandra storage reads them; Validate refuses other types
				d.warn(key, ignoredReasons[reasonKeyCassandra])
			}
		case key == "httpClientConfiguration":
			d.warn(key, reasonDiagnostics)
		case key == "repairRunThreadCount":
			if c.RepairRunThreadCount != defaultRunThreads {
				d.warn(key, ignoredReasons["REAPER_REPAIR_RUN_THREADS"])
			}
		case key == "metrics":
			if r := n.Get("reporters"); len(r.Items()) > 0 {
				d.warn(r.Path, ignoredReasons["REAPER_METRICS_"])
			}
		case key == "admin":
			classifyAdmin(d, n)
		case key == "health":
			classifyHealth(d, n)
		}
	}
	classifyNulls(d, root, c)
}

// classifyAdmin: Go always serves /healthcheck on the admin port, with no thread pool and no
// tasks. Turning the servlet off (false, or null, which Java binds as false) is refused.
func classifyAdmin(d *decoder, admin *yamldoc.Node) {
	for _, block := range admin.Entries() {
		for _, e := range block.Node.Entries() {
			switch {
			case block.Key == "healthChecks" && e.Key == "servletEnabled":
				if v, _, _ := e.Node.Bool(); !v {
					d.refuse(e.Node.Path, "turns off the admin health check servlet, which Go Reaper always serves at /healthcheck "+
						"on the admin port. Remove the key or set it to true.")
				}
			case e.Node.IsAbsent():
			case block.Key == "healthChecks":
				d.warn(e.Node.Path, reasonHealthPool)
			case block.Key == "tasks":
				d.warn(e.Node.Path, reasonAdminTasks)
			}
		}
	}
}

// classifyHealth: an enabled health block makes Dropwizard serve /health-check on the
// application port, which Go does not: refused. A disabled one changes nothing: warned.
func classifyHealth(d *decoder, health *yamldoc.Node) {
	enabled := true // DefaultHealthFactory.enabled
	if n := health.Get("enabled"); n != nil {
		enabled, _, _ = n.Bool() // a primitive: null binds false
	}
	if enabled {
		d.refuse(health.Path, "enables Dropwizard's health check endpoint (/health-check), which Go Reaper does not serve. "+
			"Remove the health block, or set health.enabled to false.")
		return
	}
	d.warn(health.Path, reasonHealthOff)
}

// classifyNulls refuses the nulls Java unboxes at startup (its NullPointerException), and
// auto scheduling without the durations it starts with.
func classifyNulls(d *decoder, root *yamldoc.Node, c *Config) {
	for _, path := range [][2]string{{"accessControl", "enabled"}, {"autoScheduling", "enabled"}} {
		if block := root.Get(path[0]); !block.IsAbsent() {
			if n := block.Get(path[1]); n != nil && n.IsAbsent() {
				d.refuse(n.Path, "is null: Java Reaper fails to start with it (NullPointerException). Set it to true or false.")
			}
		}
	}
	if !c.AutoScheduling.Enabled {
		return
	}
	as := root.Get("autoScheduling")
	for _, key := range []string{"initialDelayPeriod", "periodBetweenPolls", "timeBeforeFirstSchedule"} {
		if as.Get(key).IsAbsent() {
			d.refuse("autoScheduling."+key, "is not set while auto scheduling is enabled: Java Reaper fails on it "+
				"(NullPointerException). Set an ISO-8601 duration such as PT15S.")
		}
	}
}
