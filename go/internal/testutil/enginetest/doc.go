// Package enginetest is test support for the repair engine (internal/service) and the code
// around it: a fake management proxy and connection factory, a fake ClusterFacade, a recording
// metrics registry, the Java tests' rings, storage fixtures and the test configuration.
//
// It plays the role of Mockito and of the static helpers in Java's RepairRunnerTest and
// TestRepairConfiguration. No production code imports it. It is separate from internal/testutil
// because testutil must stay a leaf package (storage's in-package tests import it), while this
// package imports storage and management. See internal/testutil/README.md for the Mockito
// cheat-sheet.
package enginetest
