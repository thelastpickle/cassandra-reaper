package testutil

import (
	"fmt"
	"testing"
	"time"
)

// eventuallyPoll is how often Eventually checks its condition.
const eventuallyPoll = 10 * time.Millisecond

// Eventually polls cond every 10 ms until it returns true, and fails t with t.Fatalf if it is
// still false after timeout. msgAndArgs, when given, is a format string and its arguments (or
// a single value) added to the failure message.
//
// Java: Awaitility's await().atMost(timeout).until(cond)
func Eventually(t testing.TB, cond func() bool, timeout time.Duration, msgAndArgs ...any) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("condition not met within %v%s", timeout, formatMsg(msgAndArgs))
			return
		}
		time.Sleep(eventuallyPoll)
	}
}

func formatMsg(msgAndArgs []any) string {
	if len(msgAndArgs) == 0 {
		return ""
	}
	if format, ok := msgAndArgs[0].(string); ok {
		return ": " + fmt.Sprintf(format, msgAndArgs[1:]...)
	}
	return ": " + fmt.Sprint(msgAndArgs...)
}
