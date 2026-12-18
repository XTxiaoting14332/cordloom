// Package activity tracks the last business-activity timestamp for the
// auto-update idle gate.
//
// The update manager samples in-flight counts every few seconds, which can
// miss a task that starts and finishes entirely between samples. Every
// business boundary — persisted writes, turn start/end, workspace
// mutations, remote RPC completion, inbound message ingestion — calls
// Touch so the idle window is measured from the last real activity rather
// than from the last sample that happened to observe work.
package activity

import (
	"sync/atomic"
	"time"
)

var (
	lastNano atomic.Int64
	nowFunc  atomic.Value // func() time.Time; time.Now in production
)

func init() {
	nowFunc.Store(time.Now)
}

// Touch records business activity at the current time. It is cheap (two
// atomic ops) and safe to call from any goroutine, including hot write
// paths.
func Touch() {
	lastNano.Store(nowFunc.Load().(func() time.Time)().UnixNano())
}

// Last returns the most recent activity timestamp, or the zero Time when
// nothing has been recorded yet.
func Last() time.Time {
	n := lastNano.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// SetNowFuncForTest swaps the clock used by Touch. It returns a restore
// function. Tests only — production always uses time.Now.
func SetNowFuncForTest(f func() time.Time) func() {
	old := nowFunc.Load().(func() time.Time)
	nowFunc.Store(f)
	return func() { nowFunc.Store(old) }
}

// ResetForTest clears the recorded timestamp. Tests only.
func ResetForTest() {
	lastNano.Store(0)
}
