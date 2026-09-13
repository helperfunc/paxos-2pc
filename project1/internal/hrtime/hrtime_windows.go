//go:build windows

package hrtime

import (
	"syscall"
	"time"
	"unsafe"
)

// On Windows the clock is QueryPerformanceCounter, whose tick is well under a
// microsecond, rather than the interrupt-time page the runtime uses.

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	procQPC  = kernel32.NewProc("QueryPerformanceCounter")
	procQPF  = kernel32.NewProc("QueryPerformanceFrequency")

	// qpcFreq is the counter's ticks per second, or zero if the counter is
	// unavailable, in which case Now falls back to time.Now. It is resolved
	// once at startup so that every reading comes from the same clock.
	qpcFreq = queryFrequency()
)

// Time is one reading of the clock: QPC ticks, or nanoseconds when QPC is
// unavailable.
type Time int64

func queryFrequency() int64 {
	if procQPC.Find() != nil || procQPF.Find() != nil {
		return 0
	}
	var f int64
	r, _, _ := syscall.SyscallN(procQPF.Addr(), uintptr(unsafe.Pointer(&f)))
	if r == 0 || f <= 0 {
		return 0
	}
	return f
}

// Now reads the clock.
func Now() Time {
	if qpcFreq == 0 {
		return Time(time.Now().UnixNano())
	}
	var c int64
	if r, _, _ := syscall.SyscallN(procQPC.Addr(), uintptr(unsafe.Pointer(&c))); r == 0 {
		return Time(time.Now().UnixNano())
	}
	return Time(c)
}

// Since returns how long has passed since t.
func Since(t Time) time.Duration {
	d := int64(Now() - t)
	if qpcFreq == 0 {
		return time.Duration(d)
	}
	// Seconds and remainder separately: d*1e9 would overflow an int64 after
	// about fifteen minutes at a 10 MHz counter.
	return time.Duration(d/qpcFreq)*time.Second +
		time.Duration((d%qpcFreq)*int64(time.Second)/qpcFreq)
}
