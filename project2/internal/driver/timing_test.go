package driver

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"pbftbank/internal/bench"
	"pbftbank/internal/client"
	"pbftbank/internal/testcase"
)

func TestSummaryUsesNumericMillisecondsAndAnsweredLatency(t *testing.T) {
	var out bytes.Buffer
	d := New(DefaultConfig(), nil, nil, &out)
	res := SetResult{
		Set:      testcase.Set{Number: 1, Txns: make([]testcase.Txn, 3)},
		Elapsed:  1234567891 * time.Nanosecond,
		Executed: 2,
		NoReply:  1,
		Outcomes: []client.Outcome{
			{OK: true, Result: "SUCCESS", Latency: 2 * time.Millisecond},
			{OK: true, Result: "FAILED (insufficient checking)", Latency: 5 * time.Millisecond},
			{GaveUp: "no quorum", Latency: time.Hour},
		},
	}
	d.Summary(res)
	for _, want := range []string{
		"transactions: 3, replied: 2, no reply: 1, elapsed: 1234.6ms\n",
		"throughput: 1.6 replies/s over 1234.6ms, average latency 3.5 ms\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("summary lacks %q:\n%s", want, out.String())
		}
	}
	if res.Elapsed != 1234567891*time.Nanosecond {
		t.Error("presenting the result changed its elapsed precision")
	}
}

func TestPrintBenchUsesNumericMilliseconds(t *testing.T) {
	d, _, out := benchDriver(t, nil)
	for _, tc := range []struct {
		elapsed time.Duration
		want    string
	}{
		{425123 * time.Nanosecond, "elapsed:      0.4ms\n"},
		{1234567891 * time.Nanosecond, "elapsed:      1234.6ms\n"},
	} {
		out.Reset()
		d.PrintBench(bench.Result{Cfg: bench.DefaultConfig(), Elapsed: tc.elapsed})
		if !strings.Contains(out.String(), tc.want) {
			t.Errorf("benchmark elapsed lacks %q:\n%s", tc.want, out.String())
		}
	}
}

func TestSummaryThroughputUsesUnroundedElapsed(t *testing.T) {
	for _, tc := range []struct {
		elapsed time.Duration
		want    string
	}{
		{375000 * time.Nanosecond, "throughput: 5333.3 replies/s over 0.4ms, average latency 0.0 ms\n"},
		{0, "throughput: 0.0 replies/s over 0.0ms, average latency 0.0 ms\n"},
	} {
		var out bytes.Buffer
		d := New(DefaultConfig(), nil, nil, &out)
		d.Summary(SetResult{
			Elapsed:  tc.elapsed,
			Outcomes: []client.Outcome{{OK: true}, {OK: true}},
		})
		if !strings.Contains(out.String(), tc.want) {
			t.Errorf("summary throughput lacks %q:\n%s", tc.want, out.String())
		}
	}
}
