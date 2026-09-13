package client

import (
	"strings"
	"testing"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
)

func TestOutcomeDisplaysLatencyInNumericMilliseconds(t *testing.T) {
	out := Outcome{
		Req:     &msg.Request{Client: "A", Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1},
		OK:      true,
		Result:  "SUCCESS",
		Latency: 1234567891 * time.Nanosecond,
	}
	if got := out.String(); !strings.HasSuffix(got, " (1234.6ms)") {
		t.Errorf("per-request latency should display one decimal in milliseconds: %s", got)
	}
}

func TestLatencyKeepsRequestStartThroughRetryAndVerifiedQuorum(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  msg.ReqType
		path string
	}{
		{"consensus retry", msg.OpTransfer, "consensus"},
		{"read fallback", msg.OpRead, "read-only -> consensus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, r := lifecycleHub(t)
			done := make(chan Outcome, 1)
			beforeSubmit := time.Now()
			go func() { done <- h.Submit("A", tc.typ, "A", "B", 1) }()
			req := r.next(t)
			h.mu.Lock()
			fl := h.clients["A"].cur
			start, gen, epoch := fl.start, fl.gen, h.epoch
			h.mu.Unlock()
			if start.Before(beforeSubmit) || start.After(time.Now()) {
				t.Fatalf("latency origin is outside the accepted submission: %s", start)
			}

			// Trigger the same timeout path as the timer without making this
			// regression depend on operating-system timer resolution.
			h.onTimeout("A", fl, gen, epoch)
			h.mu.Lock()
			if !fl.start.Equal(start) || fl.attempts != 2 || fl.readOnly {
				t.Error("retry/fallback changed the latency origin or request phase")
			}
			h.mu.Unlock()
			for _, id := range msg.NodeIDs()[:msg.WeakQuorum-1] {
				h.deliver(reply(id, req, "SUCCESS", 9))
			}
			last := msg.NodeIDs()[msg.WeakQuorum-1]
			bad := reply(last, req, "SUCCESS", 9)
			bad.Reply.Sig = keys.Corrupt(bad.Reply.Sig)
			h.deliver(bad)
			select {
			case out := <-done:
				t.Fatalf("latency ended before a verified matching quorum: %+v", out)
			default:
			}

			beforeQuorum := time.Now()
			h.deliver(reply(last, req, "SUCCESS", 9))
			afterQuorum := time.Now()
			out := receiveOutcome(t, done)
			if !out.OK || out.Attempts != 2 || out.ReadPath != tc.path || out.Replies != msg.WeakQuorum {
				t.Fatalf("unexpected retried request outcome: %+v", out)
			}
			if out.Latency < beforeQuorum.Sub(start) || out.Latency > afterQuorum.Sub(start) {
				t.Errorf("latency %s does not end at verified quorum in [%s, %s] from the original start",
					out.Latency, beforeQuorum.Sub(start), afterQuorum.Sub(start))
			}
		})
	}
}
