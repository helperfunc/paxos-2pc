package driver

import (
	"strings"
	"testing"
	"time"

	"shardbank/internal/msg"
	"shardbank/internal/testcase"
)

func TestStorageAdminFailuresReachDriver(t *testing.T) {
	for _, operation := range []string{"flush", "balance", "database", "verify_database", "totals", "ready", "recover", "move", "settle"} {
		t.Run(operation, func(t *testing.T) {
			d, network := moveFixture()
			out := &strings.Builder{}
			d.out = out
			kind := msg.AdminStatus
			switch operation {
			case "flush":
				kind = msg.AdminFlush
			case "balance":
				kind = msg.AdminPrintBalance
			case "database", "verify_database":
				kind = msg.AdminPrintDB
			case "recover":
				kind = msg.AdminRecover
			}
			network.fault = func(to string, request, reply *msg.Message) {
				if request.Kind == msg.AdminStatus {
					reply.Balance = 100
				}
				if to == "n1" && request.Kind == kind {
					reply.OK, reply.Status, reply.Text = false, "storage_error", "injected database error"
					reply.Balance = 0
				}
			}
			switch operation {
			case "flush":
				if err := d.Flush(nil); err == nil || !strings.Contains(err.Error(), "injected database error") {
					t.Fatalf("Flush accepted failure: %v", err)
				}
			case "balance":
				d.PrintBalance(1)
				if !strings.Contains(out.String(), "n1: error (injected database error)") {
					t.Fatalf("balance hid storage error: %s", out)
				}
			case "database":
				d.PrintDB()
				if !strings.Contains(out.String(), "database query failed") || strings.Contains(out.String(), "no data items were modified") {
					t.Fatalf("PrintDB fabricated empty database: %s", out)
				}
			case "verify_database", "totals":
				if d.Verify() || !strings.Contains(out.String(), "invariant check unavailable") || strings.Contains(out.String(), "invariant VIOLATED") {
					t.Fatalf("Verify hid unavailable storage or invented a total: %s", out)
				}
			case "ready":
				if err := d.WaitReady(time.Second); err == nil {
					t.Fatal("storage fault passed readiness")
				}
			case "recover":
				if event := d.applyControl(testcase.Cmd{Op: testcase.Recover, Node: "n1"}); !strings.Contains(event, "rejected (injected database error)") {
					t.Fatalf("R was falsely acknowledged: %s", event)
				}
			case "move":
				if _, err, retry := d.moveReadyOnce(d.cfg); err == nil || retry {
					t.Fatalf("storage fault treated as transient relocation progress: %v, retry %v", err, retry)
				}
			case "settle":
				if note := d.settle(time.Second); !strings.Contains(note, "storage error") {
					t.Fatalf("faulted set was considered settled: %s", note)
				}
			}
		})
	}
}
