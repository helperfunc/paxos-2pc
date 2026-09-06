package driver

import (
	"io"
	"strings"
	"testing"

	"pbftbank/internal/client"
	"pbftbank/internal/msg"
	"pbftbank/internal/testcase"
)

// The end-to-end side of threshold signatures. internal/tsig pins the scheme
// itself; these run whole test sets with the shipped default -- votes carrying
// signature shares, certificates carrying one combined signature -- and check
// that the protocol comes out the same.
//
// The rest of the suite runs on ed25519 votes (see testTune), because three
// modular exponentiations per vote would multiply its cost by an order of
// magnitude everywhere for no extra coverage. These are the tests that pay it.

func runSetWithThreshold(t *testing.T, number int, tune func(*Config)) (SetResult, Cluster) {
	t.Helper()
	set := loadSet(t, "../../tests/testcases.csv", number)
	cfg := testTune()
	cfg.ThresholdSignatures = true
	// A share plus its correctness proof is three exponentiations over a
	// 2048-bit modulus, so a squeezed timer would depose leaders that are
	// merely doing the arithmetic.
	cfg.ReplicaTimeout *= 4
	cfg.ClientTimeout *= 4
	if tune != nil {
		tune(&cfg)
	}
	cl := NewMemCluster(false)
	t.Cleanup(cl.Close)
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}
	return res, cl
}

// TestASetRunsOnThresholdSignatures is the basic claim: with the vote messages
// carrying shares and the certificates carrying one combined signature, a set
// produces exactly the balances it produces without them.
func TestASetRunsOnThresholdSignatures(t *testing.T) {
	if testing.Short() {
		t.Skip("threshold signatures are three exponentiations per vote")
	}
	res, cl := runSetWithThreshold(t, 1, nil)

	want := testcasesExpected[1].balances["n1"]
	for _, id := range msg.NodeIDs() {
		if got := res.Balances[id]; !equalInts(got, want) {
			t.Errorf("%s balances = %v, want %v", id, got, want)
		}
	}
	if res.NoReply != 0 || !res.Conserved || !res.Consistent {
		t.Errorf("%d unanswered, conserved=%v consistent=%v", res.NoReply, res.Conserved, res.Consistent)
	}
	if res.Installed != 0 {
		t.Errorf("%d view changes in a set of seven honest replicas", res.Installed)
	}

	// Every certificate the collector issued carried a combined signature, and
	// none of the shares had to be dropped.
	r, err := cl.Control("n1", msg.ControlReq{Op: msg.OpPrintLog})
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.ThreshCerts == 0 {
		t.Error("the collector issued no threshold-signed certificate")
	}
	if r.Stats.BadShares != 0 {
		t.Errorf("%d share(s) were dropped in a set with no faulty replica", r.Stats.BadShares)
	}
	if !strings.Contains(strings.Join(r.Lines, "\n"), `authentication="threshold signature"`) {
		t.Error("PrintLog does not report which authentication scheme the certificates used")
	}
}

// TestTheFastPathUsesTheNOfNKey covers the choice made for the fast path: it
// combines under a separate n-of-n key rather than reusing the 2f+1 one, so
// that a full certificate cannot be manufactured from a plain quorum.
func TestTheFastPathUsesTheNOfNKey(t *testing.T) {
	if testing.Short() {
		t.Skip("threshold signatures are three exponentiations per vote")
	}
	_, cl := runSetWithThreshold(t, 1, nil)
	for _, id := range msg.NodeIDs() {
		r, err := cl.Control(id, msg.ControlReq{Op: msg.OpPrintLog})
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.FastPathCommits == 0 {
			t.Errorf("%s committed nothing on the fast path, so the n-of-n key was never used", id)
		}
		if r.Stats.SlowPathCommits != 0 {
			t.Errorf("%s fell back %d time(s) in a set of seven honest replicas",
				id, r.Stats.SlowPathCommits)
		}
	}
}

// TestASignAttackerLosesOnlyItsOwnShare is what the Chaum-Pedersen proof is
// carried for. Set 7 has a replica that signs everything wrongly and only five
// live replicas, so it cannot agree either way -- but set 3's crashed replica
// is not the interesting case here, so this runs a set of seven live replicas
// with one of them corrupting its shares and requires that the other six still
// make certificates.
func TestASignAttackerLosesOnlyItsOwnShare(t *testing.T) {
	if testing.Short() {
		t.Skip("threshold signatures are three exponentiations per vote")
	}
	set := testcase.Set{
		Number: 100,
		Txns: []testcase.Txn{
			{Type: msg.OpTransfer, Sender: "A", Receiver: "B", Amount: 1},
			{Type: msg.OpTransfer, Sender: "C", Receiver: "D", Amount: 2},
		},
		Live:      msg.NodeIDs(),
		Byzantine: []string{"n5"},
		Attacks:   msg.AttackSpec{Sign: true},
		AttackRaw: "[sign]",
	}
	cfg := testTune()
	cfg.ThresholdSignatures = true
	cfg.ReplicaTimeout *= 4
	cfg.ClientTimeout *= 4
	cl := NewMemCluster(false)
	defer cl.Close()
	hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
	d := New(cfg, cl, hub, io.Discard)
	res, err := d.RunSet(set)
	if err != nil {
		t.Fatal(err)
	}

	// Six honest replicas is still a quorum, so both transfers must go through.
	if res.NoReply != 0 {
		t.Errorf("%d of 2 transfers went unanswered although six honest replicas remain", res.NoReply)
	}
	want := []int{9, 11, 8, 12, 10, 10, 10, 10, 10, 10}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n6", "n7"} {
		if got := res.Balances[id]; !equalInts(got, want) {
			t.Errorf("%s balances = %v, want %v", id, got, want)
		}
	}

	// And the collector says it dropped the attacker's shares rather than
	// failing to build a certificate.
	r, err := cl.Control("n1", msg.ControlReq{Op: msg.OpPrintLog})
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.BadShares == 0 {
		t.Error("the collector dropped no shares although one replica corrupts all of its own")
	}
	if r.Stats.ThreshCerts == 0 {
		t.Error("the collector issued no certificate at all")
	}
}

// TestCertificatesShrinkWithThresholdSignatures is the size claim the
// specification makes: the collector's message stops carrying a quorum of
// signatures and carries one instead.
func TestCertificatesShrinkWithThresholdSignatures(t *testing.T) {
	if testing.Short() {
		t.Skip("threshold signatures are three exponentiations per vote")
	}
	mean := func(threshold bool) int {
		set := loadSet(t, "../../tests/testcases.csv", 1)
		cfg := testTune()
		cfg.ThresholdSignatures = threshold
		cfg.ReplicaTimeout *= 4
		cfg.ClientTimeout *= 4
		cl := NewMemCluster(false)
		defer cl.Close()
		hub := client.New(cl.ClientTransport(), cfg.ClientTimeout, cfg.MinAttempts)
		d := New(cfg, cl, hub, io.Discard)
		if _, err := d.RunSet(set); err != nil {
			t.Fatal(err)
		}
		r, err := cl.Control("n1", msg.ControlReq{Op: msg.OpPrintLog})
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.CertCount == 0 {
			t.Fatal("the collector issued no certificates")
		}
		return r.Stats.CertBytesSum / r.Stats.CertCount
	}
	withThresh, withVotes := mean(true), mean(false)
	t.Logf("mean encoded certificate: %d bytes with a threshold signature, %d with %d ed25519 votes",
		withThresh, withVotes, msg.N)
	if withThresh >= withVotes {
		t.Errorf("a threshold-signed certificate is %d bytes and one carrying the votes is %d; "+
			"replacing the quorum with one signature is supposed to make it smaller",
			withThresh, withVotes)
	}
}
