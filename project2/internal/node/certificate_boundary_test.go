package node

import (
	"testing"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/tsig"
)

func TestCommitCertificateRequiresCurrentViewPreparedEvidence(t *testing.T) {
	for _, threshold := range []bool{false, true} {
		t.Run(map[bool]string{false: "individual", true: "threshold"}[threshold], func(t *testing.T) {
			n, _ := newLiveNode(t, "n7")
			t.Cleanup(func() { n.Control(msg.ControlReq{Op: msg.OpShutdown}) })
			makeCerts := func(pp *msg.PrePrepare) (*msg.PrepareCert, *msg.CommitCert) {
				pc := prepareCert(pp.From, pp, quorumIDs()...)
				cc := commitCert(pp.From, pp.View, pp.Seq, pp.Digest, quorumIDs()...)
				if threshold {
					q, err := tsig.Quorum()
					if err != nil {
						t.Fatal(err)
					}
					combine := func(statement []byte) []byte {
						var shares []*tsig.Share
						for i := 1; i <= msg.Quorum; i++ {
							share, err := tsig.Sign(q, i, statement)
							if err != nil {
								t.Fatal(err)
							}
							shares = append(shares, share)
						}
						sig, err := q.Combine(statement, shares)
						if err != nil {
							t.Fatal(err)
						}
						return sig
					}
					pc.Prepares = nil
					pc.ThreshSig = combine(msg.PreparedStatement(pp.Epoch, pp.View, pp.Seq, pp.Digest))
					cc.Commits = nil
					cc.ThreshSig = combine(msg.CommittedStatement(pp.Epoch, pp.View, pp.Seq, pp.Digest))
					pc.Sig, cc.Sig = keys.SignAs(pp.From, pc), keys.SignAs(pp.From, cc)
				}
				return pc, cc
			}
			pp := prePrepare("n1", 1, 1, transferRequest("A", "A", "B", 1, 1))
			pc, cc := makeCerts(pp)
			n.Deliver(&msg.Envelope{Kind: msg.KindPrePrepare, PrePrepare: pp})
			n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: cc})
			if statusOf(n, 1) != StatusPP || balanceOf(n, "A") != 10 {
				t.Fatal("valid commit votes bypassed local preparation")
			}
			n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: pc})
			n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: cc})
			if statusOf(n, 1) != StatusE || balanceOf(n, "A") != 9 {
				t.Fatal("prepared request did not execute after its commit certificate")
			}
			n.mu.Lock()
			P := n.preparedSetLocked(0)
			n.mu.Unlock()
			nv := newView(2, "n2", P)
			n.Deliver(&msg.Envelope{Kind: msg.KindNewView, NewView: nv})
			pc, cc = makeCerts(nv.O[0])
			n.mu.Lock()
			beforeRejects := n.stats.Rejected
			n.mu.Unlock()
			// E is retained for exactly-once execution, but the old-view proof
			// cannot authorize a commit in this new view.
			n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: cc})
			n.mu.Lock()
			rejected := n.stats.Rejected == beforeRejects+1
			n.mu.Unlock()
			if !rejected {
				t.Fatal("retained E status substituted for current-view prepared evidence")
			}
			n.Deliver(&msg.Envelope{Kind: msg.KindPrepareCert, PrepareCert: pc})
			n.Deliver(&msg.Envelope{Kind: msg.KindCommitCert, CommitCert: cc})
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.stats.Rejected != beforeRejects+1 || n.stats.Executed != 1 || n.balances["A"] != 9 {
				t.Fatal("new-view preparation failed or recovery executed the request twice")
			}
		})
	}
}
