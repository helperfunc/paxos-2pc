package node

import (
	"bytes"
	"encoding/gob"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/tsig"
)

// Threshold signatures, the specification's second bonus part.
//
// With --threshold-signatures on, a PREPARE no longer carries this replica's
// ed25519 signature. It carries two *shares* of Shoup's threshold RSA scheme
// (internal/tsig): one under the 2f+1 key over the statement the vote makes --
// "I am prepared for (seq, digest) in (epoch, view)" -- and one under the
// n-of-n key the fast path needs, over the *all-prepared* statement, which is a
// different statement for the reason msg.AllPreparedStatement gives. A COMMIT
// carries the quorum share alone.
//
// The collector then combines 2f+1 shares into a single ordinary RSA signature
// and puts *that* in the certificate instead of the 2f+1 individual votes, so
// the certificate is 256 bytes whatever the quorum size, and verifying it is
// one exponentiation with the small public exponent rather than 2f+1 ed25519
// verifications. That is what the specification means by "the collector message
// size becomes constant".
//
// The ed25519 key is untouched and still signs everything else: requests,
// pre-prepares, the certificates' own envelopes, replies, view-changes,
// new-views, checkpoints and state transfers. Only the two vote messages and
// the proofs inside certificates change.

// party is this replica's threshold-signature party index.
func (n *Node) party() int { return msg.PartyIndex(n.id) }

// prepareShares produces this replica's two shares of a prepare statement. A
// sign-attacking replica corrupts them, exactly as it corrupts an ed25519
// signature: the share keeps its shape and its party index, so the failure
// surfaces at its correctness proof and the collector can drop that one share.
func (n *Node) prepareShares(view, seq int, digest string) (*tsig.Share, *tsig.Share) {
	stmt := msg.PreparedStatement(n.setEpoch, view, seq, digest)
	q, err := tsig.Quorum()
	if err != nil {
		n.event("threshold signatures unavailable: %v", err)
		return nil, nil
	}
	qs, err := tsig.Sign(q, n.party(), stmt)
	if err != nil {
		n.event("cannot sign the quorum share for seq=%d: %v", seq, err)
		return nil, nil
	}
	var fs *tsig.Share
	if n.fastWait > 0 {
		f, err := tsig.Full()
		if err == nil {
			// A *different* statement: see msg.AllPreparedStatement. Both keys
			// share the modulus, so signing the same statement under both would
			// make a quorum signature a valid full certificate.
			fs, _ = tsig.Sign(f, n.party(), msg.AllPreparedStatement(n.setEpoch, view, seq, digest))
		}
	}
	if n.byz.Sign {
		qs, fs = tsig.Corrupt(qs), tsig.Corrupt(fs)
	}
	return qs, fs
}

// commitShare produces this replica's share of a commit statement.
func (n *Node) commitShare(view, seq int, digest string) *tsig.Share {
	q, err := tsig.Quorum()
	if err != nil {
		return nil
	}
	sh, err := tsig.Sign(q, n.party(), msg.CommittedStatement(n.setEpoch, view, seq, digest))
	if err != nil {
		return nil
	}
	if n.byz.Sign {
		sh = tsig.Corrupt(sh)
	}
	return sh
}

// combinePrepared combines the quorum shares of the given prepares into one
// signature over the prepare statement.
func (n *Node) combinePrepared(view, seq int, digest string, prepares []*msg.Prepare) []byte {
	g, err := tsig.Quorum()
	if err != nil {
		return nil
	}
	return n.combine(g, msg.PreparedStatement(n.setEpoch, view, seq, digest), shareSet(prepares, false), seq)
}

// combineFull combines the n-of-n shares of all 3f+1 prepares into a signature
// over the *all-prepared* statement. It fails unless every one of them is
// present and valid, which is the point.
func (n *Node) combineFull(view, seq int, digest string, prepares []*msg.Prepare) []byte {
	g, err := tsig.Full()
	if err != nil {
		return nil
	}
	return n.combine(g, msg.AllPreparedStatement(n.setEpoch, view, seq, digest), shareSet(prepares, true), seq)
}

// combineCommitted combines the quorum shares of the given commits.
func (n *Node) combineCommitted(view, seq int, digest string, commits []*msg.Commit) []byte {
	g, err := tsig.Quorum()
	if err != nil {
		return nil
	}
	shares := make([]*tsig.Share, 0, len(commits))
	for _, cm := range commits {
		if cm != nil && cm.QShare != nil {
			shares = append(shares, cm.QShare)
		}
	}
	return n.combine(g, msg.CommittedStatement(n.setEpoch, view, seq, digest), shares, seq)
}

func (n *Node) combine(g *tsig.Group, stmt []byte, shares []*tsig.Share, seq int) []byte {
	sig, dropped, err := tsig.CombineValid(g, stmt, shares)
	if dropped > 0 {
		n.stats.BadShares += dropped
		n.event("dropped %d invalid signature share(s) for seq=%d", dropped, seq)
	}
	if err != nil {
		n.event("cannot combine the shares for seq=%d: %v", seq, err)
		return nil
	}
	return sig
}

func shareSet(prepares []*msg.Prepare, full bool) []*tsig.Share {
	out := make([]*tsig.Share, 0, len(prepares))
	for _, pr := range prepares {
		if pr == nil {
			continue
		}
		sh := pr.QShare
		if full {
			sh = pr.FShare
		}
		if sh != nil {
			out = append(out, sh)
		}
	}
	return out
}

// verifyPreparedSig checks a combined prepare signature against the quorum
// group's public key. One exponentiation with the small public exponent, and it
// stands in for 2f+1 individual verifications.
func (n *Node) verifyPreparedSig(view, seq int, digest string, sig []byte) bool {
	g, err := tsig.Quorum()
	if err != nil || sig == nil {
		return false
	}
	return g.Verify(msg.PreparedStatement(n.setEpoch, view, seq, digest), sig)
}

// verifyFullSig checks a combined signature under the n-of-n key, which is the
// fast path's whole safety condition: it cannot have been produced without a
// share from every replica. The statement is the all-prepared one, which no
// quorum of shares can sign at all -- that is what stops a 2f+1 signature from
// passing as a full certificate; see msg.AllPreparedStatement.
func (n *Node) verifyFullSig(view, seq int, digest string, sig []byte) bool {
	g, err := tsig.Full()
	if err != nil || sig == nil {
		return false
	}
	return g.Verify(msg.AllPreparedStatement(n.setEpoch, view, seq, digest), sig)
}

// verifyCommittedSig checks a combined commit signature.
func (n *Node) verifyCommittedSig(view, seq int, digest string, sig []byte) bool {
	g, err := tsig.Quorum()
	if err != nil || sig == nil {
		return false
	}
	return g.Verify(msg.CommittedStatement(n.setEpoch, view, seq, digest), sig)
}

// validPrepareVote authenticates one PREPARE. With threshold signatures on the
// vote carries no ed25519 signature: what binds it to its sender is the share's
// own correctness proof, which the collector does not pay for here. Verifying a
// proof costs an exponentiation with a full-width exponent, and the collector
// would pay it for every vote of every instance; instead it combines
// optimistically and only falls back to the proofs when the combined signature
// does not verify (tsig.CombineValid). A share that is nonsense therefore costs
// one failed combination, not one failed run.
func (n *Node) validPrepareVote(pr *msg.Prepare) bool {
	if pr == nil || !msg.IsReplica(pr.From) {
		return false
	}
	if !n.threshold {
		if !keys.Verify(pr, pr.Sig) {
			n.badSig("PREPARE")
			return false
		}
		return true
	}
	if pr.QShare == nil || pr.QShare.Index != msg.PartyIndex(pr.From) {
		n.stats.Rejected++
		n.event("rejected PREPARE from %s: no share, or it claims another party", pr.From)
		return false
	}
	return true
}

// validCommitVote is the same for a COMMIT.
func (n *Node) validCommitVote(cm *msg.Commit) bool {
	if cm == nil || !msg.IsReplica(cm.From) {
		return false
	}
	if !n.threshold {
		if !keys.Verify(cm, cm.Sig) {
			n.badSig("COMMIT")
			return false
		}
		return true
	}
	if cm.QShare == nil || cm.QShare.Index != msg.PartyIndex(cm.From) {
		n.stats.Rejected++
		n.event("rejected COMMIT from %s: no share, or it claims another party", cm.From)
		return false
	}
	return true
}

// measureCert records the encoded size of a certificate this replica issued, so
// that the two authentication schemes can be compared on the wire rather than
// on paper. PrintLog reports the average.
func (n *Node) measureCert(m any) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(m); err != nil {
		return
	}
	n.stats.CertBytesSum += buf.Len()
	n.stats.CertCount++
}
