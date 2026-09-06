package node

import (
	"sort"
	"time"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
)

// The optimistic fast path, SBFT style.
//
// In the ordinary linear-PBFT flow the collector waits for 2f+1 = 5 matching
// PREPAREs, announces them as a PREPARE-CERTIFICATE, and every replica then
// answers with a COMMIT so that the collector can announce a
// COMMIT-CERTIFICATE. Two of those four linear hops exist only to establish
// that a quorum will still be able to find the request after a view change.
//
// If *every* replica prepared, that is already established: there is no later
// quorum of 2f+1 view-change messages that does not contain at least
// 2f+1-f = f+1 correct replicas which prepared it, and no Byzantine replica can
// forge a competing certificate in a higher view. So the collector waits a
// little longer -- fastPathWait, well under the view-change timer -- for all
// 3f+1 = 7 PREPAREs, and if it gets them it announces a
// FULL-PREPARE-CERTIFICATE instead. A replica that verifies one commits
// directly (status C, then E) and sends no COMMIT at all.
//
// If the wait expires with fewer than 3f+1 the collector falls back: it sends
// the ordinary 2f+1 PREPARE-CERTIFICATE and the commit phase runs as before.
// Every Byzantine set in the supplied file falls back on its own -- a crashed
// replica sends no prepare, a dark one hides its prepare from the leader, a
// sign attacker's prepare does not verify, an equivocating leader splits the
// backups over two sequence numbers -- which is what makes the optimisation
// safe to leave on by default.

// sendFullPrepareCertLocked announces that all 3f+1 replicas prepared, and
// commits locally without a commit phase.
func (n *Node) sendFullPrepareCertLocked(inst *instance) {
	prepares := allPreparesOf(inst.prepares)
	cert := &msg.FullPrepareCert{
		Epoch:   n.setEpoch,
		View:    inst.view,
		Seq:     inst.seq,
		Digest:  inst.digest,
		PrePrep: inst.prePrep,
		From:    n.id,
	}
	if n.threshold {
		// Under the n-of-n key: a signature that cannot exist unless every one
		// of the 3f+1 replicas contributed a share, which is exactly the claim
		// a full certificate makes, in 256 bytes.
		cert.ThreshSig = n.combineFull(inst.view, inst.seq, inst.digest, prepares)
		if cert.ThreshSig == nil {
			// A share is missing or bad, so the fast path is not available
			// after all; fall back rather than issue nothing.
			n.stats.FastPathFallback++
			n.event("cannot combine the full certificate for seq=%d; falling back", inst.seq)
			n.sendPrepareCertLocked(inst)
			return
		}
		n.stats.ThreshCerts++
	} else {
		cert.Prepares = prepares
	}
	cert.Sig = n.sign(cert)
	inst.certSent = true
	inst.ccertSent = true // there is no commit phase to run
	n.stats.FastPathCerts++
	n.event("FULL-PREPARE-CERTIFICATE seq=%d with all %d prepares; skipping the commit phase",
		inst.seq, len(prepares))
	n.measureCert(cert)
	n.broadcast(&msg.Envelope{Kind: msg.KindFullPrepareCert, From: n.id, FullPrepareCert: cert})
	n.applyFullPrepared(inst, prepares, cert.ThreshSig)
}

// allPreparesOf returns every prepare the collector holds, sorted by sender.
func allPreparesOf(m map[string]*msg.Prepare) []*msg.Prepare {
	ids := make([]string, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]*msg.Prepare, 0, len(ids))
	for _, id := range ids {
		out = append(out, m[id])
	}
	return out
}

// armFastPathLocked starts the collector's wait for the remaining prepares.
func (n *Node) armFastPathLocked(inst *instance) {
	if inst.fastArmed {
		return
	}
	inst.fastArmed = true
	epoch, view, seq := n.epoch, inst.view, inst.seq
	time.AfterFunc(n.fastWait, func() { n.fastPathExpired(epoch, view, seq) })
}

// fastPathExpired is the fallback: the wait is over and fewer than 3f+1
// prepares arrived, so the ordinary certificate goes out and the commit phase
// runs.
func (n *Node) fastPathExpired(epoch, view, seq int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.epoch != epoch || !n.alive || n.view != view || n.viewChanging {
		return
	}
	inst, ok := n.log[seq]
	if !ok || inst.certSent || inst.view != view {
		return
	}
	if len(inst.prepares) < msg.Quorum {
		return
	}
	n.event("fast path timed out for seq=%d with %d of %d prepares; falling back to the commit phase",
		seq, len(inst.prepares), msg.N)
	n.sendPrepareCertLocked(inst)
}

// applyFullPrepared adopts a full certificate: the instance is prepared *and*
// committed, and no COMMIT is sent.
//
// Recording it as prepared is not bookkeeping, it is the safety condition. The
// entry has to appear in the P set of every VIEW-CHANGE this replica sends from
// now on, because that is how the next leader learns the request was agreed;
// the 3f+1 prepares that came with the certificate are a proof a quorum of
// 2f+1, so validPrepareProof accepts them unchanged.
func (n *Node) applyFullPrepared(inst *instance, proof []*msg.Prepare, sig []byte) {
	if n.byz.Crash {
		return
	}
	inst.proof = proof
	inst.proofSig = sig
	inst.fastPath = true
	if inst.status < StatusP {
		inst.status = StatusP
	}
	if inst.view >= inst.preparedView {
		inst.preparedView = inst.view
		inst.preparedDigest = inst.digest
		inst.preparedPrePrep = inst.prePrep
		inst.preparedProof = proof
		inst.preparedSig = sig
	}
	// Nothing will ever send a COMMIT for this instance.
	inst.sentCommit = true
	inst.ccertSent = true
	n.applyCommitted(inst)
}

func (n *Node) handleFullPrepareCert(cert *msg.FullPrepareCert) {
	if cert == nil {
		return
	}
	if cert.From != msg.LeaderOf(cert.View) {
		n.stats.Rejected++
		return
	}
	if !keys.Verify(cert, cert.Sig) {
		n.badSig("FULL-PREPARE-CERT")
		return
	}
	if n.viewChanging || cert.View != n.view {
		return
	}
	// The whole claim of a full certificate is that *every* replica prepared.
	// With threshold signatures that is the n-of-n key's signature, which cannot
	// be produced without a share from all 3f+1; without them it is 3f+1
	// distinct valid prepares, and anything short of that is not a full
	// certificate whatever the collector calls it.
	if cert.ThreshSig != nil {
		if !n.verifyFullSig(cert.View, cert.Seq, cert.Digest, cert.ThreshSig) {
			n.stats.InvalidSigs++
			n.event("rejected FULL-PREPARE-CERT seq=%d: the n-of-n signature does not verify", cert.Seq)
			return
		}
	} else {
		if len(cert.Prepares) < msg.N {
			n.stats.Rejected++
			n.event("rejected FULL-PREPARE-CERT seq=%d: %d prepares, want %d",
				cert.Seq, len(cert.Prepares), msg.N)
			return
		}
		if !n.validPrepareProof(cert.View, cert.Seq, cert.Digest, cert.Prepares, nil) {
			return
		}
	}
	inst, ok := n.log[cert.Seq]
	if !ok || inst.view != cert.View || inst.digest != cert.Digest {
		if cert.PrePrep == nil || !n.validPrePrepare(cert.PrePrep) || cert.PrePrep.Digest != cert.Digest {
			n.stats.Rejected++
			return
		}
		inst = n.instanceFor(cert.PrePrep)
		if inst == nil {
			return
		}
		if cert.PrePrep.Req.Type != msg.OpNoOp {
			n.addPending(cert.PrePrep.Req)
		}
		n.event("adopted PRE-PREPARE seq=%d from a full certificate", cert.Seq)
	}
	n.event("FULL-PREPARE-CERTIFICATE seq=%d verified; committing without a commit phase", cert.Seq)
	n.applyFullPrepared(inst, cert.Prepares, cert.ThreshSig)
}
