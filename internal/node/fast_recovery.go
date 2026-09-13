package node

import (
	"sort"

	"pbftbank/internal/keys"
	"pbftbank/internal/msg"
	"pbftbank/internal/tsig"
)

// retainFastVoteLocked preserves our latest prepare independently of the live
// instance. A full certificate may reach only one correct replica; every voter
// therefore needs its own evidence for the next view, even without a certificate.
func (n *Node) retainFastVoteLocked(inst *instance, pr *msg.Prepare) {
	if n.fastWait <= 0 || inst == nil || inst.prePrep == nil || pr == nil || pr.From != n.id {
		return
	}
	pp := inst.prePrep
	if pr.Epoch != n.setEpoch || pr.Epoch != pp.Epoch || pr.View != pp.View ||
		pr.Seq != pp.Seq || pr.Digest != pp.Digest {
		return
	}
	if inst.fastVote != nil && pr.View <= inst.fastVote.View {
		return
	}
	// The retained metadata must not change when instanceFor re-bases the slot.
	vote, proposal := *pr, *pp
	inst.fastVote, inst.fastPrePrep = &vote, &proposal
}

func (n *Node) fastPreparedSetLocked(minS int) []*msg.FastPrepared {
	if n.fastWait <= 0 {
		return nil
	}
	seqs := make([]int, 0, len(n.log))
	for seq, inst := range n.log {
		if seq > minS && inst.fastVote != nil && inst.fastPrePrep != nil {
			seqs = append(seqs, seq)
		}
	}
	sort.Ints(seqs)
	var out []*msg.FastPrepared
	for _, seq := range seqs {
		inst := n.log[seq]
		out = append(out, &msg.FastPrepared{PrePrep: inst.fastPrePrep, Vote: inst.fastVote})
	}
	return out
}

// validFastPreparedSet validates individual fast votes, never ordinary prepared
// certificates. Each view-change sender may report only its own latest vote for
// each slot. Threshold votes need a verified share of the n-of-n statement;
// checking an index or the quorum statement alone does not authenticate it.
func (n *Node) validFastPreparedSet(vc *msg.ViewChange) bool {
	if vc == nil {
		return false
	}
	if len(vc.FastP) == 0 {
		return true
	}
	reject := func() bool {
		n.stats.Rejected++
		return false
	}
	if n.fastWait <= 0 || vc.Epoch != n.setEpoch || !msg.IsReplica(vc.From) {
		return reject()
	}
	seen := make(map[int]bool, len(vc.FastP))
	for _, entry := range vc.FastP {
		if entry == nil || entry.PrePrep == nil || entry.Vote == nil {
			return reject()
		}
		pp, vote := entry.PrePrep, entry.Vote
		if vote.From != vc.From || vote.Epoch != n.setEpoch || vote.View <= 0 ||
			vote.View >= vc.NewView || vote.Seq <= vc.MinS || vote.Seq <= 0 || seen[vote.Seq] ||
			pp.Epoch != vote.Epoch || pp.View != vote.View || pp.Seq != vote.Seq || pp.Digest != vote.Digest {
			return reject()
		}
		seen[vote.Seq] = true
		if !n.validPrePrepare(pp) {
			return false
		}
		if n.threshold {
			if vote.FShare == nil || vote.FShare.Index != msg.PartyIndex(vc.From) {
				return reject()
			}
			group, err := tsig.Full()
			if err != nil || !group.VerifyShare(msg.AllPreparedStatement(vote.Epoch, vote.View, vote.Seq, vote.Digest), vote.FShare) {
				return reject()
			}
		} else if !keys.Verify(vote, vote.Sig) {
			return reject()
		}
	}
	return true
}

// mergeFastCandidates augments original PBFT prepared-certificate selection.
// A digest's fast score is the f+1-th highest view among its distinct reporters.
// Votes may span views: requiring the same view loses a fast decision when some
// honest voters have re-proposed it while others still report the previous view.
// A prepared certificate wins at the same view. The synthetic Prepared entries
// returned here are only inputs to O construction, never certificates for VC.P.
func mergeFastCandidates(V []*msg.ViewChange, best map[int]*msg.Prepared) map[int]*msg.Prepared {
	if best == nil {
		best = map[int]*msg.Prepared{}
	}
	groups := map[int]map[string][]*msg.FastPrepared{}
	seenSenders := map[string]bool{}
	for _, vc := range V {
		if vc == nil || seenSenders[vc.From] {
			continue
		}
		seenSenders[vc.From] = true
		seenSeqs := map[int]bool{}
		for _, entry := range vc.FastP {
			if entry == nil || entry.PrePrep == nil || entry.Vote == nil {
				continue
			}
			vote := entry.Vote
			if seenSeqs[vote.Seq] || vote.From != vc.From {
				continue
			}
			seenSeqs[vote.Seq] = true
			if groups[vote.Seq] == nil {
				groups[vote.Seq] = map[string][]*msg.FastPrepared{}
			}
			groups[vote.Seq][vote.Digest] = append(groups[vote.Seq][vote.Digest], entry)
		}
	}
	for seq, digests := range groups {
		var fast *msg.Prepared
		for digest, entries := range digests {
			if len(entries) < msg.WeakQuorum {
				continue
			}
			sort.Slice(entries, func(i, j int) bool {
				if entries[i].Vote.View != entries[j].Vote.View {
					return entries[i].Vote.View > entries[j].Vote.View
				}
				return entries[i].Vote.From < entries[j].Vote.From
			})
			score := entries[msg.WeakQuorum-1].Vote.View
			if fast == nil || score > fast.View || (score == fast.View && digest < fast.Digest) {
				fast = &msg.Prepared{Seq: seq, View: score, Digest: digest, PrePrep: entries[0].PrePrep}
			}
		}
		if fast != nil && (best[seq] == nil || fast.View > best[seq].View) {
			best[seq] = fast
		}
	}
	return best
}
