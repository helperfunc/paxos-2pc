package node

import (
	"fmt"
	"sort"

	"pbftbank/internal/msg"
)

// logLinesLocked renders PrintLog for this replica: one line per sequence
// number with the request metadata and the protocol stage it reached, then the
// notable events (view changes, rejected messages, attacks applied).
func (n *Node) logLinesLocked() []string {
	var out []string
	// liveInSet, not alive: the driver quiesces the replicas before it collects
	// their logs, so alive is false for all seven by the time this runs and the
	// header used to claim every replica had been dead. What the reader needs is
	// the liveness the set was configured with.
	out = append(out, fmt.Sprintf("node=%s alive=%v view=%d leader=%s byzantine=%s",
		n.id, n.liveInSet, n.view, msg.LeaderOf(n.view), describeAttacks(n.byz)))
	out = append(out, fmt.Sprintf("executed=%d pre-prepares-sent=%d view-changes-sent=%d new-views-sent=%d "+
		"invalid-signatures-dropped=%d in-dark-drops=%d other-rejects=%d foreign-epoch-dropped=%d",
		n.stats.Executed, n.stats.PrePreparesSent, n.stats.ViewChangesSent, n.stats.NewViewsSent,
		n.stats.InvalidSigs, n.stats.DarkDrops, n.stats.Rejected, n.stats.ForeignEpoch))
	if n.fastWait > 0 {
		out = append(out, fmt.Sprintf(
			"fast-path-wait=%s full-certificates-issued=%d committed-fast=%d committed-slow=%d fallbacks=%d",
			n.fastWait, n.stats.FastPathCerts, n.stats.FastPathCommits,
			n.stats.SlowPathCommits, n.stats.FastPathFallback))
	}
	// The certificate accounting belongs to the threshold-signature bonus and
	// is printed only when that is switched on; on the plain run a certificate
	// is the quorum of ed25519 votes it always was and there is nothing new to
	// report.
	if n.threshold && n.stats.CertCount > 0 {
		out = append(out, fmt.Sprintf(
			"certificates-issued=%d authentication=%q mean-encoded-size=%d bytes bad-shares-dropped=%d",
			n.stats.CertCount, "threshold signature",
			n.stats.CertBytesSum/n.stats.CertCount, n.stats.BadShares))
	}
	if n.chk != nil && n.chk.period > 0 {
		out = append(out, fmt.Sprintf(
			"checkpoint-period=%d checkpoints-sent=%d stable-checkpoint=%d state-transfers-in=%d state-responses-served=%d",
			n.chk.period, n.stats.CheckpointsSent, n.chk.stableSeq,
			n.stats.StateTransfers, n.stats.StatesServed))
	}

	seqs := make([]int, 0, len(n.log))
	for s := range n.log {
		seqs = append(seqs, s)
	}
	sort.Ints(seqs)
	if len(seqs) == 0 {
		out = append(out, "  (log is empty)")
	}
	for _, s := range seqs {
		inst := n.log[s]
		client, ts := "-", int64(0)
		if inst.req != nil {
			client, ts = inst.req.Client, inst.req.Timestamp
		}
		if client == "" {
			client = "-"
		}
		// path= says which of the two ordering paths the instance took, and it
		// exists only because the fast path does. With the fast path off there
		// is one path, so the column is left out and the row is the row the
		// plain protocol always printed.
		path := ""
		if n.fastWait > 0 {
			path = fmt.Sprintf("path=%-6s ", pathOf(inst))
		}
		out = append(out, fmt.Sprintf(
			"  seq=%-3d view=%-2d status=%-2s %sdigest=%s req=%-14s client=%s ts=%d "+
				"prepares-collected=%d commits-collected=%d prepare-certificate=%d",
			inst.seq, inst.view, inst.status, path, msg.Short(inst.digest), inst.req.String(),
			client, ts, len(inst.prepares), len(inst.commits), len(inst.proof)))
	}
	if len(n.pending) > 0 {
		var ds []string
		for _, d := range n.pendingOrder {
			if p, ok := n.pending[d]; ok {
				ds = append(ds, fmt.Sprintf("%s%s", p.req.String(), "@"+msg.Short(d)))
			}
		}
		out = append(out, "  pending (not yet executed): "+joinComma(ds))
	}
	if len(n.events) > 0 {
		out = append(out, "  events:")
		for _, e := range n.events {
			out = append(out, "    "+e)
		}
	}
	return out
}

// pathOf says which of the two ordering paths an instance took, which is the
// only externally visible difference the fast path makes to a log entry.
func pathOf(inst *instance) string {
	if inst.fastPath {
		return "fast"
	}
	if inst.status >= StatusC {
		return "normal"
	}
	return "-"
}

func joinComma(xs []string) string {
	s := ""
	for i, x := range xs {
		if i > 0 {
			s += ", "
		}
		s += x
	}
	return s
}

func describeAttacks(a msg.AttackSpec) string {
	var parts []string
	if a.Sign {
		parts = append(parts, "sign")
	}
	if a.Crash {
		parts = append(parts, "crash")
	}
	if a.Time {
		parts = append(parts, "time")
	}
	if len(a.Dark) > 0 {
		parts = append(parts, "dark("+joinComma(a.Dark)+")")
	}
	if len(a.Equiv) > 0 {
		parts = append(parts, "equivocation("+joinComma(a.Equiv)+")")
	}
	if len(parts) == 0 {
		return "none"
	}
	return "[" + joinComma(parts) + "]"
}

// newViewDumpsLocked renders every new-view message this replica holds,
// including the view-change messages that justified it.
func (n *Node) newViewDumpsLocked() []msg.NewViewDump {
	var out []msg.NewViewDump
	for _, nv := range n.newViews {
		d := msg.NewViewDump{View: nv.View, Leader: nv.From, Holders: []string{n.id}}
		for _, vc := range nv.V {
			vd := msg.ViewChangeDump{From: vc.From, NewView: vc.NewView, MinS: vc.MinS,
				MinSDig: msg.Short(vc.MinSDigst), NumC: len(vc.C)}
			for _, p := range vc.P {
				summary := "<unknown>"
				if p.PrePrep != nil && p.PrePrep.Req != nil {
					summary = p.PrePrep.Req.String()
				}
				vd.Prepared = append(vd.Prepared, msg.PreparedDump{
					Seq: p.Seq, View: p.View, Digest: msg.Short(p.Digest),
					Summary: summary, NumPrepares: len(p.Prepares),
				})
			}
			for _, p := range vc.FastP {
				vd.FastVotes = append(vd.FastVotes, msg.PreparedDump{
					Seq: p.Vote.Seq, View: p.Vote.View, Digest: msg.Short(p.Vote.Digest),
					Summary: p.PrePrep.Req.String(), NumPrepares: 1,
				})
			}
			d.ViewChanges = append(d.ViewChanges, vd)
		}
		for _, pp := range nv.O {
			noop := pp.Req == nil || pp.Req.Type == msg.OpNoOp
			summary := "<no-op>"
			if !noop {
				summary = pp.Req.String()
			}
			d.O = append(d.O, msg.ODump{Seq: pp.Seq, Digest: msg.Short(pp.Digest), Summary: summary, NoOp: noop})
		}
		out = append(out, d)
	}
	return out
}

// viewChangeRoundLinesLocked reports the view-change rounds this replica took
// part in. A round that produced no new-view message (because the designated
// leader was faulty) shows up here and nowhere else.
func (n *Node) viewChangeRoundLinesLocked() []string {
	var out []string
	views := make([]int, 0, len(n.vcMsgs))
	for v := range n.vcMsgs {
		views = append(views, v)
	}
	sort.Ints(views)
	for _, v := range views {
		froms := make([]string, 0, len(n.vcMsgs[v]))
		for id := range n.vcMsgs[v] {
			froms = append(froms, id)
		}
		sort.Strings(froms)
		installed := false
		for _, nv := range n.newViews {
			if nv.View == v {
				installed = true
			}
		}
		out = append(out, fmt.Sprintf("view-change round for view %d: leader=%s view-change messages from [%s] new-view installed=%v",
			v, msg.LeaderOf(v), joinComma(froms), installed))
	}
	return out
}
