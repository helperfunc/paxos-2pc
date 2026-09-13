package node

// sequenceWindow bounds the number of future slots admitted without progress.
// Checkpointed runs use the stable checkpoint as PBFT's low watermark. The
// assignment also supports checkpoint-free runs: those retain every log entry,
// so their admission window advances with execution instead of garbage collection.
const sequenceWindow = 200

func (n *Node) inLiveWindow(seq int) bool {
	if n.checkpointingLocked() && seq <= n.chk.stableSeq {
		return false
	}
	// Keep authenticated late votes for an existing current-view instance.
	// Execution advancing the admission horizon does not erase that log or
	// stop PrintLog from recording the remaining replica acknowledgements.
	if inst := n.log[seq]; inst != nil && inst.view == n.view {
		return true
	}
	// A validated new view may need our vote on an already executed slot, or
	// may carry history beyond a lagging replica's local admission window.
	if n.recoverySlots[seq] {
		return true
	}
	low, width := n.lastExec, sequenceWindow
	if n.checkpointingLocked() {
		low = n.chk.stableSeq
		if n.chk.period > width/2 {
			if n.chk.period > int(^uint(0)>>1)/2 {
				return seq > low
			}
			width = 2 * n.chk.period
		}
	}
	return seq > low && seq-low <= width
}

// assignPendingLocked resumes requests held back by the admission window.
func (n *Node) assignPendingLocked() {
	if !n.alive || n.viewChanging || !n.isLeader() {
		return
	}
	for _, d := range append([]string(nil), n.pendingOrder...) {
		if p := n.pending[d]; p != nil {
			n.leaderAssign(p.req)
		}
	}
}
