package node

import "pbftbank/internal/msg"

// cachedResultLocked uses the checkpointed client/timestamp identity as well
// as the local digest cache. A state transfer need not reproduce every request
// digest to suppress a retry of the client's latest completed request.
func (n *Node) cachedResultLocked(req *msg.Request, digest string) (execResult, bool) {
	if res, ok := n.applied[digest]; ok {
		return res, true
	}
	if ts, ok := n.lastTS[req.Client]; ok && req.Timestamp == ts {
		res, found := n.lastReply[req.Client]
		return res, found
	}
	return execResult{}, false
}
