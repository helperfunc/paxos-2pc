package node

import (
	"sort"

	"paxosbank/internal/msg"
)

// This file holds the exactly-once reply table.
//
// The spec has every replica keep the last reply it sent each client, answer
// a request it has already processed by resending that reply, and discard
// older ones. That is enough while a client waits for every reply, but the
// clients here give up on a request after MaxSends transmissions and go on
// with the next one, so a client can be waiting for the outcome of an older
// request while a newer one has already executed. The replica would then only
// hold the newer reply and could not tell the client what became of the older
// request.
//
// So, as in the client sessions of Ongaro's thesis (section 6.3), the table
// keeps per client the latest reply (lastRep) plus the replies of older
// requests the client has not acknowledged yet (older). Every request carries
// Ack, the client's lowest timestamp whose outcome it does not know; replies
// below it are dropped and the floor is remembered. The floor only moves when
// a request is executed, never when one merely arrives, so the table is a
// function of the executed log prefix like the balances are, and is part of
// the checkpoint digest and of a state transfer.

// replyFor returns the reply this replica sent for the executed request of
// client c with timestamp ts, if it still holds it.
func (n *Node) replyFor(c string, ts int64) (msg.Envelope, bool) {
	if last, ok := n.lastRep[c]; ok && last.TS == ts {
		return last, true
	}
	rep, ok := n.older[c][ts]
	return rep, ok
}

// answer decides what to tell a client that sends a request this replica has
// already decided, i.e. one whose timestamp is not newer than the client's
// last executed one. decided is false for a request that is new to the
// replica. For a decided request, send says whether there is a reply to send:
//
//   - the stored reply, if the request executed and the client has not
//     acknowledged it yet;
//   - nothing, if the client has already acknowledged it (a stale copy);
//   - superseded otherwise: the request never executed here, and since a newer
//     request of the same client has, it never will (execute turns it into a
//     no-op on every replica).
func (n *Node) answer(req msg.Request) (rep msg.Envelope, send, decided bool) {
	last, ok := n.lastRep[req.Client]
	if !ok || req.TS > last.TS {
		return msg.Envelope{}, false, false
	}
	if rep, ok := n.replyFor(req.Client, req.TS); ok {
		return rep, true, true
	}
	if req.TS < n.floor[req.Client] {
		return msg.Envelope{}, false, true
	}
	return msg.Envelope{
		Kind: msg.KReply, From: n.id, Ballot: n.view,
		TS: req.TS, Client: req.Client, Result: msg.ResultSuperseded,
	}, true, true
}

// noteAck raises client c's floor to ack and drops the replies below it. It is
// only called from execute, so every replica moves the floor at the same point
// of the log.
func (n *Node) noteAck(c string, ack int64) {
	if ack <= n.floor[c] {
		return
	}
	n.floor[c] = ack
	for ts := range n.older[c] {
		if ts < ack {
			delete(n.older[c], ts)
		}
	}
	if len(n.older[c]) == 0 {
		delete(n.older, c)
	}
}

// recordReply makes rep the client's latest reply. The one it replaces is kept
// for as long as the client has not acknowledged it.
func (n *Node) recordReply(rep msg.Envelope) {
	c := rep.Client
	if prev, ok := n.lastRep[c]; ok && prev.TS >= n.floor[c] {
		if n.older[c] == nil {
			n.older[c] = make(map[int64]msg.Envelope)
		}
		n.older[c][prev.TS] = prev
	}
	n.lastRep[c] = rep
}

// replyRecords flattens the reply table for a state transfer.
func (n *Node) replyRecords() []msg.ReplyRecord {
	out := make([]msg.ReplyRecord, 0, len(n.lastRep))
	add := func(r msg.Envelope) {
		out = append(out, msg.ReplyRecord{Client: r.Client, TS: r.TS, Result: r.Result, Ballot: r.Ballot})
	}
	for _, r := range n.lastRep {
		add(r)
	}
	for _, tbl := range n.older {
		for _, r := range tbl {
			add(r)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Client != out[j].Client {
			return out[i].Client < out[j].Client
		}
		return out[i].TS < out[j].TS
	})
	return out
}

// installReplies replaces the reply table with the one a state transfer
// carried: per client, the record with the highest timestamp is the latest
// reply and the others are the unacknowledged older ones.
func (n *Node) installReplies(recs []msg.ReplyRecord, floors map[string]int64) {
	n.lastRep = make(map[string]msg.Envelope)
	n.older = make(map[string]map[int64]msg.Envelope)
	n.floor = make(map[string]int64, len(floors))
	for c, f := range floors {
		n.floor[c] = f
	}
	for _, r := range recs {
		rep := msg.Envelope{
			Kind: msg.KReply, From: n.id, Ballot: r.Ballot,
			TS: r.TS, Client: r.Client, Result: r.Result,
		}
		last, ok := n.lastRep[r.Client]
		if ok && last.TS > r.TS {
			if n.older[r.Client] == nil {
				n.older[r.Client] = make(map[int64]msg.Envelope)
			}
			n.older[r.Client][r.TS] = rep
			continue
		}
		if ok {
			if n.older[r.Client] == nil {
				n.older[r.Client] = make(map[int64]msg.Envelope)
			}
			n.older[r.Client][last.TS] = last
		}
		n.lastRep[r.Client] = rep
	}
}

// floors copies the per-client floors for a state transfer.
func (n *Node) floors() map[string]int64 {
	out := make(map[string]int64, len(n.floor))
	for c, f := range n.floor {
		out[c] = f
	}
	return out
}
