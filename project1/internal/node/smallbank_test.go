package node

import (
	"testing"

	"paxosbank/internal/msg"
)

// sbState is the SmallBank half of a node's datastore, for readable failures.
func sbState(n *Node, accts ...string) map[string]int {
	out := map[string]int{}
	for _, a := range accts {
		out[a+":c"] = n.balances[msg.Checking(a)]
		out[a+":s"] = n.balances[msg.Savings(a)]
	}
	out["reserve"] = n.balances[msg.ReserveKey]
	return out
}

// sbTotal is the sum of every SmallBank key, which every transaction must
// leave alone: the reserve stands for the world outside the bank.
func sbTotal(n *Node) int {
	total := 0
	for k, v := range n.balances {
		if len(k) > 2 && (k == msg.ReserveKey || k[:2] == "sb") {
			total += v
		}
	}
	return total
}

// apply runs one SmallBank transaction through the replicated log, the way a
// real one arrives, and returns the reply result.
func apply(t *testing.T, n *Node, seq int, ts int64, txn msg.Txn) string {
	t.Helper()
	n.commitValue(msg.Ballot{Round: 1, Node: 1}, seq, msg.Request{
		Client: "A", TS: ts, Txn: txn,
	})
	n.tryExecute()
	inst := n.log[seq]
	if inst == nil {
		t.Fatalf("seq %d is missing", seq)
	}
	return inst.Result
}

// TestSmallBankTransactions checks the state effect of every SmallBank
// transaction type, and that the money in the system never changes.
func TestSmallBankTransactions(t *testing.T) {
	n := newTestNode(t, "n1")
	seq, ts := 0, int64(0)
	next := func(txn msg.Txn) string {
		seq++
		ts++
		return apply(t, n, seq, ts, txn)
	}

	// Fund sb1 and sb2 out of the reserve.
	if r := next(msg.Txn{Op: msg.OpDepositChecking, From: "sb1", Amt: 100}); r != msg.ResultSuccess {
		t.Fatalf("DepositChecking = %q", r)
	}
	if got := n.balances[msg.Checking("sb1")]; got != 100 {
		t.Errorf("sb1 checking = %d, want 100", got)
	}
	if got := n.balances[msg.ReserveKey]; got != -100 {
		t.Errorf("reserve = %d, want -100: a deposit comes from outside the bank", got)
	}
	next(msg.Txn{Op: msg.OpTransactSavings, From: "sb1", Amt: 50})
	if got := n.balances[msg.Savings("sb1")]; got != 50 {
		t.Errorf("sb1 savings = %d, want 50", got)
	}
	next(msg.Txn{Op: msg.OpDepositChecking, From: "sb2", Amt: 10})

	// TransactSavings refuses to overdraw savings.
	if r := next(msg.Txn{Op: msg.OpTransactSavings, From: "sb1", Amt: -80}); r != msg.ResultFailed {
		t.Errorf("TransactSavings of -80 against 50 = %q, want failed", r)
	}
	if got := n.balances[msg.Savings("sb1")]; got != 50 {
		t.Errorf("a refused TransactSavings changed savings to %d", got)
	}
	if r := next(msg.Txn{Op: msg.OpTransactSavings, From: "sb1", Amt: -20}); r != msg.ResultSuccess {
		t.Errorf("TransactSavings of -20 = %q, want success", r)
	}
	if got := n.balances[msg.Savings("sb1")]; got != 30 {
		t.Errorf("sb1 savings = %d, want 30", got)
	}

	// SendPayment moves checking to checking, and needs the money.
	if r := next(msg.Txn{Op: msg.OpSendPayment, From: "sb1", To: "sb2", Amt: 40}); r != msg.ResultSuccess {
		t.Errorf("SendPayment = %q, want success", r)
	}
	if c1, c2 := n.balances[msg.Checking("sb1")], n.balances[msg.Checking("sb2")]; c1 != 60 || c2 != 50 {
		t.Errorf("after SendPayment sb1 checking = %d and sb2 checking = %d, want 60 and 50", c1, c2)
	}
	if r := next(msg.Txn{Op: msg.OpSendPayment, From: "sb1", To: "sb2", Amt: 500}); r != msg.ResultFailed {
		t.Errorf("SendPayment of 500 against 60 = %q, want failed", r)
	}

	// WriteCheck pays out of checking against the whole account.
	if r := next(msg.Txn{Op: msg.OpWriteCheck, From: "sb1", Amt: 80}); r != msg.ResultSuccess {
		t.Errorf("WriteCheck of 80 against 60+30 = %q, want success", r)
	}
	if got := n.balances[msg.Checking("sb1")]; got != -20 {
		t.Errorf("sb1 checking = %d, want -20 (the cheque was covered by savings)", got)
	}
	if r := next(msg.Txn{Op: msg.OpWriteCheck, From: "sb1", Amt: 500}); r != msg.ResultFailed {
		t.Errorf("WriteCheck of 500 = %q, want failed", r)
	}

	// Amalgamate empties one account into another's checking.
	before := n.balances[msg.Checking("sb2")]
	moved := n.balances[msg.Checking("sb1")] + n.balances[msg.Savings("sb1")]
	if r := next(msg.Txn{Op: msg.OpAmalgamate, From: "sb1", To: "sb2"}); r != msg.ResultSuccess {
		t.Errorf("Amalgamate = %q, want success", r)
	}
	if c, s := n.balances[msg.Checking("sb1")], n.balances[msg.Savings("sb1")]; c != 0 || s != 0 {
		t.Errorf("after Amalgamate sb1 = %d/%d, want it emptied", c, s)
	}
	if got := n.balances[msg.Checking("sb2")]; got != before+moved {
		t.Errorf("sb2 checking = %d, want %d", got, before+moved)
	}

	// Balance is a read: it changes nothing.
	state := sbState(n, "sb1", "sb2")
	if r := next(msg.Txn{Op: msg.OpBalance, From: "sb2"}); r != msg.ResultSuccess {
		t.Errorf("Balance = %q, want success", r)
	}
	after := sbState(n, "sb1", "sb2")
	for k, v := range state {
		if after[k] != v {
			t.Errorf("Balance changed %s from %d to %d", k, v, after[k])
		}
	}

	if got := sbTotal(n); got != 0 {
		t.Errorf("the SmallBank keys sum to %d, want 0: no transaction may create money", got)
	}
	if got := n.balances["A"]; got != 10 {
		t.Errorf("the ten banking clients must be untouched, A = %d", got)
	}
}

// TestBalanceIsAnsweredWithoutConsensus checks that the leader answers a
// Balance read straight from its state: no sequence number is used and no
// ACCEPT is sent.
func TestBalanceIsAnsweredWithoutConsensus(t *testing.T) {
	n := newTestNode(t, "n1")
	var sent []addressed
	n.SetTransport(addrCapture{&sent})
	n.isLeader = true
	n.view = msg.Ballot{Round: 1, Node: 1}
	n.balances[msg.Checking("sb3")] = 40
	n.balances[msg.Savings("sb3")] = 2

	before := n.nextSeq
	n.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: msg.Request{
		Client: "A", TS: 1, Txn: msg.Txn{Op: msg.OpBalance, From: "sb3"},
	}})

	if n.nextSeq != before {
		t.Errorf("a Balance read must not take a sequence number (nextSeq %d -> %d)",
			before, n.nextSeq)
	}
	if len(n.pending) != 0 {
		t.Errorf("a Balance read must not leave anything pending: %v", n.pending)
	}
	var reply *msg.Envelope
	for i := range sent {
		if sent[i].e.Kind == msg.KAccept {
			t.Errorf("a Balance read must not be proposed: %v", sent[i].e)
		}
		if sent[i].to == msg.ClientID && sent[i].e.Kind == msg.KReply {
			reply = &sent[i].e
		}
	}
	if reply == nil {
		t.Fatalf("the leader must answer the read itself, got %v", sent)
	}
	if reply.Value != 42 || reply.Result != msg.ResultSuccess {
		t.Errorf("reply = %+v, want value 42 and success", reply)
	}
	if _, ok := n.lastRep["A"]; ok {
		t.Errorf("a read must not enter the exactly-once reply table")
	}

	// A backup passes the read to the leader instead of answering it.
	b := newTestNode(t, "n2")
	var sent2 []addressed
	b.SetTransport(addrCapture{&sent2})
	b.view = msg.Ballot{Round: 1, Node: 1}
	b.leader = "n1"
	b.Deliver(msg.Envelope{Kind: msg.KRequest, From: msg.ClientID, Req: msg.Request{
		Client: "A", TS: 1, Txn: msg.Txn{Op: msg.OpBalance, From: "sb3"},
	}})
	relayed := false
	for _, s := range sent2 {
		if s.to == "n1" && s.e.Kind == msg.KRequest {
			relayed = true
		}
	}
	if !relayed {
		t.Errorf("a backup should relay the read to the leader, got %v", sent2)
	}
	if len(b.pending) != 0 {
		t.Errorf("a read must not make a backup start an election timer: %v", b.pending)
	}
}
