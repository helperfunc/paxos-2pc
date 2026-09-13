package node

import "paxosbank/internal/msg"

// This file implements the state machine half of the spec's second bonus part:
// the SmallBank workload. SmallBank models a bank in which every account has a
// checking and a savings balance, so its state lives in the same key-value
// datastore as the ten clients A..J, under its own keys (see msg.Checking and
// msg.Savings). The transfer transactions of the CSV test files and the
// SmallBank transactions therefore share one replicated log and one execution
// path; they only touch different keys.
//
// SmallBank's DepositChecking, TransactSavings and WriteCheck move money in and
// out of the bank. So that the total is still an invariant worth asserting,
// the money comes from and goes to the reserve key, which stands for the world
// outside the bank: every SmallBank key taken together always sums to zero.

// applySmallBank executes one SmallBank transaction against the datastore and
// returns the reply result. A transaction that cannot be applied - not enough
// money in the account it draws on - is reported failed, which is the abort
// the benchmark counts.
func (n *Node) applySmallBank(t msg.Txn) string {
	chk, sav := msg.Checking(t.From), msg.Savings(t.From)
	switch t.Op {
	case msg.OpAmalgamate:
		// Move everything account From has into account To's checking balance.
		total := n.balances[chk] + n.balances[sav]
		n.balances[chk] = 0
		n.balances[sav] = 0
		n.balances[msg.Checking(t.To)] += total
		return msg.ResultSuccess

	case msg.OpDepositChecking:
		if t.Amt <= 0 {
			return msg.ResultFailed
		}
		n.balances[chk] += t.Amt
		n.balances[msg.ReserveKey] -= t.Amt
		return msg.ResultSuccess

	case msg.OpSendPayment:
		if t.Amt <= 0 || n.balances[chk] < t.Amt {
			return msg.ResultFailed
		}
		n.balances[chk] -= t.Amt
		n.balances[msg.Checking(t.To)] += t.Amt
		return msg.ResultSuccess

	case msg.OpTransactSavings:
		// A deposit into or a withdrawal from savings; a withdrawal that would
		// overdraw the account is refused.
		if n.balances[sav]+t.Amt < 0 {
			return msg.ResultFailed
		}
		n.balances[sav] += t.Amt
		n.balances[msg.ReserveKey] -= t.Amt
		return msg.ResultSuccess

	case msg.OpWriteCheck:
		// Pay a cheque out of checking, but only if the account as a whole
		// covers it. The classic benchmark charges an overdraft penalty
		// instead of refusing; refusing keeps the money in the system exactly
		// conserved, which is the property the tests assert.
		if t.Amt <= 0 || n.balances[chk]+n.balances[sav] < t.Amt {
			return msg.ResultFailed
		}
		n.balances[chk] -= t.Amt
		n.balances[msg.ReserveKey] += t.Amt
		return msg.ResultSuccess

	case msg.OpBalance:
		// A read. It normally never reaches this point, because the leader
		// answers it without consensus; an instance that does carry one leaves
		// the state alone.
		return msg.ResultSuccess
	}
	return msg.ResultFailed
}

// smallBankBalance is the total balance of one SmallBank account, which is
// what the Balance transaction reads.
func (n *Node) smallBankBalance(acct string) int {
	return n.balances[msg.Checking(acct)] + n.balances[msg.Savings(acct)]
}

// answerBalance answers a SmallBank read. The leader serves it from its own
// state without consensus: the read takes no sequence number, is never
// proposed, never enters the exactly-once reply table and never starts an
// election timer. A backup hands it to the leader like any other request.
//
// This is the usual leader read: the leader executes every committed instance
// in order, so what it serves is the most recent state it has committed, but
// the value is not ordered against a write that committed elsewhere and has
// not reached it yet.
func (n *Node) answerBalance(req msg.Request) {
	switch {
	case n.isLeader:
		n.send(msg.ClientID, msg.Envelope{
			Kind: msg.KReply, Ballot: n.view, TS: req.TS, Client: req.Client,
			Result: msg.ResultSuccess, Value: n.smallBankBalance(req.Txn.From),
		})
	case n.leader != "" && n.leader != n.id:
		n.send(n.leader, msg.Envelope{Kind: msg.KRequest, Req: req})
	}
}
