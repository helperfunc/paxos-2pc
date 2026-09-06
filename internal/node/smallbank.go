package node

import (
	"fmt"

	"pbftbank/internal/msg"
)

// The SmallBank state machine, the specification's fourth bonus part.
//
// SmallBank (Cahill, Rohm and Fekete, TODS 2009) models a retail bank: each
// customer holds a checking and a savings balance and six transaction types
// touch them. The point of running it here is that it is *not* a separate
// system -- an operation is an ordinary signed client request, the leader
// orders it, and the replicas execute it against the same key-value datastore
// that holds the ten CSV clients' balances, under the keys
// msg.CheckingKey(account) and msg.SavingsKey(account). Everything the
// benchmark measures therefore goes through pre-prepare, prepare, commit (or
// the fast path), execution and reply, with the same signatures and the same
// exactly-once table.
//
// The transaction semantics follow the benchmark's definitions. Two of them
// create or destroy money on purpose, which is worth being explicit about
// because it means the sum over all accounts is *not* an invariant of a
// SmallBank run the way it is of a CSV set:
//
//   - DepositChecking and TransactSavings are deposits from outside the bank.
//   - WriteCheck removes money, with a one unit penalty when the customer
//     overdraws -- SmallBank's way of modelling a bounced cheque.
//   - Balance, Amalgamate and SendPayment conserve it exactly.
//
// internal/bench's conservation test therefore runs the conserving subset.

// seedBenchmarkLocked funds the benchmark's accounts as part of a flush. It is
// the one piece of state that does not arrive through consensus, and it does
// not need to: the driver hands every replica the identical instruction, so
// they all start from the identical datastore, which is what an initial
// snapshot is.
func (n *Node) seedBenchmarkLocked(accounts, checking, savings int) {
	for i := 0; i < accounts; i++ {
		a := BenchAccountName(i)
		n.balances[msg.CheckingKey(a)] = checking
		n.balances[msg.SavingsKey(a)] = savings
	}
	n.benchAccounts = accounts
}

// BenchAccountName is the name of the i'th benchmark account.
func BenchAccountName(i int) string { return fmt.Sprintf("acct%d", i) }

// executeSmallBank applies one SmallBank transaction. The returned balance is
// the customer's checking balance afterwards, which is what the client's reply
// carries and what two replicas have to agree on.
func (n *Node) executeSmallBank(req *msg.Request) execResult {
	res := execResult{client: req.Client, timestamp: req.Timestamp, result: "SUCCESS"}
	sc, ss := msg.CheckingKey(req.Sender), msg.SavingsKey(req.Sender)

	switch req.Type {
	case msg.OpBalance:
		// Read-only requests normally take the read-only path; this is the
		// fallback, when a client could not gather 2f+1 matching replies and
		// resubmitted through consensus.
		res.balance = n.balances[sc] + n.balances[ss]

	case msg.OpDepositChecking:
		if req.Amount < 0 {
			res.result = "FAILED (negative deposit)"
		} else {
			n.balances[sc] += req.Amount
		}
		res.balance = n.balances[sc]

	case msg.OpTransactSavings:
		// A withdrawal that would overdraw the savings account is refused; a
		// deposit always succeeds.
		if n.balances[ss]+req.Amount < 0 {
			res.result = "FAILED (insufficient savings)"
		} else {
			n.balances[ss] += req.Amount
		}
		res.balance = n.balances[sc]

	case msg.OpAmalgamate:
		// Everything the sender holds moves into the receiver's checking
		// balance, and the sender is left at zero.
		rc := msg.CheckingKey(req.Receiver)
		n.balances[rc] += n.balances[sc] + n.balances[ss]
		n.balances[sc] = 0
		n.balances[ss] = 0
		res.balance = n.balances[sc]

	case msg.OpSendPayment:
		rc := msg.CheckingKey(req.Receiver)
		if req.Amount < 0 || n.balances[sc] < req.Amount {
			res.result = "FAILED (insufficient checking)"
		} else {
			n.balances[sc] -= req.Amount
			n.balances[rc] += req.Amount
		}
		res.balance = n.balances[sc]

	case msg.OpWriteCheck:
		// SmallBank's bounced cheque: writing for more than the customer holds
		// costs an extra unit.
		total := n.balances[sc] + n.balances[ss]
		amount := req.Amount
		if amount > total {
			amount++
			res.result = "SUCCESS (overdrawn, penalty applied)"
		}
		n.balances[sc] -= amount
		res.balance = n.balances[sc]

	default:
		res.result = "FAILED (unknown operation)"
	}
	return res
}

// benchStateLocked reports the two balances of every benchmark account, in
// account order, for the driver's inspection command.
func (n *Node) benchStateLocked() ([]int, []int) {
	checking := make([]int, 0, n.benchAccounts)
	savings := make([]int, 0, n.benchAccounts)
	for i := 0; i < n.benchAccounts; i++ {
		a := BenchAccountName(i)
		checking = append(checking, n.balances[msg.CheckingKey(a)])
		savings = append(savings, n.balances[msg.SavingsKey(a)])
	}
	return checking, savings
}
