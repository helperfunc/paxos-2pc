// The state machine half of the spec's second bonus part: the SmallBank
// workload. SmallBank models a bank in which every account has a checking and a
// savings balance, so its state lives in the same key-value datastore as the ten
// clients A..J, under its own keys (msg::checking_key and msg::savings_key). The
// transfer transactions of the CSV test files and the SmallBank transactions
// therefore share one replicated log and one execution path; they only touch
// different keys.
//
// SmallBank's DepositChecking, TransactSavings and WriteCheck move money in and
// out of the bank. So that the total is still an invariant worth asserting, the
// money comes from and goes to the reserve key, which stands for the world
// outside the bank: every SmallBank key taken together always sums to zero.
#include "node/replica.hpp"

namespace pb::node {

// apply_smallbank executes one SmallBank transaction against the datastore and
// returns the reply result. A transaction that cannot be applied - not enough
// money in the account it draws on - is reported failed, which is the abort the
// benchmark counts.
std::string Replica::apply_smallbank(const msg::Txn& t) {
    const std::string chk = msg::checking_key(t.from);
    const std::string sav = msg::savings_key(t.from);

    if (t.op == msg::kOpAmalgamate) {
        // Move everything account from has into account to's checking balance.
        const int total = balances_[chk] + balances_[sav];
        balances_[chk] = 0;
        balances_[sav] = 0;
        balances_[msg::checking_key(t.to)] += total;
        return msg::kResultSuccess;
    }
    if (t.op == msg::kOpDepositChecking) {
        if (t.amt <= 0) return msg::kResultFailed;
        balances_[chk] += t.amt;
        balances_[msg::kReserveKey] -= t.amt;
        return msg::kResultSuccess;
    }
    if (t.op == msg::kOpSendPayment) {
        if (t.amt <= 0 || balances_[chk] < t.amt) return msg::kResultFailed;
        balances_[chk] -= t.amt;
        balances_[msg::checking_key(t.to)] += t.amt;
        return msg::kResultSuccess;
    }
    if (t.op == msg::kOpTransactSavings) {
        // A deposit into or a withdrawal from savings; a withdrawal that would
        // overdraw the account is refused.
        if (balances_[sav] + t.amt < 0) return msg::kResultFailed;
        balances_[sav] += t.amt;
        balances_[msg::kReserveKey] -= t.amt;
        return msg::kResultSuccess;
    }
    if (t.op == msg::kOpWriteCheck) {
        // Pay a cheque out of checking, but only if the account as a whole
        // covers it. The classic benchmark charges an overdraft penalty instead
        // of refusing; refusing keeps the money in the system exactly conserved,
        // which is the property the tests assert.
        if (t.amt <= 0 || balances_[chk] + balances_[sav] < t.amt) return msg::kResultFailed;
        balances_[chk] -= t.amt;
        balances_[msg::kReserveKey] += t.amt;
        return msg::kResultSuccess;
    }
    if (t.op == msg::kOpBalance) {
        // A read. It normally never reaches this point, because the leader
        // answers it without consensus; an instance that does carry one leaves
        // the state alone.
        return msg::kResultSuccess;
    }
    return msg::kResultFailed;
}

// smallbank_balance is the total balance of one SmallBank account, which is what
// the Balance transaction reads.
int Replica::smallbank_balance(const std::string& acct) const {
    int total = 0;
    if (const auto it = balances_.find(msg::checking_key(acct)); it != balances_.end()) {
        total += it->second;
    }
    if (const auto it = balances_.find(msg::savings_key(acct)); it != balances_.end()) {
        total += it->second;
    }
    return total;
}

// answer_balance answers a SmallBank read. The leader serves it from its own
// state without consensus: the read takes no sequence number, is never proposed,
// never enters the exactly-once reply table and never starts an election timer.
// A backup hands it to the leader like any other request.
//
// This is the usual leader read: the leader executes every committed instance in
// order, so what it serves is the most recent state it has committed, but the
// value is not ordered against a write that committed elsewhere and has not
// reached it yet.
void Replica::answer_balance(const msg::Request& req) {
    if (is_leader_) {
        msg::Envelope rep;
        rep.kind = msg::Kind::Reply;
        rep.ballot = view_;
        rep.ts = req.ts;
        rep.client = req.client;
        rep.result = msg::kResultSuccess;
        rep.value = smallbank_balance(req.txn.from);
        send(msg::kClientID, rep);
        return;
    }
    if (!leader_.empty() && leader_ != id_) {
        msg::Envelope relay;
        relay.kind = msg::Kind::Request;
        relay.req = req;
        send(leader_, relay);
    }
}

}  // namespace pb::node
