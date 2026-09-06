// The SmallBank state machine, the specification's fourth bonus part.
//
// SmallBank (Cahill, Rohm and Fekete, TODS 2009) models a retail bank: each
// customer holds a checking and a savings balance and six transaction types
// touch them. The point of running it here is that it is *not* a separate
// system -- an operation is an ordinary signed client request, the leader
// orders it, and the replicas execute it against the same key-value datastore
// that holds the ten CSV clients' balances, under the keys
// msg::checking_key(account) and msg::savings_key(account). Everything the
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
// The bench suite's conservation test therefore runs the conserving subset.
#include <format>

#include "node/node.hpp"

namespace node {

// bench_account_name is the name of the i'th benchmark account.
std::string bench_account_name(int i) { return std::format("acct{}", i); }

// seed_benchmark funds the benchmark's accounts as part of a flush. It is the
// one piece of state that does not arrive through consensus, and it does not
// need to: the driver hands every replica the identical instruction, so they
// all start from the identical datastore, which is what an initial snapshot is.
void Node::seed_benchmark(int accounts, int checking, int savings) {
  for (int i = 0; i < accounts; ++i) {
    const std::string a = bench_account_name(i);
    balances_[msg::checking_key(a)] = checking;
    balances_[msg::savings_key(a)] = savings;
  }
  bench_accounts_ = accounts;
}

// execute_small_bank applies one SmallBank transaction. The returned balance is
// the customer's checking balance afterwards, which is what the client's reply
// carries and what two replicas have to agree on.
ExecResult Node::execute_small_bank(const msg::Request& req) {
  ExecResult res;
  res.client = req.client;
  res.timestamp = req.timestamp;
  res.result = "SUCCESS";
  const std::string sc = msg::checking_key(req.sender);
  const std::string ss = msg::savings_key(req.sender);

  switch (req.type) {
    case msg::ReqType::kBalance:
      // Read-only requests normally take the read-only path; this is the
      // fallback, when a client could not gather 2f+1 matching replies and
      // resubmitted through consensus.
      res.balance = balances_[sc] + balances_[ss];
      break;

    case msg::ReqType::kDepositChecking:
      if (req.amount < 0) {
        res.result = "FAILED (negative deposit)";
      } else {
        balances_[sc] += req.amount;
      }
      res.balance = balances_[sc];
      break;

    case msg::ReqType::kTransactSavings:
      // A withdrawal that would overdraw the savings account is refused; a
      // deposit always succeeds.
      if (balances_[ss] + req.amount < 0) {
        res.result = "FAILED (insufficient savings)";
      } else {
        balances_[ss] += req.amount;
      }
      res.balance = balances_[sc];
      break;

    case msg::ReqType::kAmalgamate: {
      // Everything the sender holds moves into the receiver's checking balance,
      // and the sender is left at zero.
      const std::string rc = msg::checking_key(req.receiver);
      balances_[rc] += balances_[sc] + balances_[ss];
      balances_[sc] = 0;
      balances_[ss] = 0;
      res.balance = balances_[sc];
      break;
    }

    case msg::ReqType::kSendPayment: {
      const std::string rc = msg::checking_key(req.receiver);
      if (req.amount < 0 || balances_[sc] < req.amount) {
        res.result = "FAILED (insufficient checking)";
      } else {
        balances_[sc] -= req.amount;
        balances_[rc] += req.amount;
      }
      res.balance = balances_[sc];
      break;
    }

    case msg::ReqType::kWriteCheck: {
      // SmallBank's bounced cheque: writing for more than the customer holds
      // costs an extra unit.
      const int total = balances_[sc] + balances_[ss];
      int amount = req.amount;
      if (amount > total) {
        ++amount;
        res.result = "SUCCESS (overdrawn, penalty applied)";
      }
      balances_[sc] -= amount;
      res.balance = balances_[sc];
      break;
    }

    default: res.result = "FAILED (unknown operation)"; break;
  }
  return res;
}

// bench_state reports the two balances of every benchmark account, in account
// order, for the driver's inspection command.
std::pair<std::vector<int>, std::vector<int>> Node::bench_state() const {
  std::vector<int> checking;
  std::vector<int> savings;
  checking.reserve(static_cast<std::size_t>(bench_accounts_));
  savings.reserve(static_cast<std::size_t>(bench_accounts_));
  for (int i = 0; i < bench_accounts_; ++i) {
    const std::string a = bench_account_name(i);
    const auto c = balances_.find(msg::checking_key(a));
    const auto s = balances_.find(msg::savings_key(a));
    checking.push_back(c == balances_.end() ? 0 : c->second);
    savings.push_back(s == balances_.end() ? 0 : s->second);
  }
  return {std::move(checking), std::move(savings)};
}

}  // namespace node
