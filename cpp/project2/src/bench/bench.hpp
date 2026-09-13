// The SmallBank workload: which accounts, which operations, in what
// proportions, and the measurement of what came back. Every operation it issues
// is an ordinary signed client request that goes through the same consensus
// path as a transaction from a CSV test set; the state machine itself lives in
// src/node/smallbank.cpp.
//
// SmallBank (Cahill, Rohm and Fekete, "Serializable isolation for snapshot
// databases", TODS 2009) models a retail bank. Each customer has a checking and
// a savings balance and six transaction types touch them:
//
//   Balance(N)              read-only: the customer's total holdings
//   DepositChecking(N, V)   add V to checking
//   TransactSavings(N, V)   add or remove V from savings, refusing to overdraw
//   Amalgamate(N1, N2)      move everything N1 holds into N2's checking
//   SendPayment(N1, N2, V)  move V from N1's checking to N2's, if it is there
//   WriteCheck(N, V)        take V out of checking, with a one unit penalty if
//                           V exceeds the customer's total holdings
//
// Its defining feature is skew: a small hot set of accounts receives most of the
// accesses, so the leader is ordering conflicting operations rather than an
// embarrassingly parallel stream.
#pragma once

#include <chrono>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "client/client.hpp"
#include "msg/msg.hpp"

namespace bench {

using Nanos = std::chrono::nanoseconds;

// Mix is the proportion of each transaction type, in percent. It is
// normalised, so the weights do not have to add up to a hundred.
struct Mix {
  int amalgamate = 0;
  int balance = 0;
  int deposit_checking = 0;
  int send_payment = 0;
  int transact_savings = 0;
  int write_check = 0;

  bool empty() const {
    return amalgamate == 0 && balance == 0 && deposit_checking == 0 && send_payment == 0 &&
           transact_savings == 0 && write_check == 0;
  }
};

// default_mix is the proportion SmallBank is usually run with: an even spread
// over the six types with the payment path weighted more heavily, because it is
// the one that both reads and writes two accounts.
Mix default_mix();

// Config describes one benchmark run.
struct Config {
  // accounts is how many customers exist, hot how many of them form the hot
  // set, and hot_fraction the probability that an account access lands in it.
  int accounts = 100;
  int hot = 10;
  double hot_fraction = 0.9;
  // checking and savings are what each account is funded with before the run.
  int checking = 1000;
  int savings = 1000;
  // ops is how many operations to issue and clients how many of the ten client
  // identities issue them concurrently. Each client is closed-loop, so clients
  // is the offered concurrency.
  int ops = 200;
  int clients = msg::kNumClients;
  Mix mix = default_mix();
  // max_amount bounds the value of a single operation.
  int max_amount = 50;
  std::uint64_t seed = 1;

  // normalise fills in anything left at zero and clamps the rest.
  void normalise();
};

// Op is one generated operation.
struct Op {
  msg::ReqType type = msg::ReqType::kBalance;
  std::string name;
  std::string sender;
  std::string receiver;
  int amount = 0;
  // hot is true when the operation's primary account is in the hot set.
  bool hot = false;
};

// TypeStat is the per-transaction-type outcome.
struct TypeStat {
  std::string name;
  int issued = 0;
  int succeeded = 0;
  int failed = 0;
  int no_reply = 0;
  int skipped = 0;
  std::vector<Nanos> latencies;
  Nanos mean{0};
  Nanos p99{0};
};

// Result is what a run produced.
struct Result {
  Config cfg;
  Nanos elapsed{0};
  int issued = 0;
  int succeeded = 0;
  int failed = 0;
  int no_reply = 0;
  int skipped = 0;  // planned operations that were never transmitted
  double throughput = 0;
  Nanos mean{0};
  Nanos median{0};
  Nanos p99{0};
  int hot_hits = 0;
  std::vector<TypeStat> by_type;

  // failure_rate is the share of operations that did not come back successful
  // -- both the ones the state machine refused, such as an overdraft, and the
  // ones no quorum answered.
  double failure_rate() const;
  // measured_hot_fraction is the share of operations whose primary account was
  // hot, which should come out near the configured skew.
  double measured_hot_fraction() const;
};

// account_name is the name of the i'th benchmark account. It has to agree with
// node::bench_account_name; the test "the account names agree" pins them
// together.
std::string account_name(int i);

// Generator produces the operation stream. It is deterministic given the seed.
class Generator {
 public:
  explicit Generator(Config cfg);
  // next generates one operation.
  Op next();

 private:
  // account picks an account, hot with probability hot_fraction.
  std::pair<int, bool> account();

  struct Weighted {
    msg::ReqType type;
    std::string name;
    int weight;
  };

  Config cfg_;
  std::mt19937_64 rnd_;
  std::vector<Weighted> weights_;
  int total_ = 0;
};

// Submitter is the part of the client hub the benchmark needs. The driver
// passes the real hub; the tests pass a stub.
class Submitter {
 public:
  virtual ~Submitter() = default;
  // submit issues ops through the given client identities, closed-loop per
  // client, and returns one outcome per operation in order.
  virtual std::vector<client::Outcome> submit(const std::vector<Op>& ops,
                                              const std::vector<std::string>& clients) = 0;
};

// run issues cfg.ops operations through sub and measures what came back. The
// operations are generated up front, so the generator's determinism is not
// disturbed by how the clients interleave.
Result run(Config cfg, Submitter& sub);

}  // namespace bench
