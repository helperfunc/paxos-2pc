// A better item-to-cluster mapping computed from a transaction history.
//
// The history is modelled as a hypergraph: every data item touched by a
// transaction is a vertex, and every transaction is a hyperedge over the items
// it accesses.  A hyperedge is "cut" when its vertices do not all live in the
// same cluster, which is exactly the condition that forces the expensive
// two-phase commit path.  The partitioner therefore minimises the number of
// cut hyperedges subject to a balance constraint on the shard sizes, using
// Fiduccia-Mattheyses style passes of greedy single-vertex moves: in each pass
// every vertex is considered in turn and moved to the cluster that removes the
// most cut edges, provided the destination shard stays within the tolerance.
// Passes repeat until no move improves the cut.
#pragma once

#include <map>
#include <vector>

namespace reshard {

struct Hypergraph {
    std::vector<std::vector<int>> edges; // each edge lists the item ids it touches
    std::map<int, int> part;             // current cluster (1-based) of every touched item
    int k = 3;                           // number of clusters
    double tol = 0.1;                    // allowed overshoot of the average shard size
    int passes = 8;                      // refinement passes
    std::vector<int> weights;            // optional per-edge weight, defaults to 1

    // sizes is the number of data items each cluster currently holds,
    // including the items no transaction touched.  The balance constraint is
    // applied to these full shard sizes: relocating a handful of hot records
    // must not be blocked just because the touched vertices happen to be
    // concentrated in one shard.  When it is empty the constraint falls back
    // to the number of touched vertices per cluster.
    std::vector<int> sizes;
};

struct Move {
    int item = 0;
    int from = 0;
    int to = 0;
};

// build turns a list of transactions into a hypergraph.  Single-item
// transactions (read-only requests) carry no locality information between
// clusters and are dropped.
Hypergraph build(const std::vector<std::vector<int>>& txns, const std::map<int, int>& part, int k);

// partition refines the current mapping and returns the new assignment for
// every touched item.
std::map<int, int> partition(const Hypergraph& h);

// cut reports the number of cut hyperedges under the given assignment.
int cut(const Hypergraph& h, const std::map<int, int>& part);

// diff lists the relocations between two assignments, sorted by item id.
std::vector<Move> diff(const std::map<int, int>& old_part, const std::map<int, int>& new_part);

} // namespace reshard
