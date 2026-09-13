package driver

import (
	"fmt"
	"sort"
	"time"

	"shardbank/internal/msg"
	"shardbank/internal/reshard"
)

// Move performs an offline relocation. Every replica must be active, caught
// up and idle before copying. Sources are retained until every destination
// verifies its copy and every node acknowledges the new mapping.
func (d *Driver) Move(moves []reshard.Move) error {
	if len(moves) == 0 {
		return nil
	}
	cfg := d.cl.Config()
	bySrc, byDst := map[int][]int{}, map[int][]int{}
	old, next := map[int]int{}, map[int]int{}
	for _, move := range moves {
		if move.Item < 1 || move.Item > cfg.Items || move.From < 1 || move.From > cfg.Clusters ||
			move.To < 1 || move.To > cfg.Clusters || move.From == move.To || cfg.ClusterOf(move.Item) != move.From {
			return fmt.Errorf("driver: invalid relocation %+v", move)
		}
		if _, exists := next[move.Item]; exists {
			return fmt.Errorf("driver: duplicate relocation for item %d", move.Item)
		}
		bySrc[move.From] = append(bySrc[move.From], move.Item)
		byDst[move.To] = append(byDst[move.To], move.Item)
		old[move.Item], next[move.Item] = move.From, move.To
	}
	for _, groups := range []map[int][]int{bySrc, byDst} {
		for _, items := range groups {
			sort.Ints(items)
		}
	}
	initial, err := d.moveReady(cfg)
	if err != nil {
		return err
	}
	values := map[int]int64{}
	for src, items := range bySrc {
		for _, node := range msg.NodesOf(src, cfg.PerCluster) {
			got, err := d.moveExport(node, items)
			if err != nil {
				return err
			}
			if len(got) != len(items) {
				return fmt.Errorf("driver: %s did not export every requested source item", node)
			}
			for _, item := range items {
				value, exists := got[item]
				if !exists {
					return fmt.Errorf("driver: %s did not export source item %d", node, item)
				}
				if prior, seen := values[item]; seen && prior != value {
					return fmt.Errorf("driver: source replicas disagree on item %d", item)
				}
				values[item] = value
			}
		}
	}
	// Staged records must be new. This makes cleanup safe if any import fails.
	for to, items := range byDst {
		for _, node := range msg.NodesOf(to, cfg.PerCluster) {
			got, err := d.moveExport(node, items)
			if err != nil {
				return err
			}
			if len(got) != 0 {
				return fmt.Errorf("driver: destination %s already holds a moved item", node)
			}
		}
	}
	cleanup := func(cause error) error {
		for to, items := range byDst {
			if err := d.moveAdmin(msg.NodesOf(to, cfg.PerCluster), &msg.Message{Kind: msg.AdminDelete, Items: items}); err != nil {
				return fmt.Errorf("%w; staged-copy cleanup incomplete (%v); source records retained", cause, err)
			}
		}
		return cause
	}
	for to, items := range byDst {
		vals := make([]int64, len(items))
		for i, item := range items {
			vals[i] = values[item]
		}
		nodes := msg.NodesOf(to, cfg.PerCluster)
		if err := d.moveAdmin(nodes, &msg.Message{Kind: msg.AdminImport, Items: items, Values: vals}); err != nil {
			return cleanup(err)
		}
		for _, node := range nodes {
			got, err := d.moveExport(node, items)
			if err != nil {
				return cleanup(err)
			}
			if len(got) != len(items) {
				return cleanup(fmt.Errorf("driver: incomplete import on %s", node))
			}
			for _, item := range items {
				if value, exists := got[item]; !exists || value != values[item] {
					return cleanup(fmt.Errorf("driver: import verification failed for item %d on %s", item, node))
				}
			}
		}
	}
	// Detect work admitted during copying; callers must keep the system offline.
	final, err := d.moveReady(cfg)
	if err != nil {
		return cleanup(err)
	}
	for node, seq := range initial {
		if final[node] != seq {
			return cleanup(fmt.Errorf("driver: %s executed work during relocation", node))
		}
	}
	if err := d.moveAdmin(d.nodes(), &msg.Message{Kind: msg.AdminSetMapping, Config: msg.Config{Overrides: next}}); err != nil {
		if rollback := d.moveAdmin(d.nodes(), &msg.Message{Kind: msg.AdminSetMapping, Config: msg.Config{Overrides: old}}); rollback != nil {
			return fmt.Errorf("%w; mapping rollback incomplete (%v); both source and destination records retained", err, rollback)
		}
		return cleanup(fmt.Errorf("%w; original mapping restored", err))
	}
	d.cl.AddOverrides(next)
	d.cfg = d.cl.Config()
	for src, items := range bySrc {
		if err := d.moveAdmin(msg.NodesOf(src, cfg.PerCluster), &msg.Message{Kind: msg.AdminDelete, Items: items}); err != nil {
			return fmt.Errorf("%w; new mapping active and verified destination records retained; source cleanup incomplete", err)
		}
	}
	return nil
}

func (d *Driver) moveReady(cfg msg.Config) (map[string]int, error) {
	deadline := time.Now().Add(3 * time.Second)
	for {
		seqs, err, retry := d.moveReadyOnce(cfg)
		if err == nil || !retry || time.Now().After(deadline) {
			return seqs, err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (d *Driver) moveReadyOnce(cfg msg.Config) (map[string]int, error, bool) {
	nodes := d.nodes()
	replies := d.cl.AdminAll(nodes, func(string) *msg.Message { return &msg.Message{Kind: msg.AdminStatus} })
	seqs, clusterSeq := map[string]int{}, map[int]int{}
	for _, node := range nodes {
		r, exists := replies[node]
		if !exists || r.Status == "failed" || r.Status == "storage_error" {
			return nil, fmt.Errorf("driver: relocation requires every replica active (%s is unavailable or failed)", node), false
		}
		if r.Status != "ready" || r.Seq != r.CommitUpto || len(r.Items) != 0 {
			return nil, fmt.Errorf("driver: relocation requires every replica caught up and idle (%s is busy: %s)", node, r.Text), true
		}
		cluster := msg.ClusterOfNode(msg.NodeIndex(node), cfg.PerCluster)
		if seq, seen := clusterSeq[cluster]; seen && seq != r.Seq {
			return nil, fmt.Errorf("driver: replicas of c%d have not caught up", cluster), true
		}
		clusterSeq[cluster], seqs[node] = r.Seq, r.Seq
	}
	return seqs, nil, false
}

func (d *Driver) moveExport(node string, items []int) (map[int]int64, error) {
	r, err := d.cl.Admin(node, &msg.Message{Kind: msg.AdminExport, Items: items})
	if err != nil || !r.OK {
		return nil, fmt.Errorf("driver: export from %s failed: %v", node, err)
	}
	if len(r.Items) != len(r.Values) {
		return nil, fmt.Errorf("driver: malformed export from %s", node)
	}
	wanted := map[int]bool{}
	for _, item := range items {
		wanted[item] = true
	}
	values := map[int]int64{}
	for i, item := range r.Items {
		if _, duplicate := values[item]; duplicate || !wanted[item] {
			return nil, fmt.Errorf("driver: unexpected or duplicate export item from %s", node)
		}
		values[item] = r.Values[i]
	}
	return values, nil
}

func (d *Driver) moveAdmin(nodes []string, request *msg.Message) error {
	replies := d.cl.AdminAll(nodes, func(string) *msg.Message {
		copy := *request
		return &copy
	})
	for _, node := range nodes {
		if r, exists := replies[node]; !exists || !r.OK {
			return fmt.Errorf("driver: relocation command %s was not acknowledged by %s", request.Kind, node)
		}
	}
	return nil
}
