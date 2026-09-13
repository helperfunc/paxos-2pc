package driver

import (
	"bufio"
	"fmt"
	"io"
	"reflect"
	"strconv"
	"strings"
	"time"

	"shardbank/internal/msg"
)

// Resume restores only the driver's view of the live deployment. It neither
// resets nodes nor resubmits a CSV whose previous execution position is unknown.
func (d *Driver) Resume(auto bool, in io.Reader) error {
	replies := d.cl.AdminAll(d.nodes(), func(string) *msg.Message { return &msg.Message{Kind: msg.AdminStatus} })
	var cfg msg.Config
	for i, id := range d.nodes() {
		r, ok := replies[id]
		if !ok || r.Status == "storage_error" {
			return fmt.Errorf("resume: %s did not provide valid saved status", id)
		}
		if i == 0 {
			cfg = r.Config
		} else if !reflect.DeepEqual(cfg, r.Config) {
			return fmt.Errorf("resume: saved configuration/epoch/mapping differs on %s", id)
		}
	}
	if cfg.Clusters <= 0 || cfg.PerCluster <= 0 || cfg.Items <= 0 {
		return fmt.Errorf("resume: saved configuration is missing")
	}
	d.cfg, d.epoch = cfg, cfg.Epoch
	clientCfg := cfg
	clientCfg.Live = nil
	d.cl.SetConfig(clientCfg)
	d.printf("resumed epoch %d; no FLUSH or CSV replay; explicit transfer/read commands create new requests\n", cfg.Epoch)
	deadline := time.Now().Add(5 * time.Second)
	for {
		r := d.cl.AdminAll(d.nodes(), func(string) *msg.Message { return &msg.Message{Kind: msg.AdminStatus} })
		leaders := map[int]bool{}
		idle := len(r) == len(d.nodes())
		for id, m := range r {
			if m.Status == "storage_error" {
				return fmt.Errorf("resume: %s storage error: %s", id, m.Text)
			}
			if m.OK {
				leaders[m.Cluster] = true
			}
			if m.Status != "ready" && m.Status != "failed" {
				idle = false
			}
		}
		if len(leaders) == cfg.Clusters && idle {
			break
		}
		if time.Now().After(deadline) {
			d.printf("recovery remains pending; inspect locks and status before new transfers\n")
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	d.Status()
	d.PrintDB()
	if auto {
		return nil
	}
	d.printf("resume commands: transfer S R AMOUNT, read S, printbalance ID, printdb, printview, status, verify, fail NODE, recover NODE, quit\n")
	sc := bufio.NewScanner(in)
	for {
		d.printf("[resumed] > ")
		if !sc.Scan() {
			return sc.Err()
		}
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		op := strings.ToLower(f[0])
		switch op {
		case "quit", "exit", "q":
			return nil
		case "status":
			d.Status()
		case "printdb", "db":
			d.PrintDB()
		case "printview", "view":
			d.PrintView()
		case "verify":
			if d.Verify() {
				d.printf("invariant: total balance preserved\n")
			}
		case "read", "printbalance", "balance":
			if len(f) != 2 {
				d.printf("usage: %s ITEM\n", f[0])
				continue
			}
			id, err := strconv.Atoi(f[1])
			if err != nil || id < 1 || id > cfg.Items {
				d.printf("invalid item\n")
				continue
			}
			if op == "read" {
				r := d.cl.SubmitAt(id, 0, 0, true, d.lvl)
				d.printf("%s -> %s balance=%d\n", r.Txn.ID, r.Status, r.Balance)
			} else {
				d.PrintBalance(id)
			}
		case "transfer":
			if len(f) != 4 {
				d.printf("usage: transfer SENDER RECEIVER AMOUNT\n")
				continue
			}
			s, e1 := strconv.Atoi(f[1])
			r, e2 := strconv.Atoi(f[2])
			amount, e3 := strconv.ParseInt(f[3], 10, 64)
			if e1 != nil || e2 != nil || e3 != nil || s < 1 || s > cfg.Items || r < 1 || r > cfg.Items || amount <= 0 {
				d.printf("invalid transfer\n")
				continue
			}
			res := d.cl.SubmitAt(s, r, amount, false, d.lvl)
			d.printf("%s -> %s\n", res.Txn.ID, res.Status)
		case "fail", "recover":
			if len(f) != 2 {
				d.printf("usage: %s NODE\n", f[0])
				continue
			}
			kind := msg.AdminFail
			if op == "recover" {
				kind = msg.AdminRecover
			}
			r, err := d.cl.Admin(f[1], &msg.Message{Kind: kind})
			if err != nil {
				d.printf("error: %v\n", err)
			} else if !r.OK {
				d.printf("error: %s\n", r.Text)
			} else {
				d.printf("%s: %s\n", f[1], r.Text)
			}
		default:
			d.printf("resume mode does not run CSV sets or benchmarks; use explicit transfer/read or diagnostics\n")
		}
	}
}
