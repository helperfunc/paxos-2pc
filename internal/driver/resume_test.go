package driver

import (
	"reflect"
	"strings"
	"testing"

	"shardbank/internal/msg"
)

func TestResumeInspectsSavedStateWithoutResetOrReplay(t *testing.T) {
	for _, failure := range []string{"", "epoch", "mapping", "storage", "missing_config"} {
		t.Run("failure_"+failure, func(t *testing.T) {
			d, network := moveFixture()
			out := &strings.Builder{}
			d.out = out
			cfg := d.cfg
			cfg.Epoch = 8
			cfg.Overrides = map[int]int{1: 2}
			cfg.Live = map[string]bool{"n1": true}
			writes := 0
			network.fault = func(to string, request, reply *msg.Message) {
				if request.Kind == msg.AdminFlush || request.Kind == msg.AdminImport || request.Kind == msg.AdminDelete || request.Kind == msg.AdminSetMapping || request.Kind == msg.Request {
					writes++
				}
				if request.Kind != msg.AdminStatus {
					return
				}
				reply.Config, reply.Epoch = cfg, cfg.Epoch
				reply.Cluster = msg.ClusterOfNode(msg.NodeIndex(to), cfg.PerCluster)
				reply.OK = (msg.NodeIndex(to)-1)%cfg.PerCluster == 0
				if to == "n9" {
					switch failure {
					case "epoch":
						reply.Config.Epoch++
					case "mapping":
						reply.Config.Overrides = map[int]int{1: 3}
					case "storage":
						reply.Status, reply.Text = "storage_error", "injected error"
					case "missing_config":
						reply.Config = msg.Config{}
					}
				}
			}
			err := d.Resume(false, strings.NewReader("next\nbench --n 10\nquit\n"))
			if (err != nil) != (failure != "") {
				t.Fatalf("resume result: %v", err)
			}
			if writes != 0 {
				t.Fatal("resume performed a reset, migration or implicit request")
			}
			if failure == "" {
				clientCfg := d.cl.Config()
				if d.epoch != cfg.Epoch || !reflect.DeepEqual(d.cfg, cfg) || clientCfg.Epoch != cfg.Epoch || clientCfg.ClusterOf(1) != 2 || clientCfg.Live != nil {
					t.Fatal("driver failed to adopt saved epoch/mapping or inherited a client live filter")
				}
				if !strings.Contains(out.String(), "does not run CSV sets or benchmarks") {
					t.Fatal("unsupported continuation command was silently accepted")
				}
			}
		})
	}
}
