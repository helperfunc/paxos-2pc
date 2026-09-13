package main

import (
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestResumeRejectsExplicitNonpositiveGeometryBeforeOpeningFiles(t *testing.T) {
	for _, command := range []string{"node", "run"} {
		for _, option := range []string{"clusters", "per-cluster", "items"} {
			for _, value := range []string{"0", "-1"} {
				t.Run(command+"_"+option+"_"+value, func(t *testing.T) {
					path := filepath.Join(t.TempDir(), "unopened-data")
					args := []string{"--resume", "--data", path, "--" + option, value}
					var err error
					if command == "node" {
						args = append(args, "--id", "n1", "--listen", "127.0.0.1:0")
						err = runNode(args)
					} else {
						err = runDriver(args)
					}
					if err == nil || !strings.Contains(err.Error(), "must be positive") {
						t.Fatalf("explicit invalid geometry was treated as omitted: %v", err)
					}
					if _, statErr := os.Stat(path); !os.IsNotExist(statErr) {
						t.Fatalf("parser rejection touched database directory: %v", statErr)
					}
				})
			}
		}
	}
}

func TestResumeGeometryGuardPreservesOmittedAndFreshDefaults(t *testing.T) {
	for _, args := range [][]string{nil, {"--items", "30", "--clusters", "3", "--per-cluster", "3"}} {
		fs := flag.NewFlagSet("resume", flag.ContinueOnError)
		fs.Int("items", 0, "")
		fs.Int("clusters", 0, "")
		fs.Int("per-cluster", 0, "")
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		if err := validateResumeGeometry(fs, true); err != nil {
			t.Fatal(err)
		}
		if err := fs.Parse([]string{"--items", "0"}); err != nil {
			t.Fatal(err)
		}
		if err := validateResumeGeometry(fs, false); err != nil {
			t.Fatal("fresh-mode defaults changed", err)
		}
	}
}
