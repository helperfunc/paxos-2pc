package driver

import (
	"fmt"
	"strconv"
	"strings"
)

// ParseBenchArgs turns the prompt's "bench ops=500 skew=0.8" arguments into
// BenchOptions. Anything left out keeps its default.
func ParseBenchArgs(args []string) (BenchOptions, error) {
	var o BenchOptions
	for _, a := range args {
		kv := strings.SplitN(a, "=", 2)
		if len(kv) != 2 {
			return o, fmt.Errorf("expected key=value, got %q", a)
		}
		key, val := strings.ToLower(strings.TrimSpace(kv[0])), strings.TrimSpace(kv[1])
		num := func() (int, error) { return strconv.Atoi(val) }
		var err error
		switch key {
		case "ops":
			o.Ops, err = num()
		case "accounts":
			o.Accounts, err = num()
		case "hot":
			o.Hot, err = num()
		case "initial":
			o.Initial, err = num()
		case "concurrency", "conc":
			o.Concurrency, err = num()
		case "seed":
			var v int
			v, err = num()
			o.Seed = int64(v)
		case "skew":
			o.Skew, err = strconv.ParseFloat(val, 64)
		default:
			return o, fmt.Errorf("unknown key %q", key)
		}
		if err != nil {
			return o, fmt.Errorf("%s: %v", key, err)
		}
	}
	return o, nil
}
