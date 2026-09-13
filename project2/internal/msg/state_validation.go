package msg

import "fmt"

// Validate requires the canonical, one-to-one representation of the datastore
// and last-reply table. In particular, missing balances must never inherit the
// receiver's old value or the encoder's implicit zero.
func (s *State) Validate() error {
	if s == nil {
		return fmt.Errorf("missing state")
	}
	if len(s.Clients) != len(s.Balances) {
		return fmt.Errorf("%d account keys but %d balances", len(s.Clients), len(s.Balances))
	}
	for i, client := range s.Clients {
		if client == "" || (i > 0 && s.Clients[i-1] >= client) {
			return fmt.Errorf("account keys must be nonempty, unique and sorted")
		}
	}
	for i, reply := range s.Replies {
		if reply.Client == "" || (i > 0 && s.Replies[i-1].Client >= reply.Client) {
			return fmt.Errorf("reply clients must be nonempty, unique and sorted")
		}
	}
	return nil
}
