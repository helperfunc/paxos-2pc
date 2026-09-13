package driver

import (
	"io"
	"time"

	"shardbank/internal/client"
	"shardbank/internal/msg"
	"shardbank/internal/node"
	"shardbank/internal/transport"
)

// InProc is a whole deployment running inside one process on the in-memory
// transport.  Real runs use one operating-system process per replica; this
// variant exists so the test suite can drive the same code deterministically
// and without binding TCP ports.
type InProc struct {
	Net    *transport.Net
	Nodes  []*node.Node
	Client *client.Client
	Driver *Driver

	trs []transport.Transport
}

// InProcOptions configure an in-process deployment.
type InProcOptions struct {
	Clusters    int
	PerCluster  int
	Items       int
	Dir         string
	Out         io.Writer
	Window      int
	Serial      bool
	Verbose     bool
	Timers      node.Timers
	Retries     int
	Timeout     time.Duration
	RetryLocked int

	// AdminWait bounds an administrative round trip.  It is worth raising well
	// above the client's default in tests: a flush reseeds every replica's
	// bbolt database, so the first flush of a deployment performs nine
	// parallel database resets, which on a busy machine can take longer than a
	// protocol step and has nothing to do with what the test is measuring.
	AdminWait time.Duration

	// Consistency is the default level for commands that name none.  Empty
	// means msg.Unspecified: the behaviour the specification asks for.
	Consistency string

	// Summary is the driver's --summary: a shorter report in auto mode.
	Summary bool
}

// NewInProc builds and starts a deployment.  Close must be called by the
// caller.
func NewInProc(o InProcOptions) (*InProc, error) {
	if o.Clusters == 0 {
		o.Clusters = 3
	}
	if o.PerCluster == 0 {
		o.PerCluster = 3
	}
	if o.Items == 0 {
		o.Items = 9000
	}
	if o.Timers.Tick == 0 {
		o.Timers = node.DefaultTimers()
	}
	cfg := msg.Config{Clusters: o.Clusters, PerCluster: o.PerCluster, Items: o.Items, Start: 10}
	p := &InProc{Net: transport.NewNet()}
	total := o.Clusters * o.PerCluster
	for i := 1; i <= total; i++ {
		id := msg.NodeID(i)
		n, err := node.New(node.Options{
			ID: id, Dir: o.Dir, Verbose: o.Verbose, Timers: o.Timers, Config: cfg,
		})
		if err != nil {
			p.Close()
			return nil, err
		}
		tr, err := transport.NewMem(p.Net, id, n.Handle)
		if err != nil {
			p.Close()
			return nil, err
		}
		n.SetTransport(tr)
		n.Start()
		p.Nodes = append(p.Nodes, n)
		p.trs = append(p.trs, tr)
	}
	cl := client.New(client.Options{
		Config: cfg, Retries: o.Retries, Timeout: o.Timeout,
		RetryLocked: o.RetryLocked, AdminWait: o.AdminWait,
	})
	tr, err := transport.NewMem(p.Net, client.Endpoint, cl.Handle)
	if err != nil {
		p.Close()
		return nil, err
	}
	cl.SetTransport(tr)
	p.Client = cl
	p.trs = append(p.trs, tr)
	p.Driver = New(Options{Client: cl, Out: o.Out, Window: o.Window,
		Serial: o.Serial, Verbose: o.Verbose, Consistency: o.Consistency,
		Summary: o.Summary})
	return p, nil
}

// Close stops every replica and releases the transports.
func (p *InProc) Close() {
	for _, t := range p.trs {
		_ = t.Close()
	}
	for _, n := range p.Nodes {
		_ = n.Close()
	}
	p.trs = nil
	p.Nodes = nil
}

// Balance reads one item straight out of a replica's database, bypassing the
// protocol.  Tests use it to assert on replica state.
func (p *InProc) Balance(nodeID string, item int) (int64, bool) {
	m, err := p.Client.Admin(nodeID, &msg.Message{Kind: msg.AdminPrintBalance, Items: []int{item}})
	if err != nil {
		return 0, false
	}
	return m.Balance, m.OK
}

// Locks lists the items a replica currently holds a lock on.
func (p *InProc) Locks(nodeID string) []int {
	m, err := p.Client.Admin(nodeID, &msg.Message{Kind: msg.AdminStatus})
	if err != nil {
		return nil
	}
	return m.Items
}
