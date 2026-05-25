package main

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// ── Limits ──
const (
	MaxTunnels        = 1000
	MaxPendingPerTun  = 10000
	MaxProxiesPerTun  = 500
)

type ProxyResponse struct {
	Status  int
	Headers map[string]string
	Body    []byte
}

type PendingReq struct {
	Ch    chan *ProxyResponse
	Timer *time.Timer
}

type Tunnel struct {
	Conn        *websocket.Conn
	WriteMu     sync.Mutex
	Subdomain   string
	ConnectedAt time.Time
	ReqCount    atomic.Int64
	BytesIn     atomic.Int64
	BytesOut    atomic.Int64
	LastActive  atomic.Int64 // UnixMilli of last received message
	PendingMu   sync.Mutex
	Pending     map[string]*PendingReq
	PendingN    atomic.Int32 // lock-free count for List()
	Done        chan struct{} // closed when tunnel disconnects; stops ping goroutine
}

func (t *Tunnel) Send(data []byte) error {
	t.WriteMu.Lock()
	defer t.WriteMu.Unlock()
	return t.Conn.WriteMessage(websocket.BinaryMessage, data)
}

func (t *Tunnel) SendPing() error {
	t.WriteMu.Lock()
	defer t.WriteMu.Unlock()
	return t.Conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
}

func (t *Tunnel) SetPending(id string, ch chan *ProxyResponse, timer *time.Timer) bool {
	t.PendingMu.Lock()
	defer t.PendingMu.Unlock()
	if len(t.Pending) >= MaxPendingPerTun {
		return false
	}
	t.Pending[id] = &PendingReq{Ch: ch, Timer: timer}
	t.PendingN.Add(1)
	return true
}

func (t *Tunnel) RemovePending(id string) {
	t.PendingMu.Lock()
	if pr, ok := t.Pending[id]; ok {
		pr.Timer.Stop()
		delete(t.Pending, id)
		t.PendingN.Add(-1)
	}
	t.PendingMu.Unlock()
}

func (t *Tunnel) ResolvePending(id string, resp *ProxyResponse) {
	t.PendingMu.Lock()
	pr, ok := t.Pending[id]
	if ok {
		delete(t.Pending, id)
		t.PendingN.Add(-1)
	}
	t.PendingMu.Unlock()
	if ok {
		pr.Timer.Stop()
		select {
		case pr.Ch <- resp:
		default:
		}
	}
}

type ProxyConn struct {
	Conn    *websocket.Conn
	WriteMu sync.Mutex
	TunSub  string
	ID      string
}

func (p *ProxyConn) Send(msgType int, data []byte) error {
	p.WriteMu.Lock()
	defer p.WriteMu.Unlock()
	return p.Conn.WriteMessage(msgType, data)
}

type Store struct {
	mu       sync.RWMutex
	tunnels  map[string]*Tunnel
	proxyMu  sync.RWMutex
	proxies  map[string]*ProxyConn
	proxySet map[string]map[string]bool // subdomain -> set of proxyIDs
	reserved map[string]bool
}

func NewStore() *Store {
	res := map[string]bool{
		"www": true, "api": true, "mail": true, "ftp": true, "admin": true,
		"tunnel": true, "claw": true, "ns1": true, "ns2": true, "mx": true,
		"smtp": true, "imap": true, "pop": true, "autoconfig": true,
		"ai": true, "copybot": true, "drop": true, "duet": true, "finite": true,
		"honest": true, "mediatools": true, "monitor": true, "og": true, "pings": true,
		"place": true, "polymarket": true, "pricefeed": true, "promptlang": true,
		"pulse": true, "questdb": true, "rebrand": true, "receipt": true, "rightnow": true,
		"roast": true, "sakura": true, "shot": true, "snip": true, "streamark": true,
		"sz": true, "tick": true, "unfiltered": true, "valentine": true, "vigil": true,
		"void": true, "vpn": true, "yourinfo-test": true, "deploy": true, "redis": true,
		"audiosplit": true,
	}
	return &Store{
		tunnels:  make(map[string]*Tunnel),
		proxies:  make(map[string]*ProxyConn),
		proxySet: make(map[string]map[string]bool),
		reserved: res,
	}
}

func (s *Store) IsReserved(sub string) bool {
	return s.reserved[sub]
}

func (s *Store) Register(sub string, conn *websocket.Conn) (*Tunnel, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tunnels[sub]; exists {
		return nil, errInUse
	}
	if len(s.tunnels) >= MaxTunnels {
		return nil, errMaxTunnels
	}
	t := &Tunnel{
		Conn:        conn,
		Subdomain:   sub,
		ConnectedAt: time.Now(),
		Pending:     make(map[string]*PendingReq),
		Done:        make(chan struct{}),
	}
	s.tunnels[sub] = t
	return t, nil
}

// Unregister removes a tunnel and cleans up all associated resources.
// Lock ordering: mu -> PendingMu -> proxyMu (always in this order).
func (s *Store) Unregister(sub string) {
	s.mu.Lock()
	t, ok := s.tunnels[sub]
	if !ok {
		s.mu.Unlock()
		return
	}
	delete(s.tunnels, sub)
	s.mu.Unlock()

	// Signal ping goroutine to stop
	close(t.Done)

	// Reject all pending HTTP requests
	t.PendingMu.Lock()
	for id, pr := range t.Pending {
		pr.Timer.Stop()
		select {
		case pr.Ch <- &ProxyResponse{Status: 502, Body: []byte("Tunnel disconnected")}:
		default:
		}
		delete(t.Pending, id)
	}
	t.PendingMu.Unlock()

	// Close all proxied WebSockets for this tunnel
	s.proxyMu.Lock()
	ids := s.proxySet[sub]
	delete(s.proxySet, sub)
	for id := range ids {
		if pc := s.proxies[id]; pc != nil {
			pc.Conn.Close()
		}
		delete(s.proxies, id)
	}
	s.proxyMu.Unlock()

	t.Conn.Close()
}

func (s *Store) Get(sub string) *Tunnel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.tunnels[sub]
}

type TunnelInfo struct {
	Subdomain   string
	ConnectedAt time.Time
	ReqCount    int64
	BytesIn     int64
	BytesOut    int64
	Pending     int32
}

func (s *Store) List() []TunnelInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]TunnelInfo, 0, len(s.tunnels))
	for _, t := range s.tunnels {
		out = append(out, TunnelInfo{
			Subdomain:   t.Subdomain,
			ConnectedAt: t.ConnectedAt,
			ReqCount:    t.ReqCount.Load(),
			BytesIn:     t.BytesIn.Load(),
			BytesOut:    t.BytesOut.Load(),
			Pending:     t.PendingN.Load(), // lock-free read
		})
	}
	return out
}

func (s *Store) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tunnels)
}

func (s *Store) RegisterProxy(sub, id string, conn *websocket.Conn) bool {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	if len(s.proxySet[sub]) >= MaxProxiesPerTun {
		return false
	}
	s.proxies[id] = &ProxyConn{Conn: conn, TunSub: sub, ID: id}
	if s.proxySet[sub] == nil {
		s.proxySet[sub] = make(map[string]bool)
	}
	s.proxySet[sub][id] = true
	return true
}

func (s *Store) GetProxy(id string) *ProxyConn {
	s.proxyMu.RLock()
	defer s.proxyMu.RUnlock()
	return s.proxies[id]
}

func (s *Store) UnregisterProxy(sub, id string) {
	s.proxyMu.Lock()
	defer s.proxyMu.Unlock()
	delete(s.proxies, id)
	if m := s.proxySet[sub]; m != nil {
		delete(m, id)
		if len(m) == 0 {
			delete(s.proxySet, sub)
		}
	}
}

func (s *Store) CloseAll() {
	s.mu.Lock()
	for sub, t := range s.tunnels {
		close(t.Done)
		t.Conn.Close()
		delete(s.tunnels, sub)
	}
	s.mu.Unlock()
}
