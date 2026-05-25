package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"htunnel/protocol"

	"github.com/gorilla/websocket"
)

var (
	errInUse      = errors.New("subdomain in use")
	errMaxTunnels = errors.New("server at maximum tunnel capacity")
	subdomainRe   = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
	upgrader      = websocket.Upgrader{
		ReadBufferSize:  64 * 1024,
		WriteBufferSize: 64 * 1024,
		CheckOrigin:     func(r *http.Request) bool { return true },
	}
)

// Pool for reading request bodies — avoids repeated large allocations
var bodyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 32*1024)
		return &b
	},
}

type Config struct {
	Port       int
	BaseDomain string
	Secret     string
	ReqTimeout time.Duration
	MaxBody    int64
}

type Server struct {
	cfg   Config
	store *Store
}

func main() {
	loadEnv(".env")

	cfg := Config{
		Port:       envInt("PORT", 7777),
		BaseDomain: envStr("BASE_DOMAIN", "hsingh.app"),
		Secret:     envStr("TUNNEL_SECRET", ""),
		ReqTimeout: time.Duration(envInt("REQUEST_TIMEOUT", 30000)) * time.Millisecond,
		MaxBody:    int64(envInt("MAX_BODY_SIZE", 100*1024*1024)),
	}

	store := NewStore()
	srv := &Server{cfg: cfg, store: store}

	httpSrv := &http.Server{
		Addr:              ":" + strconv.Itoa(cfg.Port),
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20, // 1MB max headers
	}

	// Stats logger
	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			if n := store.Count(); n > 0 {
				log.Printf("[stats] %d tunnel(s) active", n)
			}
		}
	}()

	go func() {
		auth := "disabled (open)"
		if cfg.Secret != "" {
			auth = "enabled"
		}
		fmt.Printf(`
  ┌──────────────────────────────────────────┐
  │            htunnel server (Go)           │
  ├──────────────────────────────────────────┤
  │  Port:     %-29s │
  │  Domain:   *.%-27s │
  │  Auth:     %-29s │
  │  Max body: %-29s │
  │  Timeout:  %-29s │
  │  Limits:   %-29s │
  └──────────────────────────────────────────┘
`, strconv.Itoa(cfg.Port), cfg.BaseDomain, auth,
			fmt.Sprintf("%d MB", cfg.MaxBody/1048576),
			cfg.ReqTimeout.String(),
			fmt.Sprintf("%d tun / %d req / %d ws", MaxTunnels, MaxPendingPerTun, MaxProxiesPerTun))

		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	log.Println("Shutting down...")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpSrv.Shutdown(shutCtx)
	store.CloseAll()
}

// ── HTTP Router ──

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	sub := s.extractSubdomain(r.Host)

	if r.URL.Path == "/_tunnel/ws" {
		s.handleTunnelWs(w, r)
		return
	}

	if sub == "" || sub == "tunnel" {
		s.handleDashboard(w, r)
		return
	}

	tunnel := s.store.Get(sub)
	if tunnel == nil {
		writeHTML(w, 404, notFoundHTML(sub, s.cfg.BaseDomain))
		return
	}

	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		s.handleProxyWs(w, r, tunnel, sub)
		return
	}

	s.handleHTTPProxy(w, r, tunnel)
}

func (s *Server) extractSubdomain(host string) string {
	h, _, _ := strings.Cut(host, ":")
	suffix := "." + s.cfg.BaseDomain
	if !strings.HasSuffix(h, suffix) {
		return ""
	}
	sub := strings.ToLower(h[:len(h)-len(suffix)])
	if sub == "" || strings.Contains(sub, ".") {
		return ""
	}
	return sub
}

// ── Dashboard ──

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	// Serve install script and binaries from dashboard domain
	if r.URL.Path == "/install.sh" {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		http.ServeFile(w, r, "install.sh")
		return
	}
	if strings.HasPrefix(r.URL.Path, "/dl/") {
		name := strings.TrimPrefix(r.URL.Path, "/dl/")
		// Only serve known binary names
		allowed := map[string]bool{
			"htunnel-linux-amd64": true, "htunnel-linux-arm64": true,
			"htunnel-darwin-amd64": true, "htunnel-darwin-arm64": true,
			"htunnel-windows-amd64.exe": true,
		}
		if !allowed[name] {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", "attachment; filename="+name)
		http.ServeFile(w, r, "bin/"+name)
		return
	}

	switch r.URL.Path {
	case "/api/tunnels":
		list := s.store.List()
		type entry struct {
			Subdomain   string `json:"subdomain"`
			URL         string `json:"url"`
			ConnectedAt string `json:"connectedAt"`
			ReqCount    int64  `json:"requestCount"`
			BytesIn     int64  `json:"bytesIn"`
			BytesOut    int64  `json:"bytesOut"`
			Pending     int32  `json:"pending"`
		}
		out := make([]entry, len(list))
		for i, t := range list {
			out[i] = entry{
				Subdomain:   t.Subdomain,
				URL:         fmt.Sprintf("https://%s.%s", t.Subdomain, s.cfg.BaseDomain),
				ConnectedAt: t.ConnectedAt.Format(time.RFC3339),
				ReqCount:    t.ReqCount,
				BytesIn:     t.BytesIn,
				BytesOut:    t.BytesOut,
				Pending:     t.Pending,
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"tunnels": out, "count": len(out)})

	case "/health":
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"ok": true, "tunnels": s.store.Count()})

	default:
		writeHTML(w, 200, dashboardHTML(s.store.List(), s.cfg.BaseDomain))
	}
}

// ── Tunnel Client WebSocket ──

func (s *Server) handleTunnelWs(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[tunnel] upgrade error: %v", err)
		return
	}

	conn.SetReadLimit(s.cfg.MaxBody + 2*1024*1024)

	// Read auth message with deadline
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, msg, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		return
	}
	conn.SetReadDeadline(time.Time{})

	hdr, _, err := protocol.Decode(msg)
	if err != nil || hdr.Type != protocol.TypeAuth {
		conn.Close()
		return
	}

	// Verify token
	if s.cfg.Secret != "" && hdr.Token != s.cfg.Secret {
		conn.WriteMessage(websocket.BinaryMessage,
			protocol.MustEncode(&protocol.Header{Type: protocol.TypeAuthErr, Message: "Invalid auth token"}, nil))
		conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(4001, "Invalid token"), time.Now().Add(time.Second))
		conn.Close()
		return
	}

	sub := strings.ToLower(hdr.Subdomain)
	if !subdomainRe.MatchString(sub) {
		sendAuthErr(conn, "Invalid subdomain format")
		return
	}
	if s.store.IsReserved(sub) {
		sendAuthErr(conn, "Subdomain '"+sub+"' is reserved")
		return
	}

	tunnel, err := s.store.Register(sub, conn)
	if err != nil {
		sendAuthErr(conn, err.Error())
		return
	}

	url := fmt.Sprintf("https://%s.%s", sub, s.cfg.BaseDomain)
	tunnel.Send(protocol.MustEncode(&protocol.Header{Type: protocol.TypeAuthOk, Subdomain: sub, URL: url}, nil))
	log.Printf("[tunnel] Registered: %s -> %s", sub, url)

	// No SetReadDeadline — it's racy and causes spurious disconnects.
	// Instead: ping every 30s, and a watchdog closes the conn if no data for 120s.
	tunnel.LastActive.Store(time.Now().UnixMilli())

	// Watchdog: close connection if no activity for 120s
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				idle := time.Now().UnixMilli() - tunnel.LastActive.Load()
				if idle > 120_000 {
					log.Printf("[tunnel] %s: no activity for %ds, closing", sub, idle/1000)
					conn.Close()
					return
				}
				// Send WS ping to keep connection alive through nginx
				tunnel.WriteMu.Lock()
				conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(10*time.Second))
				tunnel.WriteMu.Unlock()
			case <-tunnel.Done:
				return
			}
		}
	}()

	s.tunnelReadLoop(tunnel)
}

func sendAuthErr(conn *websocket.Conn, msg string) {
	conn.WriteMessage(websocket.BinaryMessage,
		protocol.MustEncode(&protocol.Header{Type: protocol.TypeAuthErr, Message: msg}, nil))
	conn.Close()
}

func (s *Server) tunnelReadLoop(t *Tunnel) {
	defer func() {
		log.Printf("[tunnel] Disconnected: %s", t.Subdomain)
		s.store.Unregister(t.Subdomain)
	}()

	for {
		_, msg, err := t.Conn.ReadMessage()
		if err != nil {
			return
		}
		t.LastActive.Store(time.Now().UnixMilli())

		hdr, body, err := protocol.Decode(msg)
		if err != nil {
			continue
		}

		switch hdr.Type {
		case protocol.TypeResponse:
			t.ResolvePending(hdr.ID, &ProxyResponse{
				Status:  hdr.Status,
				Headers: hdr.Headers,
				Body:    body,
			})

		case protocol.TypeWsUpgradeOk:
			// noop

		case protocol.TypeWsUpgradeErr:
			if pc := s.store.GetProxy(hdr.ID); pc != nil {
				pc.Conn.WriteControl(websocket.CloseMessage,
					websocket.FormatCloseMessage(1011, hdr.Message), time.Now().Add(time.Second))
				pc.Conn.Close()
				s.store.UnregisterProxy(t.Subdomain, hdr.ID)
			}

		case protocol.TypeWsFrame:
			if pc := s.store.GetProxy(hdr.ID); pc != nil {
				if hdr.Ft == "t" {
					pc.Send(websocket.TextMessage, body)
				} else {
					pc.Send(websocket.BinaryMessage, body)
				}
			}

		case protocol.TypeWsClose:
			if pc := s.store.GetProxy(hdr.ID); pc != nil {
				code := hdr.Code
				if code == 0 {
					code = 1000
				}
				pc.Conn.WriteControl(websocket.CloseMessage,
					websocket.FormatCloseMessage(code, hdr.Reason), time.Now().Add(time.Second))
				pc.Conn.Close()
				s.store.UnregisterProxy(t.Subdomain, hdr.ID)
			}

		case protocol.TypePing:
			t.Send(protocol.PongFrame)
		}
	}
}

// ── HTTP Proxy ──

func (s *Server) handleHTTPProxy(w http.ResponseWriter, r *http.Request, t *Tunnel) {
	// Read body with size limit
	body, err := readBody(r.Body, s.cfg.MaxBody)
	if err != nil {
		if err == errBodyTooLarge {
			writeHTML(w, 413, errorHTML("Payload Too Large", "Request body exceeds the size limit."))
		} else {
			writeHTML(w, 400, errorHTML("Bad Request", "Failed to read request body."))
		}
		return
	}

	id := genID()
	headers := flattenHeaders(r.Header)
	headers["x-forwarded-for"] = r.RemoteAddr
	headers["x-forwarded-proto"] = "https"
	headers["x-forwarded-host"] = r.Host

	frame := protocol.MustEncode(&protocol.Header{
		Type:    protocol.TypeRequest,
		ID:      id,
		Method:  r.Method,
		Path:    r.URL.RequestURI(),
		Headers: headers,
	}, body)

	respCh := make(chan *ProxyResponse, 1)
	timer := time.NewTimer(s.cfg.ReqTimeout)

	if !t.SetPending(id, respCh, timer) {
		timer.Stop()
		writeHTML(w, 503, errorHTML("Service Unavailable", "Too many pending requests on this tunnel."))
		return
	}
	defer t.RemovePending(id)

	if err := t.Send(frame); err != nil {
		protocol.Release(frame)
		writeHTML(w, 502, errorHTML("Bad Gateway", "Failed to send request through tunnel."))
		return
	}
	t.ReqCount.Add(1)
	t.BytesOut.Add(int64(len(frame)))
	protocol.Release(frame)

	select {
	case resp := <-respCh:
		t.BytesIn.Add(int64(len(resp.Body)))
		for k, v := range resp.Headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(resp.Status)
		if len(resp.Body) > 0 {
			w.Write(resp.Body)
		}
	case <-timer.C:
		writeHTML(w, 504, errorHTML("Gateway Timeout", "The tunnel client did not respond in time."))
	case <-r.Context().Done():
		// Client disconnected
	}
}

// ── WebSocket Proxy ──

func (s *Server) handleProxyWs(w http.ResponseWriter, r *http.Request, t *Tunnel, sub string) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	proxyID := genID()
	if !s.store.RegisterProxy(sub, proxyID, conn) {
		conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(1013, "Too many WebSocket connections"), time.Now().Add(time.Second))
		conn.Close()
		return
	}

	headers := flattenHeaders(r.Header)
	t.Send(protocol.MustEncode(&protocol.Header{
		Type:    protocol.TypeWsUpgrade,
		ID:      proxyID,
		Path:    r.URL.RequestURI(),
		Headers: headers,
	}, nil))

	conn.SetReadLimit(s.cfg.MaxBody)
	defer func() {
		t.Send(protocol.MustEncode(&protocol.Header{
			Type:   protocol.TypeWsClose,
			ID:     proxyID,
			Code:   1001,
			Reason: "Client disconnected",
		}, nil))
		s.store.UnregisterProxy(sub, proxyID)
		conn.Close()
	}()

	for {
		msgType, msg, err := conn.ReadMessage()
		if err != nil {
			return
		}
		ft := "b"
		if msgType == websocket.TextMessage {
			ft = "t"
		}
		frame := protocol.MustEncode(&protocol.Header{
			Type: protocol.TypeWsFrame,
			ID:   proxyID,
			Ft:   ft,
		}, msg)
		t.Send(frame)
		protocol.Release(frame)
	}
}

// ── Helpers ──

var errBodyTooLarge = errors.New("body too large")

func readBody(r io.ReadCloser, limit int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	defer r.Close()

	// Use pooled buffer for initial read
	bp := bodyBufPool.Get().(*[]byte)
	buf := (*bp)[:0]

	lr := io.LimitReader(r, limit+1)
	for {
		if len(buf) == cap(buf) {
			// Grow
			newBuf := make([]byte, len(buf), cap(buf)*2+32*1024)
			copy(newBuf, buf)
			buf = newBuf
		}
		n, err := lr.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}

	// Return pooled buffer (only if we didn't outgrow it)
	if cap(*bp) >= len(buf) {
		*bp = buf[:0]
		bodyBufPool.Put(bp)
	}

	if int64(len(buf)) > limit {
		return nil, errBodyTooLarge
	}

	// Return a copy so we don't hold the pooled buffer
	out := make([]byte, len(buf))
	copy(out, buf)
	return out, nil
}

func genID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func flattenHeaders(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[strings.ToLower(k)] = strings.Join(v, ", ")
	}
	return out
}

func writeHTML(w http.ResponseWriter, status int, html string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	io.WriteString(w, html)
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func loadEnv(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			k, v = strings.TrimSpace(k), strings.TrimSpace(v)
			if os.Getenv(k) == "" {
				os.Setenv(k, v)
			}
		}
	}
}
