package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"htunnel/protocol"

	"github.com/gorilla/websocket"
)

// ── Colors ──
const (
	cR   = "\033[0m"
	cD   = "\033[2m"
	cG   = "\033[32m"
	cY   = "\033[33m"
	cRed = "\033[31m"
	cC   = "\033[36m"
	cM   = "\033[35m"
	cB   = "\033[1m"
)

func statusClr(s int) string {
	if s < 300 {
		return cG
	}
	if s < 400 {
		return cY
	}
	return cRed
}

func methodClr(m string) string {
	switch m {
	case "GET":
		return cG
	case "POST":
		return cC
	case "PUT", "PATCH":
		return cY
	case "DELETE":
		return cRed
	default:
		return cM
	}
}

func logf(format string, a ...any) {
	t := time.Now().Format("15:04:05")
	fmt.Printf("%s%s%s %s\n", cD, t, cR, fmt.Sprintf(format, a...))
}

func fmtSize(b int) string {
	switch {
	case b < 1024:
		return fmt.Sprintf("%dB", b)
	case b < 1048576:
		return fmt.Sprintf("%.1fKB", float64(b)/1024)
	default:
		return fmt.Sprintf("%.1fMB", float64(b)/1048576)
	}
}

// ── Config ──
var (
	port      string
	subdomain string
	serverURL string
	token     string
	localHost string
)

const maxConcurrentRequests = 512 // goroutine limit for request handlers

func usage() {
	fmt.Print(`
  htunnel — expose local services to the internet

  Usage:  htunnel <port> [options]

  Options:
    -s, --subdomain <name>   Subdomain to request (default: random)
    -H, --host <url>         Tunnel server (default: wss://tunnel.hsingh.app)
    -t, --token <token>      Auth token (or set HTUNNEL_TOKEN)
    -l, --localhost <host>   Local host (default: localhost)
    --help                   Show this help

  Examples:
    htunnel 3000
    htunnel 8080 -s myapp
    htunnel 3000 -s api -t secret123

  Environment variables:
    HTUNNEL_SERVER     Server URL
    HTUNNEL_TOKEN      Auth token
    HTUNNEL_SUBDOMAIN  Default subdomain
`)
	os.Exit(0)
}

func parseArgs() {
	args := os.Args[1:]
	localHost = "localhost"

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--help":
			usage()
		case "-s", "--subdomain":
			i++
			if i < len(args) {
				subdomain = args[i]
			}
		case "-H", "--host":
			i++
			if i < len(args) {
				serverURL = args[i]
			}
		case "-t", "--token":
			i++
			if i < len(args) {
				token = args[i]
			}
		case "-l", "--localhost":
			i++
			if i < len(args) {
				localHost = args[i]
			}
		default:
			if _, err := strconv.Atoi(args[i]); err == nil {
				port = args[i]
			} else {
				fmt.Fprintf(os.Stderr, "Unknown argument: %s\n", args[i])
				usage()
			}
		}
	}

	if serverURL == "" {
		serverURL = envOr("HTUNNEL_SERVER", "wss://tunnel.hsingh.app")
	}
	if token == "" {
		token = os.Getenv("HTUNNEL_TOKEN")
	}
	if subdomain == "" {
		subdomain = envOr("HTUNNEL_SUBDOMAIN", shortID())
	}
	if port == "" {
		fmt.Fprintln(os.Stderr, "Error: port number is required")
		usage()
	}
}

// ── Local WS connections ──
var (
	localWsMu sync.RWMutex
	localWs   = make(map[string]*websocket.Conn)
)

// ── Shared dialer for local WebSocket connections ──
var localWsDialer = websocket.Dialer{
	HandshakeTimeout: 10 * time.Second,
	ReadBufferSize:   32 * 1024,
	WriteBufferSize:  32 * 1024,
}

// ── HTTP client for local forwarding — connection pooling + no redirects ──
var localClient = &http.Client{
	Timeout: 30 * time.Second,
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	},
	Transport: &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 256,
		MaxConnsPerHost:     0, // unlimited
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true, // tunnel passes raw bytes
	},
}

func main() {
	parseArgs()

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		fmt.Printf("\n%sDisconnecting...%s\n", cD, cR)
		cancel()
		// Clean up local WS connections
		localWsMu.Lock()
		for _, c := range localWs {
			c.Close()
		}
		localWsMu.Unlock()
		os.Exit(0)
	}()

	attempts := 0
	for {
		err := connect(ctx)
		if err != nil && err.Error() == "auth_failed" {
			os.Exit(1)
		}
		if ctx.Err() != nil {
			return
		}

		attempts++
		delay := time.Second * time.Duration(1<<min(attempts, 5))
		if delay > 30*time.Second {
			delay = 30 * time.Second
		}
		logf("%sDisconnected. Reconnecting in %s...%s", cY, delay, cR)

		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
	}
}

func connect(ctx context.Context) error {
	wsURL := strings.TrimSuffix(serverURL, "/") + "/_tunnel/ws"

	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
		ReadBufferSize:   64 * 1024,
		WriteBufferSize:  64 * 1024,
	}

	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		logf("%sConnection failed: %v%s", cRed, err, cR)
		return err
	}
	defer conn.Close()

	// Serialize all writes through this function
	var writeMu sync.Mutex
	send := func(data []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteMessage(websocket.BinaryMessage, data)
	}

	// Auth
	if err := send(protocol.MustEncode(&protocol.Header{
		Type:      protocol.TypeAuth,
		Subdomain: subdomain,
		Token:     token,
	}, nil)); err != nil {
		return err
	}

	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	_, msg, err := conn.ReadMessage()
	if err != nil {
		return err
	}
	conn.SetReadDeadline(time.Time{})

	hdr, _, err := protocol.Decode(msg)
	if err != nil {
		return err
	}

	if hdr.Type == protocol.TypeAuthErr {
		fmt.Fprintf(os.Stderr, "\n  %sAuthentication failed: %s%s\n\n", cRed, hdr.Message, cR)
		return fmt.Errorf("auth_failed")
	}
	if hdr.Type != protocol.TypeAuthOk {
		return fmt.Errorf("unexpected message: %s", hdr.Type)
	}

	fmt.Printf(`
  %s%shtunnel is online!%s

  %sTunnel:%s     %s%s%s
  %sForwarding:%s http://%s:%s
  %sSubdomain:%s  %s

  %sPress Ctrl+C to disconnect%s
%s
`, cB, cG, cR,
		cB, cR, cC, hdr.URL, cR,
		cB, cR, localHost, port,
		cB, cR, hdr.Subdomain,
		cD, cR,
		strings.Repeat("─", 64))

	// Concurrency limiter for request goroutines
	sem := make(chan struct{}, maxConcurrentRequests)

	// No SetReadDeadline — causes spurious disconnects.
	// Instead: send tunnel pings every 20s, watchdog closes if no data for 120s.
	done := make(chan struct{})
	var lastRecv atomic.Int64
	lastRecv.Store(time.Now().UnixMilli())

	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				// Send tunnel-level ping
				send(protocol.PingFrame)
				// Check for dead connection
				idle := time.Now().UnixMilli() - lastRecv.Load()
				if idle > 120_000 {
					conn.Close()
					return
				}
			case <-done:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	defer close(done)

	// Read loop
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		lastRecv.Store(time.Now().UnixMilli())

		hdr, body, err := protocol.Decode(msg)
		if err != nil {
			continue
		}

		switch hdr.Type {
		case protocol.TypeRequest:
			// Acquire semaphore slot before spawning goroutine
			select {
			case sem <- struct{}{}:
				go func(h *protocol.Header, b []byte) {
					defer func() { <-sem }()
					handleRequest(send, h, b)
				}(hdr, body)
			default:
				// At capacity — reject immediately
				sendError(send, hdr.ID, 503, "Tunnel client overloaded")
			}

		case protocol.TypeWsUpgrade:
			go handleWsUpgrade(send, hdr, done)

		case protocol.TypeWsFrame:
			handleWsFrame(hdr, body)

		case protocol.TypeWsClose:
			handleWsClose(hdr)

		case protocol.TypePong:
			// keepalive ack
		}
	}
}

func handleRequest(send func([]byte) error, hdr *protocol.Header, body []byte) {
	start := time.Now()

	localURL := fmt.Sprintf("http://%s:%s%s", localHost, port, hdr.Path)

	var reqBody io.Reader
	if len(body) > 0 {
		reqBody = bytes.NewReader(body)
	}

	req, err := http.NewRequest(hdr.Method, localURL, reqBody)
	if err != nil {
		sendError(send, hdr.ID, 502, "Failed to create request")
		logf("%sERR%s     %s -> bad request: %v", cRed, cR, hdr.Path, err)
		return
	}

	for k, v := range hdr.Headers {
		if strings.ToLower(k) != "host" {
			req.Header.Set(k, v)
		}
	}
	req.Host = localHost + ":" + port

	resp, err := localClient.Do(req)
	if err != nil {
		sendError(send, hdr.ID, 502, fmt.Sprintf("Could not connect to %s:%s", localHost, port))
		logf("%sERR%s     %s -> %s:%s unreachable", cRed, cR, hdr.Path, localHost, port)
		return
	}
	defer resp.Body.Close()

	// Read response with 100MB limit
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 100*1024*1024))
	if err != nil {
		sendError(send, hdr.ID, 502, "Failed to read response")
		return
	}

	respHeaders := make(map[string]string, len(resp.Header))
	for k, v := range resp.Header {
		respHeaders[strings.ToLower(k)] = strings.Join(v, ", ")
	}
	delete(respHeaders, "transfer-encoding")
	respHeaders["content-length"] = strconv.Itoa(len(respBody))

	frame := protocol.MustEncode(&protocol.Header{
		Type:    protocol.TypeResponse,
		ID:      hdr.ID,
		Status:  resp.StatusCode,
		Headers: respHeaders,
	}, respBody)

	send(frame)
	protocol.Release(frame)

	ms := time.Since(start).Milliseconds()
	logf("%s%-7s%s %s %s%d%s %s%dms / %s%s", methodClr(hdr.Method), hdr.Method, cR, hdr.Path,
		statusClr(resp.StatusCode), resp.StatusCode, cR, cD, ms, fmtSize(len(respBody)), cR)
}

func sendError(send func([]byte) error, id string, status int, msg string) {
	body := []byte(fmt.Sprintf("<h1>%d</h1><p>%s</p>", status, msg))
	send(protocol.MustEncode(&protocol.Header{
		Type:    protocol.TypeResponse,
		ID:      id,
		Status:  status,
		Headers: map[string]string{"content-type": "text/html"},
	}, body))
}

func handleWsUpgrade(send func([]byte) error, hdr *protocol.Header, done <-chan struct{}) {
	localURL := fmt.Sprintf("ws://%s:%s%s", localHost, port, hdr.Path)

	reqHeaders := http.Header{}
	for k, v := range hdr.Headers {
		lk := strings.ToLower(k)
		if lk == "host" || lk == "upgrade" || lk == "connection" ||
			strings.HasPrefix(lk, "sec-websocket-") {
			continue
		}
		reqHeaders.Set(k, v)
	}

	localConn, _, err := localWsDialer.Dial(localURL, reqHeaders)
	if err != nil {
		send(protocol.MustEncode(&protocol.Header{
			Type:    protocol.TypeWsUpgradeErr,
			ID:      hdr.ID,
			Message: "Connection refused",
		}, nil))
		logf("%sWS ERR%s  %s -> connection refused", cRed, cR, hdr.Path)
		return
	}

	localWsMu.Lock()
	localWs[hdr.ID] = localConn
	localWsMu.Unlock()

	send(protocol.MustEncode(&protocol.Header{
		Type: protocol.TypeWsUpgradeOk,
		ID:   hdr.ID,
	}, nil))
	logf("%sWS%s      %s %sconnected%s", cM, cR, hdr.Path, cG, cR)

	// Read from local WS, forward to tunnel
	go func() {
		defer func() {
			localWsMu.Lock()
			delete(localWs, hdr.ID)
			localWsMu.Unlock()
			localConn.Close()
		}()

		for {
			select {
			case <-done:
				return
			default:
			}

			localConn.SetReadDeadline(time.Now().Add(5 * time.Minute))
			msgType, msg, err := localConn.ReadMessage()
			if err != nil {
				send(protocol.MustEncode(&protocol.Header{
					Type: protocol.TypeWsClose,
					ID:   hdr.ID,
					Code: 1000,
				}, nil))
				logf("%sWS%s      %s %sclosed%s", cM, cR, hdr.Path, cD, cR)
				return
			}

			ft := "b"
			if msgType == websocket.TextMessage {
				ft = "t"
			}
			frame := protocol.MustEncode(&protocol.Header{
				Type: protocol.TypeWsFrame,
				ID:   hdr.ID,
				Ft:   ft,
			}, msg)
			send(frame)
			protocol.Release(frame)
		}
	}()
}

func handleWsFrame(hdr *protocol.Header, body []byte) {
	localWsMu.RLock()
	conn := localWs[hdr.ID]
	localWsMu.RUnlock()

	if conn == nil {
		return
	}

	msgType := websocket.BinaryMessage
	if hdr.Ft == "t" {
		msgType = websocket.TextMessage
	}
	conn.WriteMessage(msgType, body)
}

func handleWsClose(hdr *protocol.Header) {
	localWsMu.Lock()
	conn := localWs[hdr.ID]
	delete(localWs, hdr.ID)
	localWsMu.Unlock()

	if conn != nil {
		code := hdr.Code
		if code == 0 {
			code = 1000
		}
		conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(code, hdr.Reason), time.Now().Add(time.Second))
		conn.Close()
	}
}

func shortID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
