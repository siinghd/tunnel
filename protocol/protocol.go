package protocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"sync"
)

const (
	TypeAuth         = "auth"
	TypeAuthOk       = "auth_ok"
	TypeAuthErr      = "auth_err"
	TypeRequest      = "request"
	TypeResponse     = "response"
	TypeWsUpgrade    = "ws_upgrade"
	TypeWsUpgradeOk  = "ws_upgrade_ok"
	TypeWsUpgradeErr = "ws_upgrade_err"
	TypeWsFrame      = "ws_frame"
	TypeWsClose      = "ws_close"
	TypePing         = "ping"
	TypePong         = "pong"

	MaxHeaderSize = 1 << 20 // 1MB — reject anything larger to prevent DoS
)

type Header struct {
	Type      string            `json:"type"`
	ID        string            `json:"id,omitempty"`
	Subdomain string            `json:"subdomain,omitempty"`
	URL       string            `json:"url,omitempty"`
	Message   string            `json:"message,omitempty"`
	Token     string            `json:"token,omitempty"`
	Method    string            `json:"method,omitempty"`
	Path      string            `json:"path,omitempty"`
	Status    int               `json:"status,omitempty"`
	Headers   map[string]string `json:"headers,omitempty"`
	Ft        string            `json:"ft,omitempty"`
	Code      int               `json:"code,omitempty"`
	Reason    string            `json:"reason,omitempty"`
}

// Pool for reusable frame buffers — reduces GC pressure in hot path
var bufPool = sync.Pool{
	New: func() any { return make([]byte, 0, 64*1024) },
}

// Pre-encoded frames for high-frequency messages
var (
	PingFrame = MustEncode(&Header{Type: TypePing}, nil)
	PongFrame = MustEncode(&Header{Type: TypePong}, nil)
)

func Encode(h *Header, body []byte) ([]byte, error) {
	hj, err := json.Marshal(h)
	if err != nil {
		return nil, err
	}
	total := 4 + len(hj) + len(body)

	// Grab a pooled buffer if it fits, otherwise allocate fresh
	var frame []byte
	if total <= 256*1024 {
		buf := bufPool.Get().([]byte)
		if cap(buf) >= total {
			frame = buf[:total]
		} else {
			frame = make([]byte, total)
		}
	} else {
		frame = make([]byte, total)
	}

	binary.BigEndian.PutUint32(frame[:4], uint32(len(hj)))
	copy(frame[4:], hj)
	if len(body) > 0 {
		copy(frame[4+len(hj):], body)
	}
	return frame, nil
}

// Release returns a frame buffer to the pool. Call after WebSocket send completes.
func Release(b []byte) {
	if cap(b) <= 256*1024 && cap(b) >= 1024 {
		bufPool.Put(b[:0])
	}
}

func Decode(data []byte) (*Header, []byte, error) {
	if len(data) < 4 {
		return nil, nil, errors.New("frame too short")
	}
	hl := binary.BigEndian.Uint32(data[:4])
	if hl > MaxHeaderSize {
		return nil, nil, errors.New("header exceeds 1MB limit")
	}
	if uint32(len(data)) < 4+hl {
		return nil, nil, errors.New("frame truncated")
	}
	var h Header
	if err := json.Unmarshal(data[4:4+hl], &h); err != nil {
		return nil, nil, err
	}
	return &h, data[4+hl:], nil
}

func MustEncode(h *Header, body []byte) []byte {
	b, err := Encode(h, body)
	if err != nil {
		panic(err)
	}
	return b
}
