package cockpit

import (
	"bufio"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"

	"github.com/alexandrmotologa/swarmpulse/pkg/ingest"
)

const wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// wsConn is a minimal, zero-dependency RFC 6455 WebSocket connection supporting
// concurrent writes, text frames, ping/pong, and clean close handshakes.
type wsConn struct {
	conn net.Conn
	br   *bufio.Reader
	wmu  sync.Mutex
}

func upgradeWebSocket(w http.ResponseWriter, r *http.Request) (*wsConn, error) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return nil, errors.New("missing Upgrade: websocket header")
	}
	key := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if key == "" {
		return nil, errors.New("missing Sec-WebSocket-Key")
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		return nil, errors.New("http.Hijacker not supported")
	}
	netConn, brw, err := hj.Hijack()
	if err != nil {
		return nil, err
	}

	h := sha1.Sum([]byte(key + wsGUID))
	accept := base64.StdEncoding.EncodeToString(h[:])

	resp := fmt.Sprintf(
		"HTTP/1.1 101 Switching Protocols\r\n"+
			"Upgrade: websocket\r\n"+
			"Connection: Upgrade\r\n"+
			"Sec-WebSocket-Accept: %s\r\n\r\n",
		accept,
	)
	if _, err := brw.WriteString(resp); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	if err := brw.Flush(); err != nil {
		_ = netConn.Close()
		return nil, err
	}

	return &wsConn{conn: netConn, br: brw.Reader}, nil
}

func (c *wsConn) WriteText(payload []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return ingest.WriteWSFrame(c.conn, 0x1, payload, false)
}

func (c *wsConn) WriteClose() error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return ingest.WriteWSFrame(c.conn, 0x8, nil, false)
}

// ReadLoop consumes incoming control frames (Ping/Close) until the client disconnects.
func (c *wsConn) ReadLoop() {
	for {
		opcode, payload, err := ingest.ReadWSFrame(c.br)
		if err != nil {
			return
		}
		switch opcode {
		case 0x8: // Close
			_ = c.WriteClose()
			return
		case 0x9: // Ping -> Pong
			c.wmu.Lock()
			_ = ingest.WriteWSFrame(c.conn, 0xA, payload, false)
			c.wmu.Unlock()
		}
	}
}

func (c *wsConn) Close() error {
	return c.conn.Close()
}
