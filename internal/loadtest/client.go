package loadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"strings"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/gorilla/websocket"
	"time"
)

func newHTTP(transport *http.Transport) *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{Transport: transport, Jar: jar, Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func request(ctx context.Context, c *http.Client, method, url string, body any, status int, dst any) error {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4096))
		return fmt.Errorf("%s: HTTP %d (expected %d)", method, res.StatusCode, status)
	}
	if dst == nil {
		_, err = io.Copy(io.Discard, io.LimitReader(res.Body, 1<<20))
		return err
	}
	return json.NewDecoder(io.LimitReader(res.Body, 2<<20)).Decode(dst)
}

type delivery struct {
	id, seq, sender int64
	latency         time.Duration
}

type client struct {
	http                             *http.Client
	user                             chat.User
	socket                           *websocket.Conn
	deliveries                       []delivery // one writer (socket reader); read only after join
	duplicates, unexpected, failures int
}

func register(ctx context.Context, transport *http.Transport, base, name string) (*client, error) {
	c := &client{http: newHTTP(transport)}
	// Disposable test-only account, independent cookie jar per client.
	err := request(ctx, c.http, http.MethodPost, base+"/api/register", map[string]string{"username": name, "password": "bench_" + name + "_only"}, http.StatusOK, &c.user)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func (c *client) connect(ctx context.Context, base string) error {
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second, Jar: c.http.Jar}
	conn, res, err := dialer.DialContext(ctx, "ws"+strings.TrimPrefix(base, "http")+"/api/ws", nil)
	if err != nil {
		if res != nil {
			res.Body.Close()
		}
		return err
	}
	c.socket = conn
	c.socket.SetReadLimit(16 << 10)
	return nil
}
