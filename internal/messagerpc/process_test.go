//go:build rpcprocess

package messagerpc

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
	"github.com/Vdebu/PulseIM/internal/testsupport"
)

// Only children started by this test are killed. Never look up a process by
// name or reuse a developer's port, database schema, or broker queue.
type testProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	log  string
}

func (p *testProcess) kill() {
	select {
	case <-p.done:
		return
	default:
		_ = p.cmd.Process.Kill()
		<-p.done
	}
}

func startTestProcess(t *testing.T, ctx context.Context, binary string, settings map[string]string) *testProcess {
	t.Helper()
	cmd := exec.CommandContext(ctx, binary)
	// Inherit normal OS settings, but never inherit a configured development
	// service address or credential. Pass only this scenario's configuration.
	for _, env := range os.Environ() {
		key := strings.ToUpper(strings.SplitN(env, "=", 2)[0])
		if key != "DATABASE_URL" && !strings.HasPrefix(key, "PULSE_") && !strings.HasPrefix(key, "TEST_") {
			cmd.Env = append(cmd.Env, env)
		}
	}
	for key, value := range settings {
		cmd.Env = append(cmd.Env, key+"="+value)
	}
	logPath := filepath.Join(t.TempDir(), "process.log")
	f, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = f, f
	err = cmd.Start()
	_ = f.Close()
	if err != nil {
		t.Fatal("cannot start isolated test process", err)
	}
	p := &testProcess{cmd: cmd, done: make(chan struct{}), log: logPath}
	go func() { _ = cmd.Wait(); close(p.done) }()
	t.Cleanup(p.kill)
	return p
}

var listeningAddress = regexp.MustCompile(`address=(127\.0\.0\.1:[0-9]+)`)

func (p *testProcess) waitAddress(t *testing.T, marker, budget string) string {
	t.Helper()
	end := time.Now().Add(20 * time.Second)
	for time.Now().Before(end) {
		select {
		case <-p.done:
			t.Fatalf("test process exited before %q", marker)
		default:
		}
		log, _ := os.ReadFile(p.log)
		for _, line := range strings.Split(string(log), "\n") {
			if strings.Contains(line, marker) {
				if match := listeningAddress.FindStringSubmatch(line); len(match) == 2 {
					if !strings.Contains(string(log), budget) {
						t.Fatal("process did not report configured database budget")
					}
					return match[1]
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("test process did not listen: %s", marker)
	return ""
}

func buildTestBinary(t *testing.T, ctx context.Context, name string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if runtime.GOOS == "windows" {
		path += ".exe"
	}
	cmd := exec.CommandContext(ctx, "go", "build", "-o", path, "./cmd/"+name)
	cmd.Dir = filepath.Join("..", "..")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", name, err, output)
	}
	return path
}

func loopbackURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Hostname() == "127.0.0.1" || u.Hostname() == "localhost" || u.Hostname() == "::1")
}

// CI has a disposable RabbitMQ service. Outside CI, use a controlled local
// listener that rejects AMQP handshakes, so the real Outbox remains unconfirmed.
// This is NOT a broker test; SQL and process failure paths are still real.
func processBroker(t *testing.T) (string, bool) {
	t.Helper()
	if os.Getenv("GITHUB_ACTIONS") == "true" {
		raw := os.Getenv("TEST_AMQP_URL")
		if !loopbackURL(raw) {
			t.Fatal("CI requires a dedicated loopback test broker")
		}
		return raw, true
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() { _ = l.Close(); <-done })
	return "amqp://test:test@" + l.Addr().String() + "/", false
}

func fetchProcessJSON(t *testing.T, c *http.Client, base, path string, dst any) {
	t.Helper()
	r, err := c.Get(base + path)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		t.Fatalf("GET %s: %d", path, r.StatusCode)
	}
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		t.Fatal(err)
	}
}

func scrapeProcess(t *testing.T, c *http.Client, addr string, samples ...string) string {
	t.Helper()
	r, err := c.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	if r.StatusCode != 200 || !strings.HasPrefix(r.Header.Get("Content-Type"), "text/plain") {
		t.Fatal("invalid metrics HTTP response", r.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	for _, sample := range samples {
		if !strings.Contains(string(body), sample) {
			t.Fatalf("missing process metric %q", sample)
		}
	}
	return string(body)
}

func TestRPCProcessCrashRecovery(t *testing.T) {
	if !loopbackURL(os.Getenv("TEST_DATABASE_URL")) || os.Getenv("TEST_DATABASE_URL") == os.Getenv("DATABASE_URL") {
		t.Fatal("explicit dedicated local TEST_DATABASE_URL required; never use the development database")
	}
	dsn := testsupport.SchemaDSN(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	messageBin := buildTestBinary(t, ctx, "pulsemessage")
	gatewayBin := buildTestBinary(t, ctx, "pulseim")
	broker, realBroker := processBroker(t)
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		t.Fatal(err)
	}
	token := hex.EncodeToString(secret)
	messageSettings := map[string]string{"DATABASE_URL": dsn, "PULSE_MESSAGE_RPC_TOKEN": token,
		"PULSE_MESSAGE_LISTEN": "127.0.0.1:0", "PULSE_DB_MAX_OPEN_CONNS": "2", "PULSE_DB_MAX_IDLE_CONNS": "1", "PULSE_RPC_SERVER_MAX_INFLIGHT": "2", "PULSE_METRICS_ADDR": "127.0.0.1:0"}
	message := startTestProcess(t, ctx, messageBin, messageSettings)
	addr := message.waitAddress(t, "message RPC listening", "db_max_open=2 db_max_idle=1")
	messageMetrics := message.waitAddress(t, "metrics listening", "db_max_open=2 db_max_idle=1")
	gateway := startTestProcess(t, ctx, gatewayBin, map[string]string{
		"DATABASE_URL": dsn, "PULSE_ADDR": "127.0.0.1:0", "PULSE_MESSAGE_RPC_ADDR": addr, "PULSE_MESSAGE_RPC_TOKEN": token,
		"PULSE_AMQP_URL": broker, "PULSE_MQ_QUEUE": fmt.Sprintf("pulseim.rpc.process.%x", time.Now().UnixNano()), "PULSE_MQ_RELAY_WORKERS": "1", "PULSE_MQ_CONSUMER_WORKERS": "1",
		"PULSE_DB_MAX_OPEN_CONNS": "4", "PULSE_DB_MAX_IDLE_CONNS": "2", "PULSE_RPC_DIAGNOSTICS": "1", "PULSE_MQ_DIAGNOSTICS": "1",
		"PULSE_RPC_CLIENT_MAX_INFLIGHT": "2", "PULSE_RPC_FAILURE_THRESHOLD": "3", "PULSE_RPC_COOLDOWN_MS": "4000", "PULSE_METRICS_ADDR": "127.0.0.1:0",
	})
	base := "http://" + gateway.waitAddress(t, "PulseIM listening", "db_max_open=4 db_max_idle=2")
	gatewayMetrics := gateway.waitAddress(t, "metrics listening", "db_max_open=4 db_max_idle=2")
	a, b, outsider := httpClient(t), httpClient(t), httpClient(t)
	var bob chat.User
	for _, u := range []struct {
		c    *http.Client
		name string
		dst  any
	}{{a, "alice_process", nil}, {b, "bobby_process", &bob}, {outsider, "eve_process", nil}} {
		needStatus(t, request(t, u.c, base, "POST", "/register", map[string]string{"username": u.name, "password": "test-password"}, u.dst), 200)
	}
	var room chat.Room
	needStatus(t, request(t, a, base, "POST", "/direct", map[string]int64{"user_id": bob.ID}, &room), 200)
	path := fmt.Sprintf("/rooms/%d/messages", room.ID)
	firstPayload := map[string]string{"client_id": "process_first_01", "content": "before process crash"}
	nextPayload := map[string]string{"client_id": "process_retry_01", "content": "after process restart"}
	var first, second, replay chat.Message
	needStatus(t, request(t, a, base, "POST", path, firstPayload, &first), 201)
	metricsBody := scrapeProcess(t, a, gatewayMetrics, `pulseim_http_requests_total{code="201",route="POST /api/rooms/{id}/messages"} 1`, `pulseim_db_connections_max 4`, `pulseim_rpc_circuit_state{state="closed"} 1`)
	for _, value := range []string{firstPayload["client_id"], firstPayload["content"], token, "alice_process"} {
		if strings.Contains(metricsBody, value) {
			t.Fatal("sensitive request data leaked in metrics")
		}
	}
	scrapeProcess(t, a, messageMetrics, `pulseim_rpc_server_requests_total{code="OK"} 1`, `pulseim_db_connections_max 2`)
	var dbStats chat.BenchmarkStats
	fetchProcessJSON(t, a, base, "/internal/mq", &dbStats)
	if dbStats.DB == nil || dbStats.DB.MaxOpen != 4 {
		t.Fatal("gateway pool did not apply its own configured limit")
	}
	message.kill() // real OS process termination; the gateway PID stays alive
	for i := 0; i < 3; i++ {
		code := request(t, a, base, "POST", path, nextPayload, nil)
		if code != 503 && code != 504 {
			t.Fatalf("dead message process unexpectedly returned HTTP %d", code)
		}
	}
	var opened, rejected, recovered rpcguard.Snapshot
	fetchProcessJSON(t, a, base, "/internal/rpc", &opened)
	if opened.State != rpcguard.Open || opened.Opened != 1 || opened.DependencyFailures != 3 {
		t.Fatalf("outage failed to trip circuit: %+v", opened)
	}
	needStatus(t, request(t, a, base, "POST", path, nextPayload, nil), 503)
	fetchProcessJSON(t, a, base, "/internal/rpc", &rejected)
	if rejected.RejectedCircuit != opened.RejectedCircuit+1 || rejected.Admitted != opened.Admitted {
		t.Fatalf("open circuit did not reject locally: %+v -> %+v", opened, rejected)
	}
	scrapeProcess(t, a, gatewayMetrics, `pulseim_rpc_circuit_state{state="open"} 1`, `pulseim_rpc_client_circuit_rejections_total 1`)
	var history []chat.Message
	needStatus(t, request(t, b, base, "GET", path, nil, &history), 200)
	if len(history) != 1 || history[0].ID != first.ID {
		t.Fatal("outage caused an unexpected local write or history loss")
	}
	needStatus(t, request(t, outsider, base, "GET", path, nil, nil), 404)
	needStatus(t, request(t, b, base, "GET", "/health", nil, nil), 200)
	// Rebind the same address in a new process; the gateway's channel and
	// client session are not replaced. Repeated POSTs are explicit same-key
	// retries of the application, never automatic server-side replay.
	messageSettings["PULSE_MESSAGE_LISTEN"] = addr
	restarted := startTestProcess(t, ctx, messageBin, messageSettings)
	if got := restarted.waitAddress(t, "message RPC listening", "db_max_open=2 db_max_idle=1"); got != addr {
		t.Fatal("restart did not bind original RPC address")
	}
	restartedMetrics := restarted.waitAddress(t, "metrics listening", "db_max_open=2 db_max_idle=1")
	start := time.Now()
	for {
		code := request(t, a, base, "POST", path, nextPayload, &second)
		if code == 201 || code == 200 {
			break
		}
		if (code != 503 && code != 504) || time.Since(start) > 20*time.Second {
			t.Fatalf("message service did not recover: HTTP %d", code)
		}
		time.Sleep(100 * time.Millisecond)
	}
	recoveryMS := time.Since(start).Milliseconds()
	needStatus(t, request(t, a, base, "POST", path, nextPayload, &replay), 200)
	if second.ID != replay.ID || second.Seq != 2 || replay.Seq != 2 {
		t.Fatal("same-key retry duplicated a message")
	}
	needStatus(t, request(t, a, base, "POST", path, firstPayload, &replay), 200)
	if replay.ID != first.ID || replay.Seq != 1 {
		t.Fatal("committed idempotency key did not survive process restart")
	}
	needStatus(t, request(t, b, base, "GET", path, nil, &history), 200)
	if len(history) != 2 || history[0].ID != first.ID || history[1].ID != second.ID {
		t.Fatalf("unexpected final history: %+v", history)
	}
	fetchProcessJSON(t, a, base, "/internal/rpc", &recovered)
	if recovered.State != rpcguard.Closed || recovered.HalfOpened == 0 || recovered.Recovered == 0 || recovered.InFlight != 0 || recovered.Admitted != recovered.Completed {
		t.Fatalf("circuit did not recover cleanly: %+v", recovered)
	}
	scrapeProcess(t, a, gatewayMetrics, `pulseim_rpc_circuit_state{state="closed"} 1`, `pulseim_rpc_client_in_flight 0`)
	scrapeProcess(t, a, restartedMetrics, `pulseim_rpc_server_requests_total{code="OK"}`, `pulseim_db_connections_max 2`)
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("cannot inspect isolated SQL schema")
	}
	defer db.Close()
	end := time.Now().Add(15 * time.Second)
	var messages, outbox, published int
	for {
		err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM messages), (SELECT count(*) FROM message_outbox), (SELECT count(*) FROM message_outbox WHERE published_at IS NOT NULL)`).Scan(&messages, &outbox, &published)
		if err != nil || messages != 2 || outbox != 2 {
			t.Fatalf("SQL cardinality mismatch: messages=%d outbox=%d err=%v", messages, outbox, err)
		}
		if !realBroker || published == 2 {
			break
		}
		if time.Now().After(end) {
			t.Fatal("real broker did not confirm both outbox events")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !realBroker && published != 0 {
		t.Fatal("unexpected confirmation from rejecting AMQP listener")
	}
	// Wait for the asynchronous cache to reflect the finished SQL state. Do not
	// use a scrape as a database query or assume the current sample is fresh.
	wantPending := 2 - published
	minSampleTime := float64(time.Now().Unix() + 1)
	deadline := time.Now().Add(12 * time.Second)
	for {
		body := scrapeProcess(t, a, gatewayMetrics)
		fresh := false
		for _, line := range strings.Split(body, "\n") {
			if value, ok := strings.CutPrefix(line, "pulseim_outbox_sample_last_success_timestamp_seconds "); ok {
				n, err := strconv.ParseFloat(value, 64)
				fresh = err == nil && n >= minSampleTime
			}
		}
		if fresh && strings.Contains(body, "pulseim_outbox_sample_success 1\n") && strings.Contains(body, fmt.Sprintf("pulseim_outbox_pending %d\n", wantPending)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("outbox sampler did not converge to SQL cardinality")
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Log("PROMETHEUS_PROCESS_METRICS_OK: real process scrapes, circuit open/closed, independent pools, REST template, cached outbox, no sensitive labels")
	t.Logf("RPC_PROCESS_CRASH_OK: real_broker=%v gateway_alive=true history_available=true messages=%d outbox=%d published=%d recovery_after_listen_ms=%d opened=%d probes=%d recovered=%d locally_rejected=%d", realBroker, messages, outbox, published, recoveryMS, recovered.Opened, recovered.HalfOpened, recovered.Recovered, recovered.RejectedCircuit)
}
