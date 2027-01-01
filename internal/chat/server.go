package chat

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/crypto/bcrypt"
)

var usernamePattern = regexp.MustCompile(`^[a-z0-9_]{3,24}$`)
var roomPattern = regexp.MustCompile(`^[a-z0-9_-]{2,40}$`)

type Server struct {
	store         Store
	messageWriter MessageWriter
	hub           *Hub
	asyncMessages bool
	cluster       ClusterPublisher
	presence      PresenceReader
}

func NewServer(store Store) *Server {
	s := &Server{store: store, messageWriter: store, hub: NewHub()}
	if pg, ok := store.(*PostgresStore); ok {
		s.asyncMessages = pg.outbox
	}
	return s
}
func (s *Server) Handler() http.Handler {
	return s.HandlerWithMiddleware(nil)
}

// RouteMiddleware receives only the registered method/path template. WebSocket
// upgrades intentionally bypass it: a socket's lifetime is not HTTP latency,
// and wrapping its writer must not accidentally hide Hijacker.
type RouteMiddleware func(pattern string, next http.Handler) http.Handler

func (s *Server) HandlerWithMiddleware(middleware RouteMiddleware) http.Handler {
	m := http.NewServeMux()
	handle := func(pattern string, handler http.HandlerFunc) {
		var h http.Handler = handler
		if middleware != nil {
			h = middleware(pattern, h)
		}
		m.Handle(pattern, h)
	}
	handle("GET /api/health", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	handle("POST /api/register", s.register)
	handle("POST /api/login", s.login)
	handle("POST /api/logout", s.auth(s.logout))
	handle("GET /api/me", s.auth(s.me))
	handle("GET /api/sessions", s.auth(s.listSessions))
	handle("DELETE /api/sessions/{id}", s.auth(s.revokeSession))
	handle("GET /api/users", s.auth(s.users))
	handle("GET /api/rooms", s.auth(s.rooms))
	handle("POST /api/rooms", s.auth(s.createRoom))
	handle("POST /api/direct", s.auth(s.direct))
	handle("GET /api/rooms/{id}/messages", s.auth(s.history))
	handle("POST /api/rooms/{id}/messages", s.auth(s.send))
	handle("PUT /api/rooms/{id}/read", s.auth(s.markRead))
	m.HandleFunc("GET /api/ws", s.auth(s.socket))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != "GET" && r.Method != "HEAD" {
			if origin := r.Header.Get("Origin"); origin != "" {
				u, e := url.Parse(origin)
				if e != nil || !strings.EqualFold(u.Host, r.Host) {
					fail(w, 403, "invalid origin")
					return
				}
			}
		}
		m.ServeHTTP(w, r)
	})
}
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Debug("write response", "error", err)
	}
}
func fail(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
func storageError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		fail(w, 404, "not found")
	case errors.Is(err, ErrConflict):
		fail(w, 409, "already exists or conflicting request")
	case errors.Is(err, ErrInvalidCursor):
		fail(w, 400, "invalid message cursor")
	case errors.Is(err, ErrInvalidMessage):
		fail(w, 400, ErrInvalidMessage.Error())
	case errors.Is(err, ErrMessageUnavailable):
		fail(w, http.StatusServiceUnavailable, ErrMessageUnavailable.Error())
	case errors.Is(err, ErrMessageDeadline):
		fail(w, http.StatusGatewayTimeout, ErrMessageDeadline.Error())
	default:
		slog.Error("store error", "error", err)
		fail(w, 500, "internal server error")
	}
}
func decode(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		fail(w, 400, "invalid JSON")
		return false
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		fail(w, 400, "invalid JSON")
		return false
	}
	return true
}

type credentials struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (s *Server) register(w http.ResponseWriter, r *http.Request) {
	var req credentials
	if !decode(w, r, &req) {
		return
	}
	req.Username = strings.ToLower(strings.TrimSpace(req.Username))
	if !usernamePattern.MatchString(req.Username) || len(req.Password) < 8 || len(req.Password) > 72 {
		fail(w, 400, "username: 3–24 lowercase letters, numbers or underscores; password: 8–72 bytes")
		return
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		fail(w, 500, "cannot hash password")
		return
	}
	u, err := s.store.CreateUser(r.Context(), req.Username, hash)
	if err != nil {
		storageError(w, err)
		return
	}
	s.newSession(w, r, u)
}
func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var req credentials
	if !decode(w, r, &req) {
		return
	}
	if len(req.Password) > 72 {
		fail(w, 401, "invalid username or password")
		return
	}
	u, err := s.store.UserByName(r.Context(), strings.ToLower(strings.TrimSpace(req.Username)))
	if err != nil || bcrypt.CompareHashAndPassword(u.PasswordHash, []byte(req.Password)) != nil {
		fail(w, 401, "invalid username or password")
		return
	}
	s.newSession(w, r, u)
}
func (s *Server) me(w http.ResponseWriter, r *http.Request, u User, _ Session) { writeJSON(w, 200, u) }
func (s *Server) users(w http.ResponseWriter, r *http.Request, _ User, _ Session) {
	v, e := s.store.ListUsers(r.Context())
	if e != nil {
		storageError(w, e)
		return
	}
	type contact struct {
		User
		Online      bool   `json:"online"`
		OnlineKnown bool   `json:"online_known"`
		OnlineScope string `json:"online_scope,omitempty"`
	}
	// No Hub mutex is held during SQL or response serialization. Presence is
	// a point-in-time view, not a durable delivery guarantee.
	local := s.hub.onlineUsers()
	online := local
	known := true
	scope := ""
	if s.presence != nil {
		scope = "cluster"
		ids := make([]int64, 0, len(v))
		for _, u := range v {
			ids = append(ids, u.ID)
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		online, e = s.presence.Lookup(ctx, ids)
		cancel()
		known = e == nil
	}
	out := make([]contact, 0, len(v))
	for _, u := range v {
		// A local active socket is always a positive observation. Failure
		// of the remote registry is not evidence that remote users left.
		remote, found := online[u.ID]
		contactKnown := known && (s.presence == nil || found)
		out = append(out, contact{User: u, Online: local[u.ID] || (contactKnown && remote), OnlineKnown: contactKnown || local[u.ID], OnlineScope: scope})
	}
	writeJSON(w, 200, out)
}
func (s *Server) rooms(w http.ResponseWriter, r *http.Request, u User, _ Session) {
	v, e := s.store.ListRooms(r.Context(), u.ID)
	if e != nil {
		storageError(w, e)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) createRoom(w http.ResponseWriter, r *http.Request, u User, _ Session) {
	var req struct {
		Name string `json:"name"`
	}
	if !decode(w, r, &req) {
		return
	}
	req.Name = strings.ToLower(strings.TrimSpace(req.Name))
	if !roomPattern.MatchString(req.Name) {
		fail(w, 400, "channel: 2–40 letters, numbers, hyphens or underscores")
		return
	}
	room, err := s.store.CreateRoom(r.Context(), req.Name)
	if err != nil {
		storageError(w, err)
		return
	}
	s.notifyRoom(r.Context(), room, u.ID)
	writeJSON(w, 201, room)
}
func (s *Server) direct(w http.ResponseWriter, r *http.Request, u User, _ Session) {
	var req struct {
		UserID int64 `json:"user_id"`
	}
	if !decode(w, r, &req) {
		return
	}
	room, err := s.store.OpenDM(r.Context(), u.ID, req.UserID)
	if err != nil {
		storageError(w, err)
		return
	}
	s.notifyRoom(r.Context(), room, u.ID)
	writeJSON(w, 200, room)
}
func (s *Server) authorizedRoom(w http.ResponseWriter, r *http.Request, u User) (Room, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		fail(w, 400, "invalid room id")
		return Room{}, false
	}
	room, err := s.store.RoomForUser(r.Context(), id, u.ID)
	if err != nil {
		storageError(w, err)
		return Room{}, false
	}
	return room, true
}
func (s *Server) history(w http.ResponseWriter, r *http.Request, u User, _ Session) {
	room, ok := s.authorizedRoom(w, r, u)
	if !ok {
		return
	}
	q := r.URL.Query()
	if q.Has("before") || (q.Has("before_seq") && q.Has("after_seq")) {
		fail(w, 400, "use either before_seq or after_seq")
		return
	}
	cursor := int64(0)
	forward := q.Has("after_seq")
	if q.Has("before_seq") || forward {
		key := "before_seq"
		if forward {
			key = "after_seq"
		}
		raw := q.Get(key)
		v, e := strconv.ParseInt(raw, 10, 64)
		if e != nil || v < 0 || (!forward && v == 0) || len(q[key]) != 1 {
			fail(w, 400, "invalid cursor")
			return
		}
		cursor = v
	}
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		v, e := strconv.Atoi(raw)
		if e != nil || v < 1 || v > 100 {
			fail(w, 400, "invalid limit")
			return
		}
		limit = v
	}
	var msgs []Message
	var err error
	if forward {
		msgs, err = s.store.HistoryAfter(r.Context(), room.ID, cursor, limit)
	} else {
		msgs, err = s.store.History(r.Context(), room.ID, cursor, limit)
	}
	if err != nil {
		storageError(w, err)
		return
	}
	writeJSON(w, 200, msgs)
}
func (s *Server) markRead(w http.ResponseWriter, r *http.Request, u User, _ Session) {
	room, ok := s.authorizedRoom(w, r, u)
	if !ok {
		return
	}
	var req struct {
		ReadSeq int64 `json:"read_seq"`
	}
	if !decode(w, r, &req) {
		return
	}
	state, advanced, err := s.store.MarkRead(r.Context(), room.ID, u.ID, req.ReadSeq)
	if err != nil {
		storageError(w, err)
		return
	}
	if advanced {
		event := Event{Type: "read_changed", RoomID: room.ID}
		if s.cluster != nil {
			s.notifyCluster(r.Context(), ClusterNotice{Version: 1, Kind: "read", RoomID: room.ID, UserID: u.ID})
		} else if room.Kind == "direct" {
			s.hub.publish(event, room)
		} else {
			s.hub.publishToUser(event, u.ID)
		}
	}
	writeJSON(w, 200, state)
}
func (s *Server) send(w http.ResponseWriter, r *http.Request, u User, _ Session) {
	room, ok := s.authorizedRoom(w, r, u)
	if !ok {
		return
	}
	var req struct {
		ClientID string `json:"client_id"`
		Content  string `json:"content"`
	}
	if !decode(w, r, &req) {
		return
	}
	content, err := NormalizeMessage(req.ClientID, req.Content)
	if err != nil {
		storageError(w, err)
		return
	}
	// Never fall back to a local write after an ambiguous RPC result.
	msg, created, err := s.messageWriter.SaveMessage(r.Context(), room.ID, u, req.ClientID, content)
	if err != nil {
		storageError(w, err)
		return
	}
	if created {
		if !s.asyncMessages {
			s.hub.publish(Event{Type: "message", Message: &msg}, room)
		}
		writeJSON(w, 201, msg)
	} else {
		writeJSON(w, 200, msg)
	}
}

var upgrader = websocket.Upgrader{ReadBufferSize: 1024, WriteBufferSize: 4096}

func (s *Server) socket(w http.ResponseWriter, r *http.Request, u User, session Session) {
	// Register before returning the handshake so the client cannot miss a
	// message sent immediately after it observes an open WebSocket.
	sub := s.hub.subscribe(u.ID, session.ID)
	defer s.hub.remove(sub)
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	// A revoke can race the handshake. Revalidate after subscribing; a
	// local revoke also removes the pending subscriber before activation.
	hash := cookieDigest(r)
	validSession := func() bool {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		_, current, err := s.store.LookupSession(ctx, hash, time.Now().UTC())
		return err == nil && current.ID == session.ID
	}
	if !validSession() {
		return
	}
	if !s.hub.activate(sub) {
		return
	}
	done := make(chan struct{})
	conn.SetReadLimit(1024)
	_ = conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	conn.SetPongHandler(func(string) error { return conn.SetReadDeadline(time.Now().Add(60 * time.Second)) })
	go func() {
		defer close(done)
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()
	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()
	expiry := time.NewTimer(time.Until(session.ExpiresAt))
	defer expiry.Stop()
	for {
		select {
		case <-done:
			return
		case <-sub.closed:
			return
		case <-expiry.C:
			return
		case data, ok := <-sub.queue:
			if !ok || !time.Now().Before(session.ExpiresAt) {
				return
			}
			// A closed buffered channel can still yield messages. Do not drain
			// a revoked/evicted connection's queue.
			select {
			case <-sub.closed:
				return
			default:
			}
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			if !validSession() {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
