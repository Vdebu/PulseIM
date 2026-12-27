package chat

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"golang.org/x/crypto/bcrypt"
)

const cookieName = "pulse_session"
const sessionTTL = 24 * time.Hour

var usernamePattern = regexp.MustCompile(`^[a-z0-9_]{3,24}$`)
var roomPattern = regexp.MustCompile(`^[a-z0-9_-]{2,40}$`)
var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,80}$`)

type session struct {
	user    User
	expires time.Time
}
type Server struct {
	store    Store
	hub      *Hub
	sessions map[string]session
	mu       sync.Mutex
}

func NewServer(store Store) *Server {
	return &Server{store: store, hub: NewHub(), sessions: map[string]session{}}
}
func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	m.HandleFunc("POST /api/register", s.register)
	m.HandleFunc("POST /api/login", s.login)
	m.HandleFunc("POST /api/logout", s.auth(s.logout))
	m.HandleFunc("GET /api/me", s.auth(s.me))
	m.HandleFunc("GET /api/users", s.auth(s.users))
	m.HandleFunc("GET /api/rooms", s.auth(s.rooms))
	m.HandleFunc("POST /api/rooms", s.auth(s.createRoom))
	m.HandleFunc("POST /api/direct", s.auth(s.direct))
	m.HandleFunc("GET /api/rooms/{id}/messages", s.auth(s.history))
	m.HandleFunc("POST /api/rooms/{id}/messages", s.auth(s.send))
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
func (s *Server) newSession(w http.ResponseWriter, r *http.Request, u User) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		fail(w, 500, "session error")
		return
	}
	token := hex.EncodeToString(buf)
	now := time.Now()
	u.PasswordHash = nil
	s.mu.Lock()
	for k, v := range s.sessions {
		if now.After(v.expires) {
			delete(s.sessions, k)
		}
	}
	s.sessions[token] = session{u, now.Add(sessionTTL)}
	s.mu.Unlock()
	http.SetCookie(w, &http.Cookie{Name: cookieName, Value: token, Path: "/", HttpOnly: true, Secure: r.TLS != nil, SameSite: http.SameSiteStrictMode, MaxAge: int(sessionTTL.Seconds())})
	writeJSON(w, 200, u)
}
func (s *Server) getSession(token string) (User, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.sessions[token]
	if !ok || time.Now().After(v.expires) {
		delete(s.sessions, token)
		return User{}, false
	}
	return v.user, true
}

type authedHandler func(http.ResponseWriter, *http.Request, User, string)

func (s *Server) auth(next authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, err := r.Cookie(cookieName)
		if err != nil {
			fail(w, 401, "sign in required")
			return
		}
		u, ok := s.getSession(c.Value)
		if !ok {
			fail(w, 401, "sign in required")
			return
		}
		next(w, r, u, c.Value)
	}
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
func (s *Server) logout(w http.ResponseWriter, r *http.Request, u User, token string) {
	s.mu.Lock()
	delete(s.sessions, token)
	s.mu.Unlock()
	s.hub.disconnect(token)
	http.SetCookie(w, &http.Cookie{Name: cookieName, Path: "/", HttpOnly: true, Secure: r.TLS != nil, SameSite: http.SameSiteStrictMode, MaxAge: -1})
	writeJSON(w, 200, map[string]bool{"ok": true})
}
func (s *Server) me(w http.ResponseWriter, r *http.Request, u User, _ string) { writeJSON(w, 200, u) }
func (s *Server) users(w http.ResponseWriter, r *http.Request, _ User, _ string) {
	v, e := s.store.ListUsers(r.Context())
	if e != nil {
		storageError(w, e)
		return
	}
	type contact struct {
		User
		Online bool `json:"online"`
	}
	// No Hub mutex is held during SQL or response serialization. Presence is
	// a point-in-time view, not a durable delivery guarantee.
	online := s.hub.onlineUsers()
	out := make([]contact, 0, len(v))
	for _, u := range v {
		out = append(out, contact{User: u, Online: online[u.ID]})
	}
	writeJSON(w, 200, out)
}
func (s *Server) rooms(w http.ResponseWriter, r *http.Request, u User, _ string) {
	v, e := s.store.ListRooms(r.Context(), u.ID)
	if e != nil {
		storageError(w, e)
		return
	}
	writeJSON(w, 200, v)
}
func (s *Server) createRoom(w http.ResponseWriter, r *http.Request, _ User, _ string) {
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
	s.hub.publish(Event{Type: "rooms_changed"}, room)
	writeJSON(w, 201, room)
}
func (s *Server) direct(w http.ResponseWriter, r *http.Request, u User, _ string) {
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
	s.hub.publish(Event{Type: "rooms_changed"}, room)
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
func (s *Server) history(w http.ResponseWriter, r *http.Request, u User, _ string) {
	room, ok := s.authorizedRoom(w, r, u)
	if !ok {
		return
	}
	before := int64(0)
	if raw := r.URL.Query().Get("before"); raw != "" {
		v, e := strconv.ParseInt(raw, 10, 64)
		if e != nil || v <= 0 {
			fail(w, 400, "invalid cursor")
			return
		}
		before = v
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
	msgs, err := s.store.History(r.Context(), room.ID, before, limit)
	if err != nil {
		storageError(w, err)
		return
	}
	writeJSON(w, 200, msgs)
}
func (s *Server) send(w http.ResponseWriter, r *http.Request, u User, _ string) {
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
	req.Content = strings.TrimSpace(req.Content)
	if !keyPattern.MatchString(req.ClientID) || !utf8.ValidString(req.Content) || utf8.RuneCountInString(req.Content) < 1 || utf8.RuneCountInString(req.Content) > 2000 {
		fail(w, 400, "invalid client id or message (1–2000 characters)")
		return
	}
	msg, created, err := s.store.SaveMessage(r.Context(), room.ID, u, req.ClientID, req.Content)
	if err != nil {
		storageError(w, err)
		return
	}
	if created {
		s.hub.publish(Event{Type: "message", Message: &msg}, room)
		writeJSON(w, 201, msg)
	} else {
		writeJSON(w, 200, msg)
	}
}

var upgrader = websocket.Upgrader{ReadBufferSize: 1024, WriteBufferSize: 4096}

func (s *Server) socket(w http.ResponseWriter, r *http.Request, u User, token string) {
	// Register before returning the handshake so the client cannot miss a
	// message sent immediately after it observes an open WebSocket.
	sub := s.hub.subscribe(u.ID, token)
	defer s.hub.remove(sub)
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	if _, ok := s.getSession(token); !ok {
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
	for {
		select {
		case <-done:
			return
		case data, ok := <-sub.queue:
			if !ok {
				return
			}
			if _, valid := s.getSession(token); !valid {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		case <-ticker.C:
			if _, ok := s.getSession(token); !ok {
				return
			}
			_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
