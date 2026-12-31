package chat

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const cookieName = "pulse_session"
const sessionTTL = 24 * time.Hour

// Only the digest of a 256-bit random bearer token is persisted. A session
// database dump must not contain usable browser credentials.
func tokenDigest(token string) (string, bool) {
	if len(token) != 64 {
		return "", false
	}
	raw, err := hex.DecodeString(token)
	if err != nil {
		return "", false
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), true
}

func cookieDigest(r *http.Request) string {
	c, err := r.Cookie(cookieName)
	if err != nil {
		return ""
	}
	hash, _ := tokenDigest(c.Value)
	return hash
}

func boundedUserAgent(raw string) string {
	raw = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, raw)
	runes := []rune(strings.TrimSpace(raw))
	if len(runes) > 256 {
		runes = runes[:256]
	}
	return string(runes)
}

func setSessionCookie(w http.ResponseWriter, r *http.Request, value string, expires time.Time, maxAge int) {
	http.SetCookie(w, &http.Cookie{
		Name: cookieName, Value: value, Path: "/", HttpOnly: true,
		Secure: r.TLS != nil, SameSite: http.SameSiteStrictMode,
		Expires: expires, MaxAge: maxAge,
	})
}

func clearSessionCookie(w http.ResponseWriter, r *http.Request) {
	setSessionCookie(w, r, "", time.Unix(0, 0).UTC(), -1)
}

func (s *Server) newSession(w http.ResponseWriter, r *http.Request, u User) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		fail(w, 500, "session error")
		return
	}
	token := hex.EncodeToString(buf)
	hash, _ := tokenDigest(token)
	now := time.Now().UTC()
	session, replaced, err := s.store.CreateSession(r.Context(), Session{
		UserID: u.ID, UserAgent: boundedUserAgent(r.UserAgent()),
		CreatedAt: now, ExpiresAt: now.Add(sessionTTL),
	}, hash, cookieDigest(r))
	if err != nil {
		sessionUnavailable(w, err)
		return
	}
	if replaced != 0 {
		s.disconnectSession(r.Context(), replaced)
	}
	setSessionCookie(w, r, token, session.ExpiresAt, int(sessionTTL.Seconds()))
	writeJSON(w, 200, u)
}

func sessionUnavailable(w http.ResponseWriter, err error) {
	slog.Error("session storage unavailable", "error", err)
	fail(w, 503, "session service unavailable")
}

type authedHandler func(http.ResponseWriter, *http.Request, User, Session)

func (s *Server) auth(next authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		hash := cookieDigest(r)
		if hash == "" {
			fail(w, 401, "sign in required")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		u, session, err := s.store.LookupSession(ctx, hash, time.Now().UTC())
		cancel()
		if errors.Is(err, ErrNotFound) {
			fail(w, 401, "sign in required")
			return
		}
		if err != nil {
			sessionUnavailable(w, err)
			return
		}
		next(w, r, u, session)
	}
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request, u User, session Session) {
	err := s.store.RevokeSession(r.Context(), u.ID, session.ID)
	if err != nil && !errors.Is(err, ErrNotFound) {
		sessionUnavailable(w, err)
		return
	}
	s.disconnectSession(r.Context(), session.ID)
	clearSessionCookie(w, r)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

func (s *Server) listSessions(w http.ResponseWriter, r *http.Request, u User, current Session) {
	sessions, err := s.store.ListSessions(r.Context(), u.ID, time.Now().UTC())
	if err != nil {
		sessionUnavailable(w, err)
		return
	}
	type view struct {
		Session
		Current bool `json:"current"`
	}
	out := make([]view, 0, len(sessions))
	for _, session := range sessions {
		out = append(out, view{Session: session, Current: session.ID == current.ID})
	}
	writeJSON(w, 200, out)
}

func (s *Server) revokeSession(w http.ResponseWriter, r *http.Request, u User, current Session) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 {
		fail(w, 400, "invalid session id")
		return
	}
	if err = s.store.RevokeSession(r.Context(), u.ID, id); err != nil {
		if errors.Is(err, ErrNotFound) {
			fail(w, 404, "session not found")
		} else {
			sessionUnavailable(w, err)
		}
		return
	}
	s.disconnectSession(r.Context(), id)
	if id == current.ID {
		clearSessionCookie(w, r)
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

// Clean up expired rows independently of the request and authentication
// paths. Lookups already exclude expired sessions even if cleanup is delayed.
func (s *Server) CleanupSessions(ctx context.Context) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := s.store.DeleteExpiredSessions(c, time.Now().UTC())
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("session cleanup failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
