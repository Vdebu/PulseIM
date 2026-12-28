package chat

import (
	"context"
	"sort"
	"time"
)

func (s *MemoryStore) CreateSession(_ context.Context, session Session, hash, previousHash string) (Session, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.users[session.UserID]; !ok {
		return Session{}, 0, ErrNotFound
	}
	if _, ok := s.sessions[hash]; ok {
		return Session{}, 0, ErrConflict
	}
	replaced := s.sessions[previousHash].ID
	delete(s.sessions, previousHash)
	s.nextSession++
	session.ID = s.nextSession
	s.sessions[hash] = session
	return session, replaced, nil
}

func (s *MemoryStore) LookupSession(_ context.Context, hash string, now time.Time) (User, Session, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	session, ok := s.sessions[hash]
	if !ok || !now.Before(session.ExpiresAt) {
		return User{}, Session{}, ErrNotFound
	}
	u := s.users[session.UserID]
	u.PasswordHash = nil
	return u, session, nil
}

func (s *MemoryStore) ListSessions(_ context.Context, uid int64, now time.Time) ([]Session, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Session{}
	for _, session := range s.sessions {
		if session.UserID == uid && now.Before(session.ExpiresAt) {
			out = append(out, session)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ID > out[j].ID
		}
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

func (s *MemoryStore) RevokeSession(_ context.Context, uid, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for hash, session := range s.sessions {
		if session.ID == id && session.UserID == uid {
			delete(s.sessions, hash)
			return nil
		}
	}
	return ErrNotFound
}

func (s *MemoryStore) DeleteExpiredSessions(_ context.Context, now time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var count int64
	for hash, session := range s.sessions {
		if !now.Before(session.ExpiresAt) {
			delete(s.sessions, hash)
			count++
		}
	}
	return count, nil
}
