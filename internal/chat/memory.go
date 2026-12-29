package chat

import (
	"context"
	"sort"
	"sync"
	"time"
)

type MemoryStore struct {
	mu                              sync.RWMutex
	users                           map[int64]User
	rooms                           map[int64]Room
	messages                        map[int64][]Message
	reads                           map[[2]int64]int64
	sessions                        map[string]Session
	nextSession                     int64
	nextUser, nextRoom, nextMessage int64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		users: make(map[int64]User), rooms: map[int64]Room{
			1: {ID: 1, Kind: "channel", Name: "general"},
			2: {ID: 2, Kind: "channel", Name: "development"},
		},
		messages: make(map[int64][]Message), reads: make(map[[2]int64]int64), sessions: make(map[string]Session), nextRoom: 2,
	}
}

func (s *MemoryStore) CreateUser(_ context.Context, name string, hash []byte) (User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, u := range s.users {
		if u.Username == name {
			return User{}, ErrConflict
		}
	}
	s.nextUser++
	u := User{ID: s.nextUser, Username: name, PasswordHash: append([]byte(nil), hash...)}
	s.users[u.ID] = u
	return u, nil
}
func (s *MemoryStore) UserByName(_ context.Context, name string) (User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, u := range s.users {
		if u.Username == name {
			return u, nil
		}
	}
	return User{}, ErrNotFound
}
func (s *MemoryStore) ListUsers(_ context.Context) ([]User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]User, 0, len(s.users))
	for _, u := range s.users {
		out = append(out, u)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Username < out[j].Username })
	return out, nil
}
func (s *MemoryStore) roomView(r Room, uid int64) Room {
	if r.Kind == "direct" {
		for _, id := range r.Members {
			if id != uid {
				r.Name = s.users[id].Username
			}
		}
	}
	return r
}
func (s *MemoryStore) ListRooms(_ context.Context, uid int64) ([]RoomSummary, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]RoomSummary, 0)
	for _, r := range s.rooms {
		if roomAllows(r, uid) {
			read := s.reads[[2]int64{r.ID, uid}]
			summary := RoomSummary{Room: s.roomView(r, uid), LatestSeq: int64(len(s.messages[r.ID])), ReadSeq: read}
			for _, m := range s.messages[r.ID] {
				if m.Seq > read && m.SenderID != uid {
					summary.Unread++
				}
			}
			if r.Kind == "direct" {
				for _, peer := range r.Members {
					if peer != uid {
						seq := s.reads[[2]int64{r.ID, peer}]
						summary.PeerReadSeq = &seq
					}
				}
			}
			out = append(out, summary)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
func (s *MemoryStore) CreateRoom(_ context.Context, name string) (Room, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.rooms {
		if r.Kind == "channel" && r.Name == name {
			return Room{}, ErrConflict
		}
	}
	s.nextRoom++
	r := Room{ID: s.nextRoom, Kind: "channel", Name: name}
	s.rooms[r.ID] = r
	return r, nil
}
func (s *MemoryStore) OpenDM(_ context.Context, a, b int64) (Room, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if a == b || s.users[a].ID == 0 || s.users[b].ID == 0 {
		return Room{}, ErrNotFound
	}
	for _, r := range s.rooms {
		if r.Kind == "direct" && roomAllows(r, a) && roomAllows(r, b) {
			return s.roomView(r, a), nil
		}
	}
	s.nextRoom++
	r := Room{ID: s.nextRoom, Kind: "direct", Members: []int64{a, b}}
	s.rooms[r.ID] = r
	return s.roomView(r, a), nil
}
func (s *MemoryStore) RoomForUser(_ context.Context, rid, uid int64) (Room, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.rooms[rid]
	if !ok || !roomAllows(r, uid) {
		return Room{}, ErrNotFound
	}
	return s.roomView(r, uid), nil
}
func (s *MemoryStore) History(_ context.Context, rid, before int64, limit int) ([]Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	msgs := s.messages[rid]
	out := make([]Message, 0, limit)
	for i := len(msgs) - 1; i >= 0 && len(out) < limit; i-- {
		if before == 0 || msgs[i].Seq < before {
			out = append(out, msgs[i])
		}
	}
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}
func (s *MemoryStore) HistoryAfter(_ context.Context, rid, after int64, limit int) ([]Message, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Message, 0, limit)
	for _, m := range s.messages[rid] {
		if m.Seq > after {
			out = append(out, m)
			if len(out) == limit {
				break
			}
		}
	}
	return out, nil
}
func (s *MemoryStore) MarkRead(_ context.Context, rid, uid, seq int64) (ReadState, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rooms[rid]
	if !ok || !roomAllows(r, uid) {
		return ReadState{}, false, ErrNotFound
	}
	if seq <= 0 || seq > int64(len(s.messages[rid])) {
		return ReadState{}, false, ErrInvalidCursor
	}
	key := [2]int64{rid, uid}
	advanced := seq > s.reads[key]
	if advanced {
		s.reads[key] = seq
	}
	return ReadState{RoomID: rid, ReadSeq: s.reads[key]}, advanced, nil
}
func (s *MemoryStore) SaveMessage(_ context.Context, rid int64, u User, clientID, content string) (Message, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.rooms[rid]
	if !ok || !roomAllows(r, u.ID) {
		return Message{}, false, ErrNotFound
	}
	for _, m := range s.messages[rid] {
		if m.SenderID == u.ID && m.ClientID == clientID {
			if m.Content != content {
				return Message{}, false, ErrConflict
			}
			return m, false, nil
		}
	}
	s.nextMessage++
	m := Message{ID: s.nextMessage, RoomID: rid, Seq: int64(len(s.messages[rid])) + 1, SenderID: u.ID, Sender: u.Username, ClientID: clientID, Content: content, CreatedAt: time.Now().UTC()}
	s.messages[rid] = append(s.messages[rid], m)
	return m, true, nil
}
