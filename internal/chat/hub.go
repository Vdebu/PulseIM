package chat

import (
	"encoding/json"
	"sync"
)

type Event struct {
	Type    string   `json:"type"`
	Message *Message `json:"message,omitempty"`
	RoomID  int64    `json:"room_id,omitempty"`
}

type subscriber struct {
	uid       int64
	sessionID int64
	queue     chan []byte
	closed    chan struct{}
	active    bool // guarded by Hub.mu; true only after a successful authenticated handshake
}

// Hub owns all subscriber queues. Slow consumers are disconnected instead of
// blocking every sender. The client restores messages from history after reconnect.
type Hub struct {
	mu      sync.Mutex
	clients map[*subscriber]struct{}
	online  map[int64]int
	evicted uint64 // cumulative count of full-queue disconnects, guarded by mu
}

func NewHub() *Hub {
	return &Hub{clients: make(map[*subscriber]struct{}), online: make(map[int64]int)}
}
func (h *Hub) subscribe(uid, sessionID int64) *subscriber {
	s := &subscriber{uid: uid, sessionID: sessionID, queue: make(chan []byte, 64), closed: make(chan struct{})}
	h.mu.Lock()
	h.clients[s] = struct{}{}
	h.mu.Unlock()
	return s
}

// Pending subscribers may buffer messages before the handshake returns, but do
// not count toward presence. A disconnect during the handshake cannot revive
// a removed subscriber.
func (h *Hub) activate(s *subscriber) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.clients[s]; !ok {
		return false
	}
	if !s.active {
		s.active = true
		h.online[s.uid]++
	}
	return true
}

// Return a detached snapshot, not a reference to the mutable counter map.
func (h *Hub) onlineUsers() map[int64]bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[int64]bool, len(h.online))
	for uid := range h.online {
		out[uid] = true
	}
	return out
}

func (h *Hub) removeLocked(s *subscriber) {
	if _, ok := h.clients[s]; ok {
		delete(h.clients, s)
		if s.active {
			h.online[s.uid]--
			if h.online[s.uid] == 0 {
				delete(h.online, s.uid)
			}
			s.active = false
		}
		close(s.closed)
		close(s.queue)
	}
}
func (h *Hub) remove(s *subscriber) { h.mu.Lock(); defer h.mu.Unlock(); h.removeLocked(s) }
func (h *Hub) disconnect(sessionID int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.clients {
		if s.sessionID == sessionID {
			h.removeLocked(s)
		}
	}
}
func (h *Hub) disconnectAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.clients {
		h.removeLocked(s)
	}
}
func (h *Hub) publish(e Event, r Room) {
	h.publishWhere(e, func(uid int64) bool { return roomAllows(r, uid) })
}
func (h *Hub) publishToUser(e Event, userID int64) {
	h.publishWhere(e, func(uid int64) bool { return uid == userID })
}
func (h *Hub) publishWhere(e Event, allows func(int64) bool) {
	data, err := json.Marshal(e)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.clients {
		if !allows(s.uid) {
			continue
		}
		select {
		case s.queue <- data:
		default:
			h.evicted++
			h.removeLocked(s)
		}
	}
}
