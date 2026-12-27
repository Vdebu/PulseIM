package chat

import (
	"encoding/json"
	"sync"
)

type Event struct {
	Type    string   `json:"type"`
	Message *Message `json:"message,omitempty"`
}

type subscriber struct {
	uid   int64
	token string
	queue chan []byte
}

// Hub owns all subscriber queues. Slow consumers are disconnected instead of
// blocking every sender. The client restores messages from history after reconnect.
type Hub struct {
	mu      sync.Mutex
	clients map[*subscriber]struct{}
}

func NewHub() *Hub { return &Hub{clients: make(map[*subscriber]struct{})} }
func (h *Hub) subscribe(uid int64, token string) *subscriber {
	s := &subscriber{uid: uid, token: token, queue: make(chan []byte, 64)}
	h.mu.Lock()
	h.clients[s] = struct{}{}
	h.mu.Unlock()
	return s
}
func (h *Hub) removeLocked(s *subscriber) {
	if _, ok := h.clients[s]; ok {
		delete(h.clients, s)
		close(s.queue)
	}
}
func (h *Hub) remove(s *subscriber) { h.mu.Lock(); defer h.mu.Unlock(); h.removeLocked(s) }
func (h *Hub) disconnect(token string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.clients {
		if s.token == token {
			h.removeLocked(s)
		}
	}
}
func (h *Hub) publish(e Event, r Room) {
	data, err := json.Marshal(e)
	if err != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.clients {
		if !roomAllows(r, s.uid) {
			continue
		}
		select {
		case s.queue <- data:
		default:
			h.removeLocked(s)
		}
	}
}
