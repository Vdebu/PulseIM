package chat

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
)

type presenceFunc func(context.Context, []int64) (map[int64]bool, error)

func (f presenceFunc) Lookup(ctx context.Context, ids []int64) (map[int64]bool, error) {
	return f(ctx, ids)
}

func TestPresenceKnowledge(t *testing.T) {
	store := NewMemoryStore()
	local, _ := store.CreateUser(context.Background(), "local", nil)
	remote, _ := store.CreateUser(context.Background(), "remote", nil)
	s := NewServer(store)
	socket := s.hub.subscribe(local.ID, 1)
	if !s.hub.activate(socket) {
		t.Fatal("could not activate socket")
	}
	defer s.hub.remove(socket)
	for _, tc := range []struct {
		name          string
		values        map[int64]bool
		err           error
		known, online bool
	}{
		{"remote online", map[int64]bool{local.ID: false, remote.ID: true}, nil, true, true},
		{"remote offline", map[int64]bool{remote.ID: false}, nil, true, false},
		{"incomplete result", map[int64]bool{}, nil, false, false},
		{"registry outage", map[int64]bool{remote.ID: true}, errors.New("unavailable"), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s.presence = presenceFunc(func(context.Context, []int64) (map[int64]bool, error) {
				return tc.values, tc.err
			})
			w := httptest.NewRecorder()
			s.users(w, httptest.NewRequest("GET", "/api/users", nil), local, Session{})
			var contacts []struct {
				User
				Online bool   `json:"online"`
				Known  bool   `json:"online_known"`
				Scope  string `json:"online_scope"`
			}
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &contacts) != nil || len(contacts) != 2 {
				t.Fatal("invalid contact response", w.Code, w.Body.String())
			}
			if contacts[0].ID != local.ID || !contacts[0].Online || !contacts[0].Known || contacts[0].Scope != "cluster" {
				t.Fatal("local positive observation lost", contacts[0])
			}
			if contacts[1].ID != remote.ID || contacts[1].Online != tc.online || contacts[1].Known != tc.known || contacts[1].Scope != "cluster" {
				t.Fatal("incorrect remote knowledge", contacts[1])
			}
		})
	}
}
