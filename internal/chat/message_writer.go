package chat

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode/utf8"
)

var (
	ErrInvalidMessage     = errors.New("invalid client id or message (1–2000 characters)")
	ErrMessageUnavailable = errors.New("message service unavailable; retry with the same client id")
	ErrMessageDeadline    = errors.New("message service timed out; retry with the same client id")
)

// MessageWriter is the single send-command boundary. The gateway must supply
// the authenticated actor. Implementations must preserve room authorization,
// idempotency, committed room sequence, and (in queued mode) atomic outbox.
type MessageWriter interface {
	SaveMessage(context.Context, int64, User, string, string) (Message, bool, error)
}

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{8,80}$`)

// NormalizeMessage is shared by the public HTTP entry point and the internal
// RPC entry point. Do not rely on the browser or the gateway alone.
func NormalizeMessage(clientID, content string) (string, error) {
	content = strings.TrimSpace(content)
	if !keyPattern.MatchString(clientID) || !utf8.ValidString(content) || utf8.RuneCountInString(content) < 1 || utf8.RuneCountInString(content) > 2000 {
		return "", ErrInvalidMessage
	}
	return content, nil
}

// UseMessageWriter switches the write path before the server starts. The
// remote writer must share the same PostgreSQL database and use outbox mode.
// Direct Hub delivery cannot safely be combined with remote commit outcomes.
func (s *Server) UseMessageWriter(writer MessageWriter) error {
	if writer == nil || !s.asyncMessages {
		return errors.New("external message writer requires PostgreSQL transactional outbox")
	}
	s.messageWriter = writer
	return nil
}
