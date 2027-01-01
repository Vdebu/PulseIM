package messagerpc

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"regexp"

	messagev1 "github.com/Vdebu/PulseIM/api/message/v1"
	"github.com/Vdebu/PulseIM/internal/chat"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var actorPattern = regexp.MustCompile(`^[a-z0-9_]{3,24}$`)

type service struct {
	messagev1.UnimplementedMessageServiceServer
	writer chat.MessageWriter
}

// NewServer authenticates every unary RPC, independently validates the command
// and bounds its work. Serve it only on a validated loopback listener. The
// production writer must be a PostgreSQL store opened with outbox enabled.
func NewServer(writer chat.MessageWriter, token string) (*grpc.Server, error) {
	return NewServerWithLimit(writer, token, defaultServerLimit)
}

// NewServerWithLimit sets a process-wide, non-queueing bound, shared across
// all gateway connections. Authentication precedes admission.
func NewServerWithLimit(writer chat.MessageWriter, token string, limit int) (*grpc.Server, error) {
	return NewServerWithObserver(writer, token, limit, nil)
}

// NewServerWithObserver optionally measures the complete unary path, including
// authentication and capacity rejections, before the existing admission logic.
func NewServerWithObserver(writer chat.MessageWriter, token string, limit int, observe grpc.UnaryServerInterceptor) (*grpc.Server, error) {
	if writer == nil {
		return nil, errors.New("message RPC requires a writer")
	}
	if err := validateToken(token); err != nil {
		return nil, err
	}
	if limit < 1 || limit > 64 {
		return nil, errors.New("invalid message RPC server concurrency limit")
	}
	slots := make(chan struct{}, limit)
	admit := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		tokens := md.Get(tokenHeader)
		if !ok || len(tokens) != 1 || subtle.ConstantTimeCompare([]byte(tokens[0]), []byte(token)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid service credentials")
		}
		if err := ctx.Err(); err != nil {
			return nil, status.FromContextError(err).Err()
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			return nil, status.Error(codes.ResourceExhausted, "message service at capacity")
		}
		work, cancel := context.WithTimeout(ctx, DefaultTimeout)
		defer cancel()
		return next(work, req)
	}
	chain := []grpc.UnaryServerInterceptor{admit}
	if observe != nil {
		chain = append([]grpc.UnaryServerInterceptor{observe}, chain...)
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxMessageSize),
		grpc.MaxSendMsgSize(maxMessageSize),
		grpc.ConnectionTimeout(DefaultTimeout),
		grpc.ChainUnaryInterceptor(chain...),
	)
	messagev1.RegisterMessageServiceServer(server, &service{writer: writer})
	return server, nil
}

func (s *service) SendMessage(ctx context.Context, req *messagev1.SendMessageRequest) (*messagev1.SendMessageResponse, error) {
	if req.GetRoomId() <= 0 || req.GetActorId() <= 0 || !actorPattern.MatchString(req.GetActorUsername()) {
		return nil, status.Error(codes.InvalidArgument, "invalid room or actor")
	}
	content, err := chat.NormalizeMessage(req.GetClientId(), req.GetContent())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, chat.ErrInvalidMessage.Error())
	}
	// Actor comes from the trusted gateway, not an external request field.
	// SaveMessage independently checks room access under the SQL row lock.
	actor := chat.User{ID: req.GetActorId(), Username: req.GetActorUsername()}
	msg, created, err := s.writer.SaveMessage(ctx, req.GetRoomId(), actor, req.GetClientId(), content)
	if err != nil {
		switch {
		case errors.Is(err, context.Canceled), errors.Is(ctx.Err(), context.Canceled):
			return nil, status.Error(codes.Canceled, "request canceled")
		case errors.Is(err, context.DeadlineExceeded), errors.Is(ctx.Err(), context.DeadlineExceeded):
			return nil, status.Error(codes.DeadlineExceeded, "write deadline exceeded")
		case errors.Is(err, chat.ErrNotFound):
			return nil, status.Error(codes.NotFound, "not found")
		case errors.Is(err, chat.ErrConflict):
			return nil, status.Error(codes.AlreadyExists, "conflicting idempotency key")
		case errors.Is(err, chat.ErrInvalidMessage):
			return nil, status.Error(codes.InvalidArgument, chat.ErrInvalidMessage.Error())
		default:
			// Do not serialize a raw SQL error or the request payload.
			slog.Error("message RPC write failed")
			return nil, status.Error(codes.Internal, "message write failed")
		}
	}
	return &messagev1.SendMessageResponse{
		Message: &messagev1.Message{
			Id: msg.ID, RoomId: msg.RoomID, RoomSeq: msg.Seq, SenderId: msg.SenderID,
			Sender: msg.Sender, ClientId: msg.ClientID, Content: msg.Content, CreatedAt: timestamppb.New(msg.CreatedAt),
		},
		Created: created,
	}, nil
}
