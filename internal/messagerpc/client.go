package messagerpc

import (
	"context"
	"errors"
	"time"

	messagev1 "github.com/Vdebu/PulseIM/api/message/v1"
	"github.com/Vdebu/PulseIM/internal/chat"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type Client struct {
	conn    *grpc.ClientConn
	rpc     messagev1.MessageServiceClient
	token   string
	timeout time.Duration
}

var _ chat.MessageWriter = (*Client)(nil)

// Dial uses a reusable channel; unreachable service is reported at request
// time rather than preventing the gateway's other APIs from starting.
func Dial(addr, token string) (*Client, error) {
	if err := ValidateConfig(addr, token, false); err != nil {
		return nil, err
	}
	// The explicitly local-only transport does not provide encryption. Do not
	// extend to a network address without TLS and an authentication design.
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxMessageSize), grpc.MaxCallSendMsgSize(maxMessageSize)),
	)
	if err != nil {
		return nil, errors.New("cannot initialize message RPC channel")
	}
	return &Client{conn: conn, rpc: messagev1.NewMessageServiceClient(conn), token: token, timeout: DefaultTimeout}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) SaveMessage(ctx context.Context, roomID int64, actor chat.User, clientID, content string) (chat.Message, bool, error) {
	content, err := chat.NormalizeMessage(clientID, content)
	if err != nil {
		return chat.Message{}, false, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	// Do not forward cookie/session metadata or the User.PasswordHash.
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(tokenHeader, c.token))
	res, err := c.rpc.SendMessage(ctx, &messagev1.SendMessageRequest{
		RoomId: roomID, ActorId: actor.ID, ActorUsername: actor.Username, ClientId: clientID, Content: content,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.NotFound:
			return chat.Message{}, false, chat.ErrNotFound
		case codes.AlreadyExists:
			return chat.Message{}, false, chat.ErrConflict
		case codes.InvalidArgument:
			return chat.Message{}, false, chat.ErrInvalidMessage
		case codes.DeadlineExceeded:
			return chat.Message{}, false, chat.ErrMessageDeadline
		case codes.Unavailable, codes.Unauthenticated, codes.PermissionDenied:
			return chat.Message{}, false, chat.ErrMessageUnavailable
		case codes.Canceled:
			return chat.Message{}, false, context.Canceled
		default:
			return chat.Message{}, false, errors.New("message RPC failed")
		}
	}
	m := res.GetMessage()
	if m == nil || m.GetId() <= 0 || m.GetRoomSeq() <= 0 || m.GetRoomId() != roomID || m.GetSenderId() != actor.ID ||
		m.GetSender() != actor.Username || m.GetClientId() != clientID || m.GetContent() != content || m.GetCreatedAt() == nil || m.GetCreatedAt().CheckValid() != nil {
		return chat.Message{}, false, errors.New("invalid message RPC response")
	}
	return chat.Message{
		ID: m.GetId(), RoomID: m.GetRoomId(), Seq: m.GetRoomSeq(), SenderID: m.GetSenderId(), Sender: m.GetSender(),
		ClientID: m.GetClientId(), Content: m.GetContent(), CreatedAt: m.GetCreatedAt().AsTime(),
	}, res.GetCreated(), nil
}
