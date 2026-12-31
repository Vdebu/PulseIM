package messagerpc

import (
	"context"
	"errors"
	"time"

	messagev1 "github.com/Vdebu/PulseIM/api/message/v1"
	"github.com/Vdebu/PulseIM/internal/chat"
	"github.com/Vdebu/PulseIM/internal/rpcguard"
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
	guard   *rpcguard.Guard
}

var _ chat.MessageWriter = (*Client)(nil)

// Dial uses a reusable channel; unreachable service is reported at request
// time rather than preventing the gateway's other APIs from starting.
func Dial(addr, token string) (*Client, error) {
	return DialWithPolicy(addr, token, rpcguard.DefaultPolicy())
}

func DialWithPolicy(addr, token string, policy rpcguard.Policy) (*Client, error) {
	if err := ValidateConfig(addr, token, false); err != nil {
		return nil, err
	}
	guard, err := rpcguard.New(policy)
	if err != nil {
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
	return &Client{conn: conn, rpc: messagev1.NewMessageServiceClient(conn), token: token, timeout: DefaultTimeout, guard: guard}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) Snapshot() rpcguard.Snapshot { return c.guard.Snapshot() }

func (c *Client) SaveMessage(ctx context.Context, roomID int64, actor chat.User, clientID, content string) (chat.Message, bool, error) {
	content, err := chat.NormalizeMessage(clientID, content)
	if err != nil {
		return chat.Message{}, false, err
	}
	permit, rejection := c.guard.Acquire(ctx)
	if rejection != rpcguard.Accepted {
		if rejection == rpcguard.RejectAbandoned {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return chat.Message{}, false, chat.ErrMessageDeadline
			}
			return chat.Message{}, false, context.Canceled
		}
		return chat.Message{}, false, chat.ErrMessageUnavailable
	}
	outcome := rpcguard.DependencyFailure
	defer func() { permit.Finish(outcome) }()
	parent := ctx
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	// Do not forward cookie/session metadata or the User.PasswordHash.
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs(tokenHeader, c.token))
	res, err := c.rpc.SendMessage(ctx, &messagev1.SendMessageRequest{
		RoomId: roomID, ActorId: actor.ID, ActorUsername: actor.Username, ClientId: clientID, Content: content,
	})
	if err != nil {
		// A canceled parent does not establish a dependency failure. Our own
		// deadline, with the parent still live, is counted as a timeout.
		outcome = classifyOutcome(parent.Err(), status.Code(err))
		switch status.Code(err) {
		case codes.NotFound:
			return chat.Message{}, false, chat.ErrNotFound
		case codes.AlreadyExists:
			return chat.Message{}, false, chat.ErrConflict
		case codes.InvalidArgument:
			return chat.Message{}, false, chat.ErrInvalidMessage
		case codes.DeadlineExceeded:
			return chat.Message{}, false, chat.ErrMessageDeadline
		case codes.Canceled:
			if parent.Err() != nil {
				return chat.Message{}, false, context.Canceled
			}
			return chat.Message{}, false, chat.ErrMessageUnavailable
		default:
			return chat.Message{}, false, chat.ErrMessageUnavailable
		}
	}
	m := res.GetMessage()
	if m == nil || m.GetId() <= 0 || m.GetRoomSeq() <= 0 || m.GetRoomId() != roomID || m.GetSenderId() != actor.ID ||
		m.GetSender() != actor.Username || m.GetClientId() != clientID || m.GetContent() != content || m.GetCreatedAt() == nil || m.GetCreatedAt().CheckValid() != nil {
		return chat.Message{}, false, chat.ErrMessageUnavailable
	}
	outcome = rpcguard.Success
	return chat.Message{
		ID: m.GetId(), RoomID: m.GetRoomId(), Seq: m.GetRoomSeq(), SenderID: m.GetSenderId(), Sender: m.GetSender(),
		ClientID: m.GetClientId(), Content: m.GetContent(), CreatedAt: m.GetCreatedAt().AsTime(),
	}, res.GetCreated(), nil
}

func classifyOutcome(parentErr error, code codes.Code) rpcguard.Outcome {
	if parentErr != nil {
		return rpcguard.CallerAbandoned
	}
	switch code {
	case codes.NotFound, codes.AlreadyExists, codes.InvalidArgument:
		return rpcguard.BusinessRejection
	case codes.DeadlineExceeded:
		return rpcguard.DependencyTimeout
	case codes.ResourceExhausted:
		return rpcguard.RemoteOverload
	default:
		return rpcguard.DependencyFailure
	}
}
