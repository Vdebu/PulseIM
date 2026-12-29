// Package mq is the RabbitMQ adapter for the single-gateway outbox path.
package mq

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"regexp"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var queuePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$`)
var eventPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

type Config struct{ URL, Queue string }

func (c Config) Validate() error {
	u, err := url.Parse(c.URL)
	if err != nil || (u.Scheme != "amqp" && u.Scheme != "amqps") || u.Hostname() == "" || u.User == nil || u.User.Username() == "" || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("invalid AMQP URI (explicit user and host required; query parameters unsupported)")
	}
	if !queuePattern.MatchString(c.Queue) || regexp.MustCompile(`\.dead$`).MatchString(c.Queue) {
		return errors.New("invalid or missing isolated MQ queue name")
	}
	return nil
}

type event struct {
	Version int    `json:"version"`
	ID      string `json:"event_id"`
}

func decodeEvent(body []byte) (string, bool) {
	if len(body) > 1024 {
		return "", false
	}
	var e event
	err := json.Unmarshal(body, &e)
	return e.ID, err == nil && e.Version == 1 && eventPattern.MatchString(e.ID)
}

type session struct {
	raw  net.Conn
	conn *amqp.Connection
	ch   *amqp.Channel
}

// v1.10.0 PublishWithContext does not honor the context. Closing our own
// underlying TCP connection interrupts blocked setup, publishes and ACKs.
// This connection belongs exclusively to one publisher or consumer.
func (s *session) guard(ctx context.Context) func() {
	stop := context.AfterFunc(ctx, func() { _ = s.raw.Close() })
	return func() { stop() }
}
func (s *session) close() { _ = s.raw.Close(); _ = s.conn.Close() }

func open(ctx context.Context, c Config) (*session, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	var raw net.Conn
	var stop func() bool
	conn, err := amqp.DialConfig(c.URL, amqp.Config{Heartbeat: 10 * time.Second, Dial: func(network, addr string) (net.Conn, error) {
		n, e := (&net.Dialer{}).DialContext(ctx, network, addr)
		if e != nil {
			return nil, e
		}
		raw = n
		stop = context.AfterFunc(ctx, func() { _ = n.Close() })
		return n, nil
	}})
	if stop != nil {
		defer stop()
	}
	if err != nil {
		if raw != nil {
			_ = raw.Close()
		}
		return nil, errors.New("AMQP connection failed")
	}
	s := &session{raw: raw, conn: conn}
	s.ch, err = conn.Channel()
	if err != nil {
		s.close()
		return nil, errors.New("AMQP channel failed")
	}
	// Fixed, versioned development topology. Use broker policies for
	// operational DLX changes in production rather than redeclaring queues.
	if _, err = s.ch.QueueDeclare(c.Queue+".dead", true, false, false, false, amqp.Table{"x-queue-type": "classic"}); err == nil {
		_, err = s.ch.QueueDeclare(c.Queue, true, false, false, false, amqp.Table{
			"x-queue-type": "classic", "x-dead-letter-exchange": "", "x-dead-letter-routing-key": c.Queue + ".dead",
		})
	}
	if err != nil || ctx.Err() != nil {
		s.close()
		return nil, errors.New("AMQP topology unavailable")
	}
	return s, nil
}

// Publisher is single-owner: one outbox relay calls Publish serially. A
// separate connection is used for the consumer to isolate flow control.
type Publisher struct {
	cfg      Config
	s        *session
	confirms <-chan amqp.Confirmation
	returns  <-chan amqp.Return
}

func NewPublisher(c Config) *Publisher { return &Publisher{cfg: c} }
func (p *Publisher) Close() {
	if p.s != nil {
		p.s.close()
		p.s = nil
	}
}

func (p *Publisher) connect(ctx context.Context) error {
	s, err := open(ctx, p.cfg)
	if err != nil {
		return err
	}
	done := s.guard(ctx)
	defer done()
	if err = s.ch.Confirm(false); err != nil {
		s.close()
		return errors.New("AMQP confirm setup failed")
	}
	p.s = s
	p.confirms = s.ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	p.returns = s.ch.NotifyReturn(make(chan amqp.Return, 1))
	return nil
}

func (p *Publisher) Publish(ctx context.Context, id string) (err error) {
	if !eventPattern.MatchString(id) {
		return errors.New("invalid outbox event ID")
	}
	if p.s != nil && p.s.ch.IsClosed() {
		p.Close()
	}
	if p.s == nil {
		if err = p.connect(ctx); err != nil {
			return err
		}
	}
	s := p.s
	defer func() {
		if err != nil {
			p.Close()
		}
	}()
	done := s.guard(ctx)
	defer done()
	seq := s.ch.GetNextPublishSeqNo()
	body, _ := json.Marshal(event{Version: 1, ID: id})
	err = s.ch.PublishWithContext(ctx, "", p.cfg.Queue, true, false, amqp.Publishing{
		ContentType: "application/json", DeliveryMode: amqp.Persistent, MessageId: id, Body: body,
	})
	if err != nil {
		return errors.New("AMQP publish failed")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.returns:
		return errors.New("AMQP mandatory publish returned")
	case c, ok := <-p.confirms:
		if !ok || !c.Ack || c.DeliveryTag != seq {
			return errors.New("AMQP confirmation missing or negative")
		}
		// RabbitMQ returns an unroutable mandatory publish before confirming
		// it. The buffered return may already be ready when select picks ACK.
		select {
		case <-p.returns:
			return errors.New("AMQP mandatory publish returned")
		default:
		}
		return nil
	}
}
