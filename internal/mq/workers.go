package mq

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"github.com/Vdebu/PulseIM/internal/chat"
)

const maxWorkers = 8

type Workers struct {
	Relays    int
	Consumers int
}

func (w Workers) Validate() error {
	if w.Relays < 1 || w.Relays > maxWorkers || w.Consumers < 1 || w.Consumers > maxWorkers {
		return fmt.Errorf("MQ worker counts must be between 1 and %d", maxWorkers)
	}
	return nil
}

// ParseWorkers caps the number of connections and concurrent SQL work.
// Each worker owns its own AMQP connection/channel; publisher confirms and
// delivery tags are never shared across workers.
func ParseWorkers(relays, consumers string) (Workers, error) {
	w := Workers{Relays: 4, Consumers: 4}
	var err error
	if relays != "" {
		w.Relays, err = strconv.Atoi(relays)
		if err != nil {
			return Workers{}, errors.New("invalid PULSE_MQ_RELAY_WORKERS")
		}
	}
	if consumers != "" {
		w.Consumers, err = strconv.Atoi(consumers)
		if err != nil {
			return Workers{}, errors.New("invalid PULSE_MQ_CONSUMER_WORKERS")
		}
	}
	return w, w.Validate()
}

// RunDelivery runs one gateway's bounded pool until cancellation. A separate
// publisher per relay preserves one outstanding mandatory publish/confirm.
func RunDelivery(ctx context.Context, c Config, w Workers, store chat.OutboxStore, handle Handler, metrics *chat.DeliveryMetrics) error {
	if err := w.Validate(); err != nil {
		return err
	}
	if err := c.Validate(); err != nil {
		return err
	}
	metrics.ConfigureWorkers(w.Relays, w.Consumers)
	var wg sync.WaitGroup
	wg.Add(w.Relays + 1)
	for range w.Relays {
		go func() {
			defer wg.Done()
			pub := NewPublisher(c)
			defer pub.Close()
			chat.RunOutboxObserved(ctx, store, pub, metrics)
		}()
	}
	go func() {
		defer wg.Done()
		runConsumerPool(ctx, c, w.Consumers, handle, metrics)
	}()
	wg.Wait()
	return nil
}
