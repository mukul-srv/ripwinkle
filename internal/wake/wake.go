// Package wake carries hints that runs changed, between the parts of one server
// and, through Redis, between servers. It carries no state: any message may be
// lost, and everything works without Redis, only later.
package wake

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const channel = "ripwinkle:events"

// Message says that a run changed. With a Queue, a run there may be claimable.
type Message struct {
	Queue  string `json:"queue,omitempty"`
	RunID  string `json:"run_id,omitempty"`
	Status string `json:"status,omitempty"`
	Call   bool   `json:"call,omitempty"` // the run asked for an HTTP call
}

type envelope struct {
	From string `json:"from"`
	Message
}

// Bus is safe for concurrent use.
type Bus struct {
	redis *redis.Client // nil: this server only
	id    string
	out   chan Message

	mu   sync.Mutex
	subs map[chan Message]bool
}

// New returns a bus. An empty URL means no Redis. It does not connect yet, so
// Redis may be down.
func New(url string) (*Bus, error) {
	b := &Bus{id: rand.Text(), out: make(chan Message, 1024), subs: map[chan Message]bool{}}
	if url == "" {
		return b, nil
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("redis URL: %w", err)
	}
	b.redis = redis.NewClient(opts)
	return b, nil
}

// Publish never blocks.
func (b *Bus) Publish(m Message) {
	b.deliver(m)
	if b.redis == nil {
		return
	}
	select {
	case b.out <- m:
	default: // Redis is slow or gone: the pollers still look every second
	}
}

func (b *Bus) deliver(m Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for c := range b.subs {
		select {
		case c <- m:
		default:
		}
	}
}

// Subscribe returns the messages from now on. A slow reader misses some.
func (b *Bus) Subscribe() (messages <-chan Message, stop func()) {
	c := make(chan Message, 256)
	b.mu.Lock()
	b.subs[c] = true
	b.mu.Unlock()
	return c, func() {
		b.mu.Lock()
		delete(b.subs, c)
		b.mu.Unlock()
	}
}

// Run moves messages through Redis until ctx ends.
func (b *Bus) Run(ctx context.Context) {
	if b.redis == nil {
		return
	}
	defer b.redis.Close()
	sub := b.redis.Subscribe(ctx, channel) // reconnects by itself
	defer sub.Close()
	in := sub.Channel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case m := <-b.out:
				data, _ := json.Marshal(envelope{b.id, m})
				c, cancel := context.WithTimeout(ctx, time.Second)
				_ = b.redis.Publish(c, channel, data).Err() // a lost hint costs only time
				cancel()
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-in:
			if !ok {
				return
			}
			var e envelope
			if json.Unmarshal([]byte(msg.Payload), &e) == nil && e.From != b.id {
				b.deliver(e.Message)
			}
		}
	}
}
