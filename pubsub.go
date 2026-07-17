package main

import (
	"bufio"
	"net"
	"strings"
	"sync"
)

// pubsubMessage is one published message on its way to a subscriber.
type pubsubMessage struct {
	channel string
	payload string
}

// PubSub routes PUBLISHed messages to subscribers. Each subscribing
// connection owns one Go channel; subscribing registers that Go channel
// under the Redis channel name.
type PubSub struct {
	mu   sync.RWMutex
	subs map[string]map[chan pubsubMessage]bool
}

func NewPubSub() *PubSub {
	return &PubSub{subs: make(map[string]map[chan pubsubMessage]bool)}
}

func (p *PubSub) Subscribe(channel string, ch chan pubsubMessage) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.subs[channel] == nil {
		p.subs[channel] = make(map[chan pubsubMessage]bool)
	}
	p.subs[channel][ch] = true
}

func (p *PubSub) Unsubscribe(channel string, ch chan pubsubMessage) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.subs[channel], ch)
	if len(p.subs[channel]) == 0 {
		delete(p.subs, channel)
	}
}

// Publish hands the message to every subscriber of the channel and
// returns how many received it. The send is non-blocking: a subscriber
// whose buffer is full just misses out — a slow client must never be
// able to freeze the publisher (and everyone behind it).
func (p *PubSub) Publish(channel, payload string) int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	delivered := 0
	for ch := range p.subs[channel] {
		select {
		case ch <- pubsubMessage{channel: channel, payload: payload}:
			delivered++
		default:
		}
	}
	return delivered
}

// runSubscriber takes over a connection that called SUBSCRIBE.
// It returns nil if the client unsubscribed from everything (so the
// caller resumes normal command mode), or the read error when the
// client disconnected.
func runSubscriber(conn net.Conn, reader *bufio.Reader, pubsub *PubSub, channels []string) error {
	// The mailbox: all messages for this client, whatever Redis channel
	// they were published on, arrive here. Buffered so a short burst
	// doesn't make publishers drop messages.
	msgs := make(chan pubsubMessage, 64)
	subscribed := make(map[string]bool)

	// Two goroutines write to this socket (command replies here, pushed
	// messages in the pump below); the mutex keeps the writes whole so
	// two replies can never interleave mid-bytes.
	var writeMu sync.Mutex
	write := func(b []byte) {
		writeMu.Lock()
		defer writeMu.Unlock()
		conn.Write(b)
	}

	// The pump: sits waiting on the mailbox and pushes each message out
	// to the socket the moment it lands. This is the "push" half of pub/sub.
	done := make(chan bool)
	go func() {
		for {
			select {
			case m := <-msgs:
				write(serializeArray([][]byte{
					serializeBulkString("message"),
					serializeBulkString(m.channel),
					serializeBulkString(m.payload),
				}))
			case <-done:
				return
			}
		}
	}()
	defer close(done)

	// However we leave (unsubscribe or disconnect), detach from every
	// channel so publishers stop delivering to a dead mailbox.
	// Defers run last-registered-first: detach happens before the pump stops.
	defer func() {
		for c := range subscribed {
			pubsub.Unsubscribe(c, msgs)
		}
	}()

	subscribe := func(names []string) {
		for _, c := range names {
			if !subscribed[c] {
				subscribed[c] = true
				pubsub.Subscribe(c, msgs)
			}
			write(serializeArray([][]byte{
				serializeBulkString("subscribe"),
				serializeBulkString(c),
				serializeInteger(len(subscribed)),
			}))
		}
	}

	unsubscribe := func(names []string) {
		if len(names) == 0 { // bare UNSUBSCRIBE means "from everything"
			for c := range subscribed {
				names = append(names, c)
			}
		}
		for _, c := range names {
			if subscribed[c] {
				delete(subscribed, c)
				pubsub.Unsubscribe(c, msgs)
			}
			write(serializeArray([][]byte{
				serializeBulkString("unsubscribe"),
				serializeBulkString(c),
				serializeInteger(len(subscribed)),
			}))
		}
	}

	subscribe(channels)

	// Keep reading commands: in subscribe mode Redis only allows these.
	for {
		args, err := parseCommand(reader)
		if err != nil {
			return err
		}
		if len(args) == 0 {
			continue
		}
		switch strings.ToUpper(args[0]) {
		case "SUBSCRIBE":
			if len(args) < 2 {
				write(wrongArgs("subscribe"))
				continue
			}
			subscribe(args[1:])
		case "UNSUBSCRIBE":
			unsubscribe(args[1:])
			if len(subscribed) == 0 {
				return nil
			}
		case "PING":
			write(serializeSimpleString("PONG"))
		default:
			write(serializeError("ERR Can't execute '" + strings.ToLower(args[0]) +
				"': only SUBSCRIBE / UNSUBSCRIBE / PING are allowed in this context"))
		}
	}
}
