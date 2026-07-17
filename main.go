package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
)

func main() {
	// Start listening for TCP connections on port 6379 (the real Redis port).
	listener, err := net.Listen("tcp", ":6379")
	if err != nil {
		fmt.Println("Failed to start server:", err)
		os.Exit(1)
	}
	defer listener.Close()

	fmt.Println("MiniRedis listening on port 6379...")

	// One store and one pub/sub router shared by ALL connections —
	// this is why both need mutexes.
	store := NewStore()
	pubsub := NewPubSub()

	for {
		// Wait here until a new client connects.
		conn, err := listener.Accept()
		if err != nil {
			fmt.Println("Failed to accept connection:", err)
			continue
		}

		fmt.Println("New client connected:", conn.RemoteAddr())

		// Handle this client in its own goroutine so the loop
		// can immediately go back to accepting the next client.
		go handleConnection(conn, store, pubsub)
	}
}

func handleConnection(conn net.Conn, store *Store, pubsub *PubSub) {
	defer conn.Close()

	reader := bufio.NewReader(conn)
	for {
		args, err := parseCommand(reader)
		if err != nil {
			if err != io.EOF {
				fmt.Println("Parse error from", conn.RemoteAddr(), ":", err)
				conn.Write(serializeError("ERR " + err.Error()))
			} else {
				fmt.Println("Client disconnected:", conn.RemoteAddr())
			}
			return
		}
		if len(args) == 0 {
			continue
		}

		if !serveCommand(conn, reader, store, pubsub, args) {
			fmt.Println("Client disconnected:", conn.RemoteAddr())
			return
		}
	}
}

// serveCommand routes one command and reports whether the connection
// should stay open. SUBSCRIBE and PUBLISH belong to the messaging layer,
// not the store, so they are dispatched here instead of the command table.
func serveCommand(conn net.Conn, reader *bufio.Reader, store *Store, pubsub *PubSub, args []string) bool {
	switch strings.ToUpper(args[0]) {
	case "SUBSCRIBE":
		if len(args) < 2 {
			conn.Write(wrongArgs("subscribe"))
			return true
		}
		// runSubscriber owns the connection until the client
		// unsubscribes from everything (nil) or disconnects (error).
		return runSubscriber(conn, reader, pubsub, args[1:]) == nil
	case "PUBLISH":
		if len(args) != 3 {
			conn.Write(wrongArgs("publish"))
			return true
		}
		conn.Write(serializeInteger(pubsub.Publish(args[1], args[2])))
	default:
		conn.Write(handleCommand(store, args))
	}
	return true
}
