package main

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
)

// parseCommand reads ONE complete client command from the reader.
// Clients always send commands as a RESP array of bulk strings,
// e.g. "*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$3\r\nbob\r\n" -> ["SET", "name", "bob"].
func parseCommand(r *bufio.Reader) ([]string, error) {
	// First line must be the array header: *<count>
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("protocol error: expected '*', got %q", line)
	}
	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, fmt.Errorf("protocol error: bad array count %q", line[1:])
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		// Each item starts with a bulk-string header: $<length>
		header, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(header) == 0 || header[0] != '$' {
			return nil, fmt.Errorf("protocol error: expected '$', got %q", header)
		}
		length, err := strconv.Atoi(header[1:])
		if err != nil || length < 0 {
			return nil, fmt.Errorf("protocol error: bad bulk length %q", header[1:])
		}

		// Read exactly <length> data bytes plus the trailing \r\n.
		buf := make([]byte, length+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[length] != '\r' || buf[length+1] != '\n' {
			return nil, fmt.Errorf("protocol error: bulk string missing \\r\\n terminator")
		}

		args = append(args, string(buf[:length]))
	}

	return args, nil
}

// readLine reads up to the next '\n' and returns the line
// with its trailing "\r\n" stripped off.
func readLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return "", fmt.Errorf("protocol error: line not terminated by \\r\\n")
	}
	return line[:len(line)-2], nil
}

// --- Serializers: turn Go values into RESP bytes ready to Write ---

func serializeSimpleString(s string) []byte {
	return []byte("+" + s + "\r\n")
}

func serializeError(msg string) []byte {
	return []byte("-" + msg + "\r\n")
}

func serializeInteger(n int) []byte {
	return []byte(":" + strconv.Itoa(n) + "\r\n")
}

func serializeBulkString(s string) []byte {
	return []byte("$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n")
}

// serializeNullBulkString is Redis's "no such value" reply, e.g. GET on a missing key.
func serializeNullBulkString() []byte {
	return []byte("$-1\r\n")
}

// serializeArray joins already-serialized items under an array header.
func serializeArray(items [][]byte) []byte {
	out := []byte("*" + strconv.Itoa(len(items)) + "\r\n")
	for _, item := range items {
		out = append(out, item...)
	}
	return out
}
