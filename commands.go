package main

import (
	"strconv"
	"strings"
	"time"
)

// A commandHandler takes the parsed args (args[0] is the command name)
// and returns the RESP-encoded reply to send back.
type commandHandler func(store *Store, args []string) []byte

// commands is the dispatch table: command name -> handler.
// Adding a new command = one small function + one line here.
var commands = map[string]commandHandler{
	"PING":    cmdPing,
	"ECHO":    cmdEcho,
	"SET":     cmdSet,
	"GET":     cmdGet,
	"DEL":     cmdDel,
	"EXISTS":  cmdExists,
	"EXPIRE":  cmdExpire,
	"TTL":     cmdTTL,
	"PERSIST": cmdPersist,
	"LPUSH":   cmdLPush,
	"RPUSH":   cmdRPush,
	"LPOP":    cmdLPop,
	"RPOP":    cmdRPop,
	"LRANGE":  cmdLRange,
}

// handleCommand looks up the command and runs it.
func handleCommand(store *Store, args []string) []byte {
	handler, ok := commands[strings.ToUpper(args[0])]
	if !ok {
		return serializeError("ERR unknown command '" + args[0] + "'")
	}
	return handler(store, args)
}

// PING -> +PONG. PING with a message echoes it back.
func cmdPing(store *Store, args []string) []byte {
	if len(args) >= 2 {
		return serializeBulkString(args[1])
	}
	return serializeSimpleString("PONG")
}

func cmdEcho(store *Store, args []string) []byte {
	if len(args) != 2 {
		return wrongArgs("echo")
	}
	return serializeBulkString(args[1])
}

// cmdSet supports plain "SET key value" and "SET key value EX seconds".
func cmdSet(store *Store, args []string) []byte {
	switch {
	case len(args) == 3:
		store.Set(args[1], args[2])
		return serializeSimpleString("OK")

	case len(args) == 5 && strings.ToUpper(args[3]) == "EX":
		seconds, err := strconv.Atoi(args[4])
		if err != nil || seconds <= 0 {
			return serializeError("ERR invalid expire time in 'set' command")
		}
		store.SetWithTTL(args[1], args[2], time.Duration(seconds)*time.Second)
		return serializeSimpleString("OK")

	default:
		return serializeError("ERR syntax error")
	}
}

func cmdGet(store *Store, args []string) []byte {
	if len(args) != 2 {
		return wrongArgs("get")
	}
	value, ok, err := store.Get(args[1])
	if err != nil {
		return serializeError(err.Error())
	}
	if !ok {
		return serializeNullBulkString()
	}
	return serializeBulkString(value)
}

func cmdLPush(store *Store, args []string) []byte {
	if len(args) < 3 {
		return wrongArgs("lpush")
	}
	length, err := store.LPush(args[1], args[2:]...)
	if err != nil {
		return serializeError(err.Error())
	}
	return serializeInteger(length)
}

func cmdRPush(store *Store, args []string) []byte {
	if len(args) < 3 {
		return wrongArgs("rpush")
	}
	length, err := store.RPush(args[1], args[2:]...)
	if err != nil {
		return serializeError(err.Error())
	}
	return serializeInteger(length)
}

func cmdLPop(store *Store, args []string) []byte {
	if len(args) != 2 {
		return wrongArgs("lpop")
	}
	value, ok, err := store.LPop(args[1])
	if err != nil {
		return serializeError(err.Error())
	}
	if !ok {
		return serializeNullBulkString()
	}
	return serializeBulkString(value)
}

func cmdRPop(store *Store, args []string) []byte {
	if len(args) != 2 {
		return wrongArgs("rpop")
	}
	value, ok, err := store.RPop(args[1])
	if err != nil {
		return serializeError(err.Error())
	}
	if !ok {
		return serializeNullBulkString()
	}
	return serializeBulkString(value)
}

func cmdLRange(store *Store, args []string) []byte {
	if len(args) != 4 {
		return wrongArgs("lrange")
	}
	start, err1 := strconv.Atoi(args[2])
	stop, err2 := strconv.Atoi(args[3])
	if err1 != nil || err2 != nil {
		return serializeError("ERR value is not an integer or out of range")
	}
	values, err := store.LRange(args[1], start, stop)
	if err != nil {
		return serializeError(err.Error())
	}
	items := make([][]byte, len(values))
	for i, v := range values {
		items[i] = serializeBulkString(v)
	}
	return serializeArray(items)
}

func cmdDel(store *Store, args []string) []byte {
	if len(args) < 2 {
		return wrongArgs("del")
	}
	return serializeInteger(store.Del(args[1:]...))
}

func cmdExists(store *Store, args []string) []byte {
	if len(args) < 2 {
		return wrongArgs("exists")
	}
	return serializeInteger(store.Exists(args[1:]...))
}

func cmdExpire(store *Store, args []string) []byte {
	if len(args) != 3 {
		return wrongArgs("expire")
	}
	seconds, err := strconv.Atoi(args[2])
	if err != nil {
		return serializeError("ERR value is not an integer or out of range")
	}
	return serializeBool(store.Expire(args[1], time.Duration(seconds)*time.Second))
}

func cmdTTL(store *Store, args []string) []byte {
	if len(args) != 2 {
		return wrongArgs("ttl")
	}
	return serializeInteger(store.TTL(args[1]))
}

func cmdPersist(store *Store, args []string) []byte {
	if len(args) != 2 {
		return wrongArgs("persist")
	}
	return serializeBool(store.Persist(args[1]))
}

// wrongArgs builds the standard Redis arity error.
func wrongArgs(cmd string) []byte {
	return serializeError("ERR wrong number of arguments for '" + cmd + "' command")
}

// serializeBool encodes Redis's yes/no integer replies (:1 / :0).
func serializeBool(b bool) []byte {
	if b {
		return serializeInteger(1)
	}
	return serializeInteger(0)
}
