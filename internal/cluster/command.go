// Package cluster wires the pieces of a LogKV node together: the Raft module,
// the storage engine, and (via the api package) the client-facing server.
package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Op is the kind of operation a command performs.
type Op byte

const (
	OpPut    Op = 1
	OpDelete Op = 2
	OpGet    Op = 3 // reads go through the log too, so they are ordered with writes
)

func (o Op) String() string {
	switch o {
	case OpPut:
		return "put"
	case OpDelete:
		return "delete"
	case OpGet:
		return "get"
	}
	return fmt.Sprintf("op(%d)", byte(o))
}

// Command is what a client request becomes inside the Raft log.
//
// ClientID and Seq identify the request. A client sends increasing Seq values
// (1, 2, 3, ...) and retries a request with the SAME Seq, so the state machine
// can tell a retry from a new request and not apply it twice. An empty ClientID
// opts out of deduplication (useful for tools and tests).
type Command struct {
	Op       Op
	ClientID string
	Seq      uint64
	Key      []byte
	Value    []byte // Put only
}

// Wire format: op byte | uvarint len(ClientID) | ClientID | uvarint Seq |
// uvarint len(Key) | Key | Value (the rest of the bytes).
func (c Command) Encode() []byte {
	buf := make([]byte, 0, 1+binary.MaxVarintLen64*3+len(c.ClientID)+len(c.Key)+len(c.Value))
	buf = append(buf, byte(c.Op))
	buf = binary.AppendUvarint(buf, uint64(len(c.ClientID)))
	buf = append(buf, c.ClientID...)
	buf = binary.AppendUvarint(buf, c.Seq)
	buf = binary.AppendUvarint(buf, uint64(len(c.Key)))
	buf = append(buf, c.Key...)
	buf = append(buf, c.Value...)
	return buf
}

var errBadCommand = errors.New("cluster: malformed command")

// DecodeCommand parses the wire format. It reports malformed input as an error
// rather than panicking, since the bytes come out of a replicated log.
func DecodeCommand(data []byte) (Command, error) {
	var c Command
	if len(data) < 1 {
		return c, fmt.Errorf("%w: empty", errBadCommand)
	}
	c.Op = Op(data[0])
	if c.Op != OpPut && c.Op != OpDelete && c.Op != OpGet {
		return c, fmt.Errorf("%w: unknown operation %d", errBadCommand, data[0])
	}
	rest := data[1:]

	readBytes := func(what string) ([]byte, error) {
		n, used := binary.Uvarint(rest)
		if used <= 0 || n > uint64(len(rest)-used) {
			return nil, fmt.Errorf("%w: bad %s length", errBadCommand, what)
		}
		b := rest[used : used+int(n)]
		rest = rest[used+int(n):]
		return b, nil
	}

	id, err := readBytes("client id")
	if err != nil {
		return c, err
	}
	c.ClientID = string(id)

	seq, used := binary.Uvarint(rest)
	if used <= 0 {
		return c, fmt.Errorf("%w: bad sequence number", errBadCommand)
	}
	c.Seq = seq
	rest = rest[used:]

	if c.Key, err = readBytes("key"); err != nil {
		return c, err
	}
	if len(rest) > 0 {
		c.Value = rest
	}
	if c.Op != OpPut && len(c.Value) > 0 {
		return c, fmt.Errorf("%w: %s must not carry a value", errBadCommand, c.Op)
	}
	return c, nil
}

// Status is the first byte of a Result.
type Status byte

const (
	StatusOK       Status = 0
	StatusNotFound Status = 1 // Get of a missing key
	StatusInvalid  Status = 2 // the command itself was unacceptable; Value holds a message
	StatusStale    Status = 3 // the request's Seq is older than the client's latest
)

// Result is what applying a command produces. It is stored in the dedup table
// and returned to the client, so a retried request gets the original answer.
type Result struct {
	Status Status
	Value  []byte // Get: the value. Invalid: a message.
}

func (r Result) Encode() []byte { return append([]byte{byte(r.Status)}, r.Value...) }

func DecodeResult(data []byte) (Result, error) {
	if len(data) < 1 {
		return Result{}, errors.New("cluster: empty result")
	}
	r := Result{Status: Status(data[0])}
	if len(data) > 1 {
		r.Value = data[1:]
	}
	return r, nil
}
