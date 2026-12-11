package cluster

import (
	"bytes"
	"errors"
	"testing"
)

func TestCommandRoundTrip(t *testing.T) {
	cases := map[string]Command{
		"put":                              {Op: OpPut, ClientID: "client-1", Seq: 7, Key: []byte("k"), Value: []byte("v")},
		"put empty value":                  {Op: OpPut, ClientID: "c", Seq: 1, Key: []byte("k")},
		"delete":                           {Op: OpDelete, ClientID: "c", Seq: 2, Key: []byte("k")},
		"get":                              {Op: OpGet, ClientID: "c", Seq: 3, Key: []byte("k")},
		"no client id":                     {Op: OpPut, Key: []byte("k"), Value: []byte("v")},
		"binary key and value":             {Op: OpPut, ClientID: "c", Seq: 1, Key: []byte{0, 255, 10, 13}, Value: []byte{0, 0, 1}},
		"huge sequence":                    {Op: OpGet, ClientID: "c", Seq: 1<<64 - 1, Key: []byte("k")},
		"long client id":                   {Op: OpPut, ClientID: string(bytes.Repeat([]byte("x"), 1000)), Seq: 1, Key: []byte("k"), Value: bytes.Repeat([]byte("v"), 100000)},
		"value with the bytes of a header": {Op: OpPut, ClientID: "c", Seq: 1, Key: []byte("k"), Value: Command{Op: OpDelete, Key: []byte("z")}.Encode()},
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			got, err := DecodeCommand(want.Encode())
			if err != nil {
				t.Fatalf("DecodeCommand: %v", err)
			}
			if got.Op != want.Op || got.ClientID != want.ClientID || got.Seq != want.Seq ||
				!bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("round trip changed the command:\n got  %+v\n want %+v", got, want)
			}
		})
	}
}

func TestDecodeRejectsMalformedInputWithoutPanicking(t *testing.T) {
	good := Command{Op: OpPut, ClientID: "client", Seq: 300, Key: []byte("key"), Value: []byte("value")}.Encode()

	// Every proper prefix that cuts into the header, id, seq or key must fail.
	// (A prefix that ends exactly inside the value is just a shorter valid value.)
	keyEnd := len(good) - len("value")
	for n := 0; n < keyEnd; n++ {
		if _, err := DecodeCommand(good[:n]); !errors.Is(err, errBadCommand) {
			t.Errorf("prefix of %d bytes: err = %v, want errBadCommand", n, err)
		}
	}

	bad := map[string][]byte{
		"empty":               {},
		"unknown op":          {99, 0, 0, 0},
		"op zero":             {0, 0, 0, 0},
		"id length too large": {byte(OpGet), 200, 1},
		"endless varint":      {byte(OpGet), 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80},
		"delete with a value": Command{Op: OpDelete, Key: []byte("k"), Value: []byte("v")}.Encode(),
		"get with a value":    Command{Op: OpGet, Key: []byte("k"), Value: []byte("v")}.Encode(),
	}
	for name, data := range bad {
		if _, err := DecodeCommand(data); !errors.Is(err, errBadCommand) {
			t.Errorf("%s: err = %v, want errBadCommand", name, err)
		}
	}
}

func TestResultRoundTrip(t *testing.T) {
	for _, want := range []Result{
		{Status: StatusOK},
		{Status: StatusOK, Value: []byte("value")},
		{Status: StatusNotFound},
		{Status: StatusInvalid, Value: []byte("why")},
		{Status: StatusStale},
	} {
		got, err := DecodeResult(want.Encode())
		if err != nil || got.Status != want.Status || !bytes.Equal(got.Value, want.Value) {
			t.Errorf("round trip of %+v gave %+v, %v", want, got, err)
		}
	}
	if _, err := DecodeResult(nil); err == nil {
		t.Error("an empty result should be an error")
	}
}
