package main

import (
	"testing"

	"logkv/internal/raft"
)

func TestParsePeers(t *testing.T) {
	got, err := parsePeers("n1=http://a:1, n2=https://b:2")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["n1"] != "http://a:1" || got["n2"] != "https://b:2" {
		t.Errorf("got %v", got)
	}
	var _ map[raft.NodeID]string = got
}

func TestParsePeersRejectsBadInput(t *testing.T) {
	for _, in := range []string{"", "  ", "n1", "n1=", "=http://a", "n1=a:1", "n1=http://a,n1=http://b"} {
		if _, err := parsePeers(in); err == nil {
			t.Errorf("parsePeers(%q) should fail", in)
		}
	}
}

func TestRunRequiresPeersAndID(t *testing.T) {
	if err := run([]string{"-id", "n1"}); err == nil {
		t.Error("missing -peers should fail")
	}
	if err := run([]string{"-peers", "n1=http://localhost:1", "-data", t.TempDir()}); err == nil {
		t.Error("missing -id should fail")
	}
}
