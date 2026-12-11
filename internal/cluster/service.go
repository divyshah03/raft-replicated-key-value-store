package cluster

import (
	"context"
	"fmt"

	"logkv/internal/api"
	"logkv/internal/raft"
)

// service adapts a Raft node to the api.Backend interface: it turns an HTTP-level
// request into a replicated command, waits for it to be applied, and turns the
// state machine's answer back into an api.Response.
type service struct {
	node *raft.Node
}

var _ api.Backend = (*service)(nil)

func (s *service) Status() raft.Status { return s.node.Status() }

func (s *service) Execute(ctx context.Context, req api.Request) (api.Response, error) {
	cmd := Command{ClientID: req.ClientID, Seq: req.Seq, Key: req.Key, Value: req.Value}
	switch req.Op {
	case api.OpPut:
		cmd.Op = OpPut
	case api.OpDelete:
		cmd.Op = OpDelete
	case api.OpGet:
		cmd.Op = OpGet
	default:
		return api.Response{}, fmt.Errorf("cluster: unknown api operation %d", req.Op)
	}

	// Submit returns once the command is committed AND applied on this node. If
	// this node is not the leader it fails at once with a NotLeaderError.
	data, err := s.node.Submit(ctx, cmd.Encode())
	if err != nil {
		return api.Response{}, err
	}
	res, err := DecodeResult(data)
	if err != nil {
		return api.Response{}, err
	}
	switch res.Status {
	case StatusOK:
		return api.Response{Status: api.StatusOK, Value: res.Value}, nil
	case StatusNotFound:
		return api.Response{Status: api.StatusNotFound}, nil
	case StatusInvalid:
		return api.Response{Status: api.StatusInvalid, Message: string(res.Value)}, nil
	case StatusStale:
		return api.Response{Status: api.StatusStale, Message: string(res.Value)}, nil
	}
	return api.Response{}, fmt.Errorf("cluster: unknown result status %d", res.Status)
}
