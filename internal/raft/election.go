package raft

import (
	"context"
	"time"
)

// ticker checks the election timer a few times per timeout period.
func (n *Node) ticker() {
	t := time.NewTicker(n.cfg.tickInterval())
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
			n.mu.Lock()
			if n.checkLiveLocked() == nil && n.role != Leader && !time.Now().Before(n.electionDeadline) {
				n.startElectionLocked()
			}
			n.mu.Unlock()
		}
	}
}

// startElectionLocked turns this node into a candidate for a new term and asks
// every peer for a vote.
func (n *Node) startElectionLocked() {
	n.currentTerm++
	n.votedFor = n.cfg.ID
	n.leaderID = ""
	n.setRoleLocked(Candidate)
	// The new term and our own vote must be durable before anyone can learn of
	// them, otherwise a crash could let us vote for someone else in this term.
	if err := n.persistStateLocked(); err != nil {
		n.failLocked(err)
		return
	}
	n.resetElectionDeadlineLocked()

	votes := 1 // our own
	if votes >= n.cfg.quorum() {
		n.becomeLeaderLocked() // a cluster of one
		return
	}
	args := RequestVoteArgs{
		Term:         n.currentTerm,
		CandidateID:  n.cfg.ID,
		LastLogIndex: n.log.lastIndex(),
		LastLogTerm:  n.log.lastTerm(),
	}
	for _, peer := range n.others {
		peer := peer
		n.goLocked(func() { n.requestVoteFrom(peer, args, &votes) })
	}
}

// requestVoteFrom asks one peer for its vote and counts the answer. votes is
// shared by all of this election's goroutines and guarded by n.mu.
func (n *Node) requestVoteFrom(peer NodeID, args RequestVoteArgs, votes *int) {
	ctx, cancel := context.WithTimeout(n.ctx, n.cfg.rpcTimeout())
	defer cancel()
	reply, err := n.cfg.Transport.RequestVote(ctx, peer, args)
	if err != nil {
		return // treated like a lost message
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	// The reply may be late. Only count it if we are still the same candidate
	// in the same term that asked.
	if n.checkLiveLocked() != nil || n.role != Candidate || n.currentTerm != args.Term {
		return
	}
	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term)
		return
	}
	if !reply.Granted {
		return
	}
	*votes++
	if *votes >= n.cfg.quorum() {
		n.becomeLeaderLocked()
	}
}

// HandleRequestVote is the receiving side of RequestVote (Figure 2).
func (n *Node) HandleRequestVote(args RequestVoteArgs) (RequestVoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.checkLiveLocked(); err != nil {
		return RequestVoteReply{}, err
	}

	// A request from an old term is refused, and the reply tells the sender
	// the newer term so it can step down.
	if args.Term < n.currentTerm {
		return RequestVoteReply{Term: n.currentTerm}, nil
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term)
		if err := n.checkLiveLocked(); err != nil {
			return RequestVoteReply{}, err
		}
	}

	// Grant only if we have not voted for someone else in this term, and the
	// candidate's log is at least as up to date as ours. "Up to date" compares
	// the term of the last entry first, and only then the length of the log.
	canVote := n.votedFor == "" || n.votedFor == args.CandidateID
	if !canVote || !n.candidateUpToDateLocked(args) {
		return RequestVoteReply{Term: n.currentTerm}, nil
	}
	n.votedFor = args.CandidateID
	if err := n.persistStateLocked(); err != nil { // durable BEFORE the "yes" leaves
		n.failLocked(err)
		return RequestVoteReply{}, n.checkLiveLocked()
	}
	// Granting a vote is a sign of a live election, so give it time to finish.
	n.resetElectionDeadlineLocked()
	return RequestVoteReply{Term: n.currentTerm, Granted: true}, nil
}

func (n *Node) candidateUpToDateLocked(args RequestVoteArgs) bool {
	lastTerm, lastIndex := n.log.lastTerm(), n.log.lastIndex()
	if args.LastLogTerm != lastTerm {
		return args.LastLogTerm > lastTerm
	}
	return args.LastLogIndex >= lastIndex
}

// becomeLeaderLocked is called once a candidate holds a majority of votes.
func (n *Node) becomeLeaderLocked() {
	n.setRoleLocked(Leader)
	n.leaderID = n.cfg.ID
	n.nextIndex = map[NodeID]uint64{}
	n.matchIndex = map[NodeID]uint64{}
	n.kick = map[NodeID]chan struct{}{}
	for _, p := range n.others {
		n.nextIndex[p] = n.log.lastIndex() + 1
		n.matchIndex[p] = 0
	}

	// Append a no-op entry in the new term. A leader may only count replicas to
	// commit entries from its own term (Figure 8), so this entry is what lets
	// entries left over from earlier terms become committed.
	noop := Entry{Index: n.log.lastIndex() + 1, Term: n.currentTerm}
	if err := n.cfg.Persister.Append([]Entry{noop}); err != nil {
		n.failLocked(err)
		return
	}
	if err := n.log.append([]Entry{noop}); err != nil {
		n.failLocked(err)
		return
	}
	n.noopIndex = noop.Index

	n.advanceCommitLocked() // a cluster of one commits its no-op right away
	ctx, cancel := context.WithCancel(n.ctx)
	n.leaderCancel = cancel
	term := n.currentTerm
	for _, p := range n.others {
		p := p
		n.kick[p] = make(chan struct{}, 1)
		n.goLocked(func() { n.replicate(ctx, p, term) })
	}
}
