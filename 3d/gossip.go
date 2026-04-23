package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type gossipRequest struct {
	Type     string `json:"type"`
	Messages []int  `json:"messages"`
}

type gossipResponse struct {
	Type string `json:"type"`
}

const (
	gossipRetryInterval = 150 * time.Millisecond
	gossipRPCTimeout    = 250 * time.Millisecond
)

func (s *server) handleGossip(node *maelstrom.Node) maelstrom.HandlerFunc {
	return func(msg maelstrom.Message) error {
		var req gossipRequest
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		var hasNewMessages bool
		for _, message := range req.Messages {
			if s.propagateMessage(message, msg.Src) {
				hasNewMessages = true
			}
		}

		if hasNewMessages {
			go s.flushPendingAll(node)
		}

		return node.Reply(msg, gossipResponse{Type: "gossip_ok"})
	}
}

func (s *server) gossipLoop(node *maelstrom.Node) {
	ticker := time.NewTicker(gossipRetryInterval)
	defer ticker.Stop()

	for range ticker.C {
		// Immediate flush handles the fast path; the ticker retries anything left pending.
		s.flushPendingAll(node)
	}
}

func (s *server) flushPendingAll(node *maelstrom.Node) {
	for _, peerID := range s.state.peerIDs() {
		messages := s.state.claimFlush(peerID)
		if len(messages) == 0 {
			continue
		}
		go s.flushPeer(node, peerID, messages)
	}
}

func (s *server) flushPeer(node *maelstrom.Node, peerID string, messages []int) {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), gossipRPCTimeout)
		_, err := node.SyncRPC(ctx, peerID, gossipRequest{
			Type:     "gossip",
			Messages: messages,
		})
		cancel()
		if err != nil {
			s.state.abortFlush(peerID)
			slog.Warn("gossip send", "peer", peerID, "err", err)
			return
		}

		s.state.completeFlush(peerID, messages)
		messages = s.state.claimFlush(peerID)
		if len(messages) == 0 {
			return
		}
	}
}
