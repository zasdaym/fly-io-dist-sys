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

func (s *server) handleGossip(node *maelstrom.Node) maelstrom.HandlerFunc {
	return func(msg maelstrom.Message) error {
		var req gossipRequest
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		for _, message := range req.Messages {
			if s.state.addMessage(message) {
				s.state.enqueueForOthers(message, msg.Src)
			}
		}

		return node.Reply(msg, gossipResponse{Type: "gossip_ok"})
	}
}

func (s *server) gossipLoop(node *maelstrom.Node) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {
		for _, peer := range s.state.snapshotPeers() {
			pending := s.state.pendingFor(peer)
			if len(pending) == 0 {
				continue
			}

			go func(peer string, messages []int) {
				_, err := node.SyncRPC(context.Background(), peer, gossipRequest{
					Type:     "gossip",
					Messages: messages,
				})
				if err != nil {
					slog.Warn("gossip send", "peer", peer, "err", err)
					return
				}

				s.state.ackPending(peer, messages)
			}(peer, pending)
		}
	}
}
