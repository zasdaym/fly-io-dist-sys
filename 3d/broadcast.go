package main

import (
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func (s *server) handleBroadcast(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Type    string `json:"type"`
		Message int    `json:"message"`
	}

	type response struct {
		Type string `json:"type"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		if s.state.addMessage(req.Message) {
			s.state.enqueueForAll(req.Message)
		}

		return node.Reply(msg, response{Type: "broadcast_ok"})
	}
}

func (s *server) handleRead(node *maelstrom.Node) maelstrom.HandlerFunc {
	type response struct {
		Type     string `json:"type"`
		Messages []int  `json:"messages"`
	}

	return func(msg maelstrom.Message) error {
		return node.Reply(msg, response{
			Type:     "read_ok",
			Messages: s.state.snapshotMessages(),
		})
	}
}
