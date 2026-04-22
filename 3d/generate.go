package main

import (
	"fmt"
	"time"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func (s *server) handleGenerate(node *maelstrom.Node) maelstrom.HandlerFunc {
	type response struct {
		Type string `json:"type"`
		ID   string `json:"id"`
	}

	return func(msg maelstrom.Message) error {
		return node.Reply(msg, response{
			Type: "generate_ok",
			ID:   s.nextID(node),
		})
	}
}

func (s *server) nextID(node *maelstrom.Node) string {
	n := s.counter.Add(1)
	return fmt.Sprintf("%d-%s-%d", time.Now().Unix(), node.ID(), n)
}
