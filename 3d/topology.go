package main

import (
	"encoding/json"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

func (s *server) handleTopology(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Type     string              `json:"type"`
		Topology map[string][]string `json:"topology"`
	}

	type response struct {
		Type string `json:"type"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		s.state.setPeers(req.Topology[node.ID()])

		return node.Reply(msg, response{
			Type: "topology_ok",
		})
	}
}
