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

		// Use a star rooted at n0 to keep the propagation diameter low enough for 3d.
		s.state.setPeers(starPeers(node))

		return node.Reply(msg, response{
			Type: "topology_ok",
		})
	}
}

func starPeers(node *maelstrom.Node) []string {
	if node.ID() != "n0" {
		return []string{"n0"}
	}

	peers := make([]string, 0, len(node.NodeIDs())-1)
	for _, id := range node.NodeIDs() {
		if id == node.ID() {
			continue
		}
		peers = append(peers, id)
	}
	return peers
}
