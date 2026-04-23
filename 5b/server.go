package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	maelstrom "github.com/jepsen-io/maelstrom/demo/go"
)

type server struct {
	kv *maelstrom.KV
}

func (s *server) readIntOrDefault(ctx context.Context, key string, def int) (int, error) {
	value, err := s.kv.ReadInt(ctx, key)
	if rpcErr, ok := errors.AsType[*maelstrom.RPCError](err); ok && rpcErr.Code == maelstrom.KeyDoesNotExist {
		return def, nil
	}
	if err != nil {
		return 0, err
	}
	return value, nil
}

func (s *server) compareAndSwapOrRetry(ctx context.Context, key string, old, new int) (bool, error) {
	err := s.kv.CompareAndSwap(ctx, key, old, new, true)
	if rpcErr, ok := errors.AsType[*maelstrom.RPCError](err); ok && rpcErr.Code == maelstrom.PreconditionFailed {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return false, nil
}

func headKey(key string) string {
	return fmt.Sprintf("head:%s", key)
}

func msgKey(key string, offset int) string {
	return fmt.Sprintf("msg:%s:%d", key, offset)
}

func commitKey(key string) string {
	return fmt.Sprintf("commit:%s", key)
}

func (s *server) handleSend(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Key string `json:"key"`
		Msg int    `json:"msg"`
	}

	type response struct {
		Type   string `json:"type"`
		Offset int    `json:"offset"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		for {
			head, err := s.readIntOrDefault(context.Background(), headKey(req.Key), 0)
			if err != nil {
				return err
			}

			retry, err := s.compareAndSwapOrRetry(context.Background(), headKey(req.Key), head, head+1)
			if err != nil {
				return err
			}
			if retry {
				continue
			}

			if err := s.kv.Write(context.Background(), msgKey(req.Key, head), req.Msg); err != nil {
				return err
			}

			return node.Reply(msg, response{Type: "send_ok", Offset: head})
		}
	}
}

func (s *server) handlePoll(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Offsets map[string]int `json:"offsets"`
	}

	type response struct {
		Type string              `json:"type"`
		Msgs map[string][][2]int `json:"msgs"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		result := make(map[string][][2]int)
		for key, offset := range req.Offsets {
			head, err := s.readIntOrDefault(context.Background(), headKey(key), 0)
			if err != nil {
				return err
			}

			var entries [][2]int
			for i := offset; i < head; i++ {
				value, err := s.kv.ReadInt(context.Background(), msgKey(key, i))
				if rpcErr, ok := errors.AsType[*maelstrom.RPCError](err); ok && rpcErr.Code == maelstrom.KeyDoesNotExist {
					continue
				}
				if err != nil {
					return err
				}

				entries = append(entries, [2]int{i, value})
			}
			result[key] = entries
		}

		return node.Reply(msg, response{Type: "poll_ok", Msgs: result})
	}
}

func (s *server) handleCommitOffsets(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Offsets map[string]int `json:"offsets"`
	}

	type response struct {
		Type string `json:"type"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		for key, offset := range req.Offsets {
			for {
				current, err := s.readIntOrDefault(context.Background(), commitKey(key), -1)
				if err != nil {
					return err
				}

				if current >= offset {
					break
				}

				retry, err := s.compareAndSwapOrRetry(context.Background(), commitKey(key), current, offset)
				if err != nil {
					return err
				}
				if retry {
					continue
				}
				break
			}
		}

		return node.Reply(msg, response{Type: "commit_offsets_ok"})
	}
}

func (s *server) handleListCommittedOffsets(node *maelstrom.Node) maelstrom.HandlerFunc {
	type request struct {
		Keys []string `json:"keys"`
	}

	type response struct {
		Type    string         `json:"type"`
		Offsets map[string]int `json:"offsets"`
	}

	return func(msg maelstrom.Message) error {
		var req request
		if err := json.Unmarshal(msg.Body, &req); err != nil {
			return err
		}

		result := make(map[string]int)
		for _, key := range req.Keys {
			offset, err := s.readIntOrDefault(context.Background(), commitKey(key), -1)
			if err != nil {
				return err
			}
			if offset == -1 {
				continue
			}

			result[key] = offset
		}

		return node.Reply(msg, response{Type: "list_committed_offsets_ok", Offsets: result})
	}
}
