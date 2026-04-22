package main

import "sync"

type state struct {
	mu       sync.RWMutex
	messages map[int]struct{}
	peers    []string
	pendings map[string]map[int]struct{}
}

func newState() *state {
	return &state{
		messages: make(map[int]struct{}),
		pendings: make(map[string]map[int]struct{}),
	}
}

func (s *state) addMessage(message int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.messages[message]; ok {
		return false
	}
	s.messages[message] = struct{}{}
	return true
}

func (s *state) snapshotMessages() []int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]int, 0, len(s.messages))
	for m := range s.messages {
		result = append(result, m)
	}
	return result
}

func (s *state) setPeers(peers []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.peers = append([]string(nil), peers...)
	s.pendings = make(map[string]map[int]struct{}, len(s.peers))
	for _, peer := range s.peers {
		s.pendings[peer] = make(map[int]struct{})
	}
}

func (s *state) snapshotPeers() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return append([]string(nil), s.peers...)
}

func (s *state) enqueueForAll(message int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, pending := range s.pendings {
		pending[message] = struct{}{}
	}
}

func (s *state) enqueueForOthers(message int, except string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for peer, pending := range s.pendings {
		if peer == except {
			continue
		}
		pending[message] = struct{}{}
	}
}

func (s *state) pendingFor(peer string) []int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	pending := s.pendings[peer]
	result := make([]int, 0, len(pending))
	for p := range pending {
		result = append(result, p)
	}
	return result
}

func (s *state) ackPending(peer string, messages []int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, message := range messages {
		delete(s.pendings[peer], message)
	}
}
