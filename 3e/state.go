package main

import "sync"

type state struct {
	mu       sync.RWMutex
	messages map[int]struct{}
	peers    map[string]*peer
}

type peer struct {
	pending  map[int]struct{}
	inflight bool
}

func newState() *state {
	return &state{
		messages: make(map[int]struct{}),
		peers:    make(map[string]*peer),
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

	s.peers = make(map[string]*peer, len(peers))
	for _, peerID := range peers {
		s.peers[peerID] = &peer{
			pending: make(map[int]struct{}),
		}
	}
}

func (s *state) peerIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	peerIDs := make([]string, 0, len(s.peers))
	for peerID := range s.peers {
		peerIDs = append(peerIDs, peerID)
	}
	return peerIDs
}

func (s *state) enqueueForAll(message int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, peerEntry := range s.peers {
		peerEntry.pending[message] = struct{}{}
	}
}

func (s *state) enqueueForOthers(message int, except string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for peerID, peerEntry := range s.peers {
		if peerID == except {
			continue
		}
		peerEntry.pending[message] = struct{}{}
	}
}

func (s *state) claimFlush(peerID string) []int {
	s.mu.Lock()
	defer s.mu.Unlock()

	peerEntry, ok := s.peers[peerID]
	if !ok || peerEntry.inflight {
		return nil
	}

	if len(peerEntry.pending) == 0 {
		return nil
	}

	peerEntry.inflight = true

	result := make([]int, 0, len(peerEntry.pending))
	for message := range peerEntry.pending {
		result = append(result, message)
	}
	return result
}

func (s *state) completeFlush(peerID string, messages []int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	peerEntry, ok := s.peers[peerID]
	if !ok {
		return
	}

	for _, message := range messages {
		delete(peerEntry.pending, message)
	}
	peerEntry.inflight = false
}

func (s *state) abortFlush(peerID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	peerEntry, ok := s.peers[peerID]
	if !ok {
		return
	}
	peerEntry.inflight = false
}
