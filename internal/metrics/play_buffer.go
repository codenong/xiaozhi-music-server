package metrics

import (
	"context"
	"log"
	"strings"
	"sync"
	"time"

	"xiaozhi-music-server/internal/store"
)

type PlayBuffer struct {
	st      *store.Store
	mu      sync.Mutex
	pending map[string]store.PlayStatUpdate
	dedup   map[string]time.Time
	stopCh  chan struct{}
	doneCh  chan struct{}
}

func NewPlayBuffer(st *store.Store) *PlayBuffer {
	pb := &PlayBuffer{
		st:      st,
		pending: make(map[string]store.PlayStatUpdate),
		dedup:   make(map[string]time.Time),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	go pb.loop()
	return pb
}

// Record filters out partial Range seek requests and rapid duplicate hits from the same IP.
func (pb *PlayBuffer) Record(songID, clientIP, rangeHeader string) {
	if rangeHeader != "" && !strings.HasPrefix(rangeHeader, "bytes=0-") {
		return
	}

	now := time.Now()
	dedupKey := songID + "|" + clientIP

	pb.mu.Lock()
	if last, ok := pb.dedup[dedupKey]; ok && now.Sub(last) < 30*time.Second {
		pb.mu.Unlock()
		return
	}
	pb.dedup[dedupKey] = now

	cur := pb.pending[songID]
	cur.Delta++
	cur.LastPlayedAt = now
	pb.pending[songID] = cur
	pb.mu.Unlock()
}

func (pb *PlayBuffer) loop() {
	defer close(pb.doneCh)
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			pb.flush()
		case <-pb.stopCh:
			pb.flush()
			return
		}
	}
}

func (pb *PlayBuffer) flush() {
	now := time.Now()
	pb.mu.Lock()
	if len(pb.pending) == 0 && len(pb.dedup) == 0 {
		pb.mu.Unlock()
		return
	}
	batch := pb.pending
	pb.pending = make(map[string]store.PlayStatUpdate)

	for k, ts := range pb.dedup {
		if now.Sub(ts) > 60*time.Second {
			delete(pb.dedup, k)
		}
	}
	pb.mu.Unlock()

	if len(batch) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := pb.st.BatchIncrementPlayStats(ctx, batch); err != nil {
		log.Printf("[metrics] batch update play stats failed: %v", err)
		return
	}
	log.Printf("[metrics] flushed play_stats songs=%d", len(batch))
}

func (pb *PlayBuffer) Close() {
	close(pb.stopCh)
	<-pb.doneCh
}
