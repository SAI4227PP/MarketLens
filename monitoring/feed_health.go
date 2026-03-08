package monitoring

import (
	"sync"
	"time"
)

type FeedHealth struct {
	mu           sync.RWMutex
	lastEventMs  int64
	maxLagMillis int64
}

func NewFeedHealth(maxLagMillis int64) *FeedHealth {
	return &FeedHealth{maxLagMillis: maxLagMillis}
}

func (f *FeedHealth) MarkEvent(eventMs int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastEventMs = eventMs
}

func (f *FeedHealth) IsHealthy(now time.Time) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.lastEventMs == 0 {
		return false
	}
	return now.UTC().UnixMilli()-f.lastEventMs <= f.maxLagMillis
}
