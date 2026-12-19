package services

import (
	"testing"
)

func TestShouldUseTrackCache(t *testing.T) {
	svc := &StreamService{}

	if !svc.shouldUseTrackCache("t1", 0) {
		t.Fatal("expected offset 0 to use track cache")
	}
	if !svc.shouldUseTrackCache("t1", 512*1024) {
		t.Fatal("expected opening range <= 512 KiB to use track cache")
	}
	if svc.shouldUseTrackCache("t1", 5*1024*1024) {
		t.Fatal("expected uncached high-offset seek to bypass track cache")
	}

	dl := &trackDownload{written: 1024 * 1024}
	svc.inflight.Store("t1", dl)
	if !svc.shouldUseTrackCache("t1", 2*1024*1024) {
		t.Fatal("expected sequential chunk near inflight write offset to reuse track cache")
	}

	dl.mu.Lock()
	dl.canceled = true
	dl.mu.Unlock()
	if svc.shouldUseTrackCache("t1", 2*1024*1024) {
		t.Fatal("expected canceled inflight download not to use track cache")
	}
}

func TestNextWarmTrackID(t *testing.T) {
	svc := NewPartyService(testPartyConfig())
	p := &party{
		playback: &partyPlayback{
			QueueIndex: 0,
			Queue: []*partyTrack{
				{VideoID: "track-0"},
				{VideoID: "track-1"},
			},
		},
	}

	for _, action := range []string{actionSetTrack, actionQueueMove, actionQueueRemove} {
		if got := svc.nextWarmTrackID(p, action); got != "track-1" {
			t.Fatalf("nextWarmTrackID(%q) = %q, want %q", action, got, "track-1")
		}
	}
	if got := svc.nextWarmTrackID(p, actionPlay); got != "" {
		t.Fatalf("nextWarmTrackID(%q) = %q, want empty", actionPlay, got)
	}

	p.playback.QueueIndex = 1
	if got := svc.nextWarmTrackID(p, actionNext); got != "" {
		t.Fatalf("expected empty warm track at end of queue, got %q", got)
	}
}
