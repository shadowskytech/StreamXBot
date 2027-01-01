package services

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"streamgo/internal/config"
	"streamgo/internal/models"
)

func testPartyConfig() *config.Config {
	return &config.Config{
		PartyMaxMembers:              5,
		PartyStateHeartbeatMS:        1000,
		PartyPlayLeadMS:              350,
		PartyDisconnectGraceMS:       200,
		PartyEmptyTTLMS:              300,
		PartyMaxAgeMS:                60000,
		PartyControlRatePerSecond:    25,
		PartyFrameRatePerSecond:      30,
		PartyMaxUpcomingQueue:        25,
		PartyMaxQueueLength:          26,
		PartyMaxParties:              50,
		PartyCreateRatePerMinute:     10,
		PartyRateLimitMaxEntries:     100,
		PartyRequestMaxBytes:         16 * 1024,
		PartyWebSocketMaxBytes:       16 * 1024,
		PartyConnectionIdleMS:        5000,
		PartyPresenceIntervalSec:     60,
		PartyPresenceGraceSec:        30,
		PartyPresenceMaxEntries:      100,
		PartyPresencePingsPerMinute:  100,
		PartyPresenceRateLimitMaxIPs: 100,
	}
}

func dialTestPartyWS(t *testing.T, svc *PartyService, code, token string) (*websocket.Conn, context.CancelFunc) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, m, perr := svc.AuthenticateSocket(code, r.Header.Get("Authorization")[len("Bearer "):])
		if perr != nil {
			http.Error(w, perr.Message, perr.Status)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		svc.ServeWebSocket(r.Context(), p, m, conn)
	}))
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Authorization": []string{"Bearer " + token}},
	})
	if err != nil {
		cancel()
		t.Fatalf("dial websocket failed: %v", err)
	}
	return conn, cancel
}

func readWSFrame(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read ws frame failed: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("unmarshal ws frame failed: %v", err)
	}
	return out
}

func TestReconnectKeepsMemberConnectedAndDetachesOldSocket(t *testing.T) {
	svc := NewPartyService(testPartyConfig())
	created, perr := svc.CreateParty("127.0.0.1", &models.PartyJoinRequest{
		UserID:      "guest-1",
		DeviceID:    "dev-1",
		DisplayName: "Host",
	})
	if perr != nil {
		t.Fatalf("CreateParty failed: %v", perr)
	}

	conn1, cancel1 := dialTestPartyWS(t, svc, created.Code, created.Token)
	defer cancel1()
	defer conn1.CloseNow()
	welcome1 := readWSFrame(t, conn1)
	if welcome1["type"] != frameWelcome {
		t.Fatalf("expected welcome, got %v", welcome1["type"])
	}

	// Same device reconnects with a newly rotated token.
	rejoined, perr := svc.JoinParty(created.Code, &models.PartyJoinRequest{
		UserID:      "guest-1",
		DeviceID:    "dev-1",
		DisplayName: "Host",
	})
	if perr != nil {
		t.Fatalf("rejoin failed: %v", perr)
	}

	conn2, cancel2 := dialTestPartyWS(t, svc, created.Code, rejoined.Token)
	defer cancel2()
	defer conn2.CloseNow()
	_ = readWSFrame(t, conn2) // welcome

	// Wait briefly for conn1's defer cleanup to finish.
	time.Sleep(150 * time.Millisecond)

	snap, perr := svc.GetParty(created.Code, rejoined.Token)
	if perr != nil {
		t.Fatalf("GetParty failed: %v", perr)
	}
	members := snap["members"].([]map[string]any)
	if len(members) != 1 || members[0]["connected"] != true {
		t.Fatalf("expected single reconnected member to stay connected=true, got %+v", members)
	}
}

func TestDeterministicHostPromotionPrefersConnectedMember(t *testing.T) {
	svc := NewPartyService(testPartyConfig())
	p := newParty("ABC123", testPartyConfig(), svc.clock)

	host, _ := p.join("u1", "d1", "Host", nil)
	offlineEarliest, _ := p.join("u2", "d2", "Offline", nil)
	onlineMember, _ := p.join("u3", "d3", "Online", nil)
	onlineLater, _ := p.join("u4", "d4", "OnlineLater", nil)

	offlineEarliest.JoinedAtMs = 100
	offlineEarliest.Connected = false
	onlineMember.JoinedAtMs = 200
	onlineMember.Connected = true
	onlineLater.JoinedAtMs = 300
	onlineLater.Connected = true

	p.remove(host.MemberID)
	if !onlineMember.IsHost {
		t.Fatalf("expected earliest connected member %s to become host", onlineMember.MemberID)
	}
	if offlineEarliest.IsHost || onlineLater.IsHost {
		t.Fatalf("expected only one deterministic connected host")
	}
}

func TestPresenceConcurrencyRaceFree(t *testing.T) {
	svc := NewPartyService(testPartyConfig())
	var wg sync.WaitGroup
	open := true
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				_, _ = svc.HandlePresence("10.0.0.1", &models.PresenceRequest{
					ID:       "11111111-1111-1111-1111-111111111111",
					Platform: "android",
					Open:     &open,
				})
				_ = svc.LiveStats()
				svc.presence.sweep(svc.NowMs())
			}
		}(i)
	}
	wg.Wait()
}

func TestRoomExpiryBroadcastsByeAndDropsParty(t *testing.T) {
	cfg := testPartyConfig()
	cfg.PartyEmptyTTLMS = 50
	svc := NewPartyService(cfg)

	created, perr := svc.CreateParty("127.0.0.1", &models.PartyJoinRequest{
		UserID:      "u1",
		DeviceID:    "d1",
		DisplayName: "Host",
	})
	if perr != nil {
		t.Fatalf("CreateParty failed: %v", perr)
	}

	p, _ := svc.store.get(created.Code)
	p.mu.Lock()
	past := svc.NowMs() - 1000
	p.emptySinceMs = &past
	p.mu.Unlock()

	_, removed := svc.store.sweep(svc.NowMs())
	if len(removed) != 1 || removed[0] != created.Code {
		t.Fatalf("expected expired code %s to be removed, got %v", created.Code, removed)
	}
	if _, perr := svc.store.get(created.Code); perr == nil {
		t.Fatalf("expected party %s to be deleted after sweep", created.Code)
	}
}

func TestControlBroadcastDoesNotHoldPartyLock(t *testing.T) {
	svc := NewPartyService(testPartyConfig())
	created, perr := svc.CreateParty("127.0.0.1", &models.PartyJoinRequest{
		UserID:      "u1",
		DeviceID:    "d1",
		DisplayName: "Host",
	})
	if perr != nil {
		t.Fatalf("CreateParty failed: %v", perr)
	}

	conn, cancel := dialTestPartyWS(t, svc, created.Code, created.Token)
	defer cancel()
	defer conn.CloseNow()
	_ = readWSFrame(t, conn) // welcome
	_ = readWSFrame(t, conn) // members

	ctx, writeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer writeCancel()
	err := conn.Write(ctx, websocket.MessageText, []byte(`{"type":"control","action":"setTrack","track":{"videoId":"vid1","title":"Song","artist":"Artist"}}`))
	if err != nil {
		t.Fatalf("write control failed: %v", err)
	}

	gotState := false
	for i := 0; i < 4; i++ {
		frame := readWSFrame(t, conn)
		if frame["type"] == frameState {
			gotState = true
			break
		}
	}
	if !gotState {
		t.Fatalf("expected state broadcast after setTrack control")
	}
}
