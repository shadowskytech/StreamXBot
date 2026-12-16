package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/go-chi/chi/v5"

	"streamgo/internal/config"
	"streamgo/internal/models"
	"streamgo/internal/services"
)

func TestPartyHandlerNoLoginFlowAndBrowserQueryTokenWS(t *testing.T) {
	cfg := &config.Config{
		CorsOrigin: "*",
	}
	svc := services.NewPartyService(cfg)
	h := NewPartyHandler(svc, cfg)

	r := chi.NewRouter()
	h.Routes(r)
	srv := httptest.NewServer(r)
	defer srv.Close()

	// 1. Create party without login/JWT.
	createBody, _ := json.Marshal(models.PartyJoinRequest{
		UserID:      "guest-host",
		DeviceID:    "android-1",
		DisplayName: "Host",
	})
	res, err := http.Post(srv.URL+"/api/parties", "application/json", bytes.NewReader(createBody))
	if err != nil {
		t.Fatalf("POST /api/parties failed: %v", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", res.StatusCode)
	}
	var created models.PartyAuthResponse
	if err := json.NewDecoder(res.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response failed: %v", err)
	}
	if len(created.Code) != 6 || created.Token == "" {
		t.Fatalf("unexpected create response: %+v", created)
	}

	// 2. Join party using ambiguous characters (O/I/L) without login.
	ambiguousCode := strings.NewReplacer("0", "o", "1", "l").Replace(strings.ToLower(created.Code))
	joinBody, _ := json.Marshal(models.PartyJoinRequest{
		UserID:      "guest-listener",
		DeviceID:    "pc-browser-1",
		DisplayName: "Listener",
	})
	joinRes, err := http.Post(srv.URL+"/api/parties/"+ambiguousCode+"/join", "application/json", bytes.NewReader(joinBody))
	if err != nil {
		t.Fatalf("POST join failed: %v", err)
	}
	defer joinRes.Body.Close()
	if joinRes.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK on join, got %d", joinRes.StatusCode)
	}
	var joined models.PartyAuthResponse
	if err := json.NewDecoder(joinRes.Body).Decode(&joined); err != nil {
		t.Fatalf("decode join response failed: %v", err)
	}

	// 3. Connect WebSocket with ?token= and browser Origin header (CORS_ORIGIN=* fallback).
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/parties/" + created.Code + "?token=" + joined.Token
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader: http.Header{"Origin": []string{"https://app.example.com"}},
	})
	if err != nil {
		t.Fatalf("browser WS dial with ?token= failed: %v", err)
	}
	defer conn.CloseNow()

	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("WS read welcome failed: %v", err)
	}
	var frame map[string]any
	if err := json.Unmarshal(data, &frame); err != nil || frame["type"] != "welcome" {
		t.Fatalf("expected welcome frame, got %s (err=%v)", string(data), err)
	}
}
