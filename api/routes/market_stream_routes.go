package routes

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"nhooyr.io/websocket"
	"nhooyr.io/websocket/wsjson"
)

func MarketStreamWSHandler(w http.ResponseWriter, r *http.Request) {
	if !methodRequired(w, r, http.MethodGet) {
		return
	}
	provider := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("provider")))
	if provider == "" {
		provider = "alpaca"
	}
	rt := wsRuntimeForProvider(provider)
	if rt == nil {
		writeError(w, http.StatusBadRequest, "unknown provider")
		return
	}

	rt.mu.Lock()
	running := rt.running
	state := rt.marketState
	rt.mu.Unlock()
	if !running || state == nil {
		writeError(w, http.StatusBadRequest, "provider stream is not running")
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		CompressionMode: websocket.CompressionContextTakeover,
	})
	if err != nil {
		return
	}
	defer conn.Close(websocket.StatusNormalClosure, "closing")

	ch, cancel := state.Subscribe(1024)
	defer cancel()

	limit := 200
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("snapshot_limit")); rawLimit != "" {
		if parsed, parseErr := strconv.Atoi(rawLimit); parseErr == nil && parsed > 0 {
			limit = parsed
		}
	}
	includeSnapshot := strings.TrimSpace(r.URL.Query().Get("snapshot")) != "0"
	if includeSnapshot {
		rows := state.Snapshot(limit, provider)
		_ = wsjson.Write(r.Context(), conn, map[string]any{
			"type":      "snapshot",
			"provider":  provider,
			"generated": time.Now().UTC().Format(time.RFC3339Nano),
			"count":     len(rows),
			"rows":      rows,
		})
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case evt, ok := <-ch:
			if !ok {
				return
			}
			payload := map[string]any{
				"type":         "update",
				"provider":     provider,
				"instrument_id": evt.InstrumentID,
				"symbol":       evt.Symbol,
				"exchange":     evt.Exchange,
				"source":       evt.Source,
				"currency":     evt.Currency,
				"event_type":   evt.EventType,
				"event_time":   evt.EventTime,
				"ingest_time":  evt.IngestTime,
				"sequence":     evt.Sequence,
				"price":        evt.Price,
				"size":         evt.Size,
				"bid":          evt.Bid,
				"ask":          evt.Ask,
				"quality":      evt.Quality,
			}
			if err := wsjson.Write(r.Context(), conn, payload); err != nil {
				return
			}
		}
	}
}
