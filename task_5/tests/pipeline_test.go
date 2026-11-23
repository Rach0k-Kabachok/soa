package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"cinema/internal/common"
	"github.com/google/uuid"
)

func TestPipeline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	event := map[string]any{
		"event_id": uuid.NewString(), "user_id": uuid.NewString(), "movie_id": "movie-1",
		"event_type": "VIEW_FINISHED", "timestamp": "2026-01-01T12:00:00Z",
		"device_type": "TV", "session_id": uuid.NewString(), "progress_seconds": 1200,
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := common.Request(ctx, "POST", "http://producer:8080/events", "application/json", body); err != nil {
		t.Fatal(err)
	}
	query := fmt.Sprintf(`SELECT toString(event_id) AS event_id, user_id, movie_id,
        toString(event_type) AS event_type,
        formatDateTime(timestamp, '%%Y-%%m-%%dT%%H:%%i:%%SZ', 'UTC') AS timestamp,
        toString(device_type) AS device_type, session_id, progress_seconds
        FROM events WHERE event_id='%s' LIMIT 1 FORMAT JSONEachRow`, event["event_id"])
	for {
		data, err := common.CH(ctx, query, "")
		if err != nil {
			t.Fatal(err)
		}
		if len(data) > 0 {
			var got map[string]any
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatal(err)
			}
			for field, want := range event {
				if fmt.Sprint(got[field]) != fmt.Sprint(want) {
					t.Fatalf("%s: got %v, want %v", field, got[field], want)
				}
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("event did not appear in ClickHouse")
		case <-time.After(time.Second):
		}
	}
}
