package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
	"time"

	"cinema/internal/common"
	"github.com/google/uuid"
	"github.com/linkedin/goavro/v2"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	EventID  string    `json:"event_id"`
	UserID   string    `json:"user_id"`
	MovieID  string    `json:"movie_id"`
	Type     string    `json:"event_type"`
	Time     time.Time `json:"timestamp"`
	Device   string    `json:"device_type"`
	Session  string    `json:"session_id"`
	Progress *int32    `json:"progress_seconds"`
}

type producer struct {
	codec  *goavro.Codec
	id     uint32
	writer *kafka.Writer
	mu     sync.Mutex
}

func (p *producer) encode(e Event) ([]byte, error) {
	if _, err := uuid.Parse(e.EventID); err != nil {
		return nil, fmt.Errorf("event_id must be UUID")
	}
	if e.UserID == "" || e.MovieID == "" || e.Session == "" || e.Time.IsZero() || e.Progress == nil {
		return nil, fmt.Errorf("all event fields are required")
	}
	header := make([]byte, 5)
	binary.BigEndian.PutUint32(header[1:], p.id)
	// The Avro codec validates the field types and both enums before publishing.
	return p.codec.BinaryFromNative(header, map[string]interface{}{
		"event_id": e.EventID, "user_id": e.UserID, "movie_id": e.MovieID,
		"event_type": e.Type, "timestamp": e.Time.UTC(), "device_type": e.Device,
		"session_id": e.Session, "progress_seconds": *e.Progress,
	})
}

func (p *producer) publish(ctx context.Context, e Event, data []byte) error {
	// Serialize writes, including retries, so concurrent HTTP requests cannot overtake a retry.
	p.mu.Lock()
	defer p.mu.Unlock()
	err := common.Retry(ctx, func() error {
		// user_id sends one user's events to the same partition, preserving their publication order.
		return p.writer.WriteMessages(ctx, kafka.Message{Key: []byte(e.UserID), Value: data})
	})
	if err == nil {
		log.Printf("published event_id=%s event_type=%s timestamp=%s", e.EventID, e.Type, e.Time.UTC().Format(time.RFC3339Nano))
	}
	return err
}

func main() {
	schema, err := os.ReadFile("/app/schema/event.avsc")
	if err != nil {
		log.Fatal(err)
	}
	codec, err := goavro.NewCodec(string(schema))
	if err != nil {
		log.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"schemaType": "AVRO", "schema": string(schema)})
	var registered struct {
		ID uint32 `json:"id"`
	}
	data, err := common.Request(context.Background(), "POST", "http://schema-registry:8081/subjects/movie-events-value/versions", "application/vnd.schemaregistry.v1+json", body)
	if err != nil {
		log.Fatal(err)
	}
	if err := json.Unmarshal(data, &registered); err != nil {
		log.Fatal(err)
	}
	p := &producer{codec: codec, id: registered.ID, writer: &kafka.Writer{
		Addr:  kafka.TCP("kafka1:9092", "kafka2:9092"),
		Topic: "movie-events", Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll,
		MaxAttempts: 1, BatchSize: 1, WriteTimeout: 10 * time.Second,
	}}
	defer p.writer.Close()
	if common.Env("GENERATE", "true") == "true" {
		go p.generate()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /events", func(w http.ResponseWriter, r *http.Request) {
		var e Event
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		data, err := p.encode(e)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if err = p.publish(r.Context(), e, data); err != nil {
			log.Printf("publish failed event_id=%s error=%v", e.EventID, err)
			http.Error(w, "Kafka unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]string{"event_id": e.EventID})
	})
	common.Serve(mux)
}

func (p *producer) generate() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for user := 0; ; user++ {
		p.session(user%8, time.Now().UTC().Add(-time.Hour))
		<-ticker.C
	}
}

func (p *producer) session(user int, start time.Time) {
	session := uuid.NewString()
	for i, kind := range []string{"SEARCHED", "VIEW_STARTED", "VIEW_PAUSED", "VIEW_RESUMED", "VIEW_FINISHED", "LIKED"} {
		progress := []int32{0, 0, 300, 300, 1800, 1800}[i]
		e := Event{uuid.NewString(), fmt.Sprintf("demo-%d", user), fmt.Sprintf("movie-%d", user%3), kind,
			start.Add(time.Duration(i*400) * time.Second), "DESKTOP", session, &progress}
		data, err := p.encode(e)
		if err == nil {
			err = p.publish(context.Background(), e, data)
		}
		if err != nil {
			log.Printf("generator: %v", err)
			return
		}
	}
}
