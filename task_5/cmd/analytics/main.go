package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"cinema/internal/common"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/segmentio/kafka-go"
)

type metric struct {
	Date       string  `json:"date"`
	Metric     string  `json:"metric"`
	Dimension  string  `json:"dimension"`
	Value      float64 `json:"value"`
	ComputedAt string  `json:"computed_at"`
}

type analytics struct {
	db    *pgxpool.Pool
	s3    *minio.Client
	query string
	mu    sync.Mutex
}

func main() {
	ctx := context.Background()
	db, err := pgxpool.New(ctx, "postgres://app:app@postgres:5432/app?sslmode=disable")
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()
	s3, err := minio.New("s3:8333", &minio.Options{
		Creds:  credentials.NewStaticV4("s3admin", "s3password", ""),
		Region: "us-east-1",
	})
	if err != nil {
		log.Fatal(err)
	}
	query, err := os.ReadFile("/app/sql/metrics.sql")
	if err != nil {
		log.Fatal(err)
	}
	a := &analytics{db: db, s3: s3, query: string(query)}
	if len(os.Args) > 1 && os.Args[1] == "init" {
		if err := a.init(ctx); err != nil {
			log.Fatal(err)
		}
		return
	}
	go a.schedule()
	mux := http.NewServeMux()
	for path, fn := range map[string]func(context.Context, string) error{"/recalculate": a.recalculate, "/export": a.export} {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			date := r.URL.Query().Get("date")
			if _, err := time.Parse(time.DateOnly, date); err != nil {
				http.Error(w, "date must be YYYY-MM-DD", 400)
				return
			}
			if err := fn(r.Context(), date); err != nil {
				log.Printf("%s date=%s error=%v", path, date, err)
				http.Error(w, err.Error(), 503)
				return
			}
			w.Write([]byte("ok\n"))
		})
	}
	common.Serve(mux)
}

func (a *analytics) init(ctx context.Context) error {
	conn, err := kafka.DialContext(ctx, "tcp", "kafka1:9092")
	if err != nil {
		return err
	}
	controller, err := conn.Controller()
	conn.Close()
	if err != nil {
		return err
	}
	conn, err = kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, fmt.Sprint(controller.Port)))
	if err != nil {
		return err
	}
	defer conn.Close()
	err = conn.CreateTopics(kafka.TopicConfig{Topic: "movie-events", NumPartitions: 3, ReplicationFactor: 2,
		ConfigEntries: []kafka.ConfigEntry{{ConfigName: "min.insync.replicas", ConfigValue: "1"}}})
	if err != nil {
		return err
	}
	for _, file := range []string{"clickhouse", "postgres"} {
		data, err := os.ReadFile("/app/sql/" + file + ".sql")
		if err != nil {
			return err
		}
		for _, statement := range strings.Split(string(data), ";") {
			if strings.TrimSpace(statement) == "" {
				continue
			}
			if file == "clickhouse" {
				_, err = common.CH(ctx, statement, "")
			} else {
				_, err = a.db.Exec(ctx, statement)
			}
			if err != nil {
				return err
			}
		}
	}
	exists, err := a.s3.BucketExists(ctx, "movie-analytics")
	if err != nil {
		return err
	}
	if !exists {
		return a.s3.MakeBucket(ctx, "movie-analytics", minio.MakeBucketOptions{})
	}
	return nil
}

func (a *analytics) recalculate(ctx context.Context, date string) (err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	start := time.Now()
	log.Printf("cycle started date=%s", date)
	var processed []byte
	defer func() {
		log.Printf("cycle finished date=%s records=%s duration=%s error=%v", date, strings.TrimSpace(string(processed)), time.Since(start), err)
	}()
	processed, err = common.CH(ctx, "SELECT count() FROM events WHERE toDate(timestamp)={date:Date}", date)
	if err != nil {
		return err
	}
	for _, query := range []string{"ALTER TABLE daily_metrics DROP PARTITION {date:Date}", a.query} {
		if _, err = common.CH(ctx, query, date); err != nil {
			return err
		}
	}
	data, err := common.CH(ctx, "SELECT date, metric, dimension, value, formatDateTime(computed_at, '%Y-%m-%dT%H:%i:%SZ', 'UTC') AS computed_at FROM daily_metrics WHERE date={date:Date} ORDER BY metric, dimension FORMAT JSONEachRow", date)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	for decoder.More() {
		var m metric
		if err = decoder.Decode(&m); err != nil {
			return err
		}
		if err = common.Retry(ctx, func() error {
			_, err := a.db.Exec(ctx, `INSERT INTO daily_metrics(date, metric, dimension, value, computed_at)
				VALUES($1,$2,$3,$4,$5) ON CONFLICT(date,metric,dimension)
				DO UPDATE SET value=EXCLUDED.value, computed_at=EXCLUDED.computed_at`,
				m.Date, m.Metric, m.Dimension, m.Value, m.ComputedAt)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

func (a *analytics) export(ctx context.Context, date string) error {
	var data []byte
	err := a.db.QueryRow(ctx, "SELECT coalesce(json_agg(m), '[]'::json) FROM daily_metrics AS m WHERE date=$1", date).Scan(&data)
	if err != nil {
		return err
	}
	_, err = a.s3.PutObject(ctx, "movie-analytics", "daily/"+date+"/aggregates.json", bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{ContentType: "application/json"})
	return err
}

func (a *analytics) schedule() {
	ticker := time.NewTicker(common.Interval("AGGREGATION_INTERVAL", "30s"))
	defer ticker.Stop()
	var nextExport time.Time
	ctx := context.Background()
	for {
		// Refresh the previous week too: D1/D7 mature after their cohort's first day.
		for day := 7; day >= 0; day-- {
			date := time.Now().UTC().AddDate(0, 0, -day).Format(time.DateOnly)
			if err := a.recalculate(ctx, date); err != nil {
				log.Printf("scheduler: %v", err)
			}
		}
		// Export daily; failures stay due and retry on the next aggregation cycle.
		if time.Now().After(nextExport) {
			if err := a.export(ctx, time.Now().UTC().AddDate(0, 0, -1).Format(time.DateOnly)); err != nil {
				log.Printf("export: %v", err)
			} else {
				nextExport = time.Now().Add(24 * time.Hour)
			}
		}
		<-ticker.C
	}
}
