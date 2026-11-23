package common

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"time"
)

func Env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func Interval(key, fallback string) time.Duration {
	d, err := time.ParseDuration(Env(key, fallback))
	if err != nil || d <= 0 {
		log.Fatalf("invalid interval %s", key)
	}
	return d
}

// Retry uses bounded exponential backoff and respects request cancellation.
func Retry(ctx context.Context, fn func() error) error {
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		if err = fn(); err == nil {
			return nil
		}
		log.Printf("retry attempt=%d error=%v", attempt+1, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond * time.Duration(1<<attempt)):
		}
	}
	return err
}

var HTTP = &http.Client{Timeout: 60 * time.Second}

func Request(ctx context.Context, method, address, contentType string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, address, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	res, err := HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if res.StatusCode >= 300 {
		return nil, fmt.Errorf("%s: HTTP %d: %s", address, res.StatusCode, data)
	}
	return data, err
}

func CH(ctx context.Context, query, date string) ([]byte, error) {
	params := url.Values{"param_date": {date}}
	return Request(ctx, "POST", "http://clickhouse:8123/?"+params.Encode(), "text/plain", []byte(query))
}

func Serve(mux *http.ServeMux) {
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})
	log.Fatal(http.ListenAndServe(":8080", mux))
}
