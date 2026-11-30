package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

type HTTPError struct {
	Status     int
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string { return fmt.Sprintf("HTTP %d", e.Status) }

func JSON(ctx context.Context, client *http.Client, method, endpoint string, body any, out any) error {
	var data []byte
	var err error
	if body != nil {
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("invalid request URL")
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("HTTP transport failed: %T", err)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		retry, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		if out != nil {
			_ = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
		}
		return &HTTPError{Status: res.StatusCode, RetryAfter: time.Duration(retry) * time.Second}
	}
	return json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
}
