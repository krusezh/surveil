package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

type HTTPError struct {
	Status     int
	RetryAfter time.Duration
}

func (e *HTTPError) Error() string { return fmt.Sprintf("HTTP %d", e.Status) }

type sanitizedError struct {
	cause error
	text  string
}

func (e *sanitizedError) Error() string { return e.text }
func (e *sanitizedError) Unwrap() error { return e.cause }

var urls = regexp.MustCompile(`(?:https?|wss?)://[^\s"'<>]+`)

func Sanitize(err error, endpoints ...string) error {
	text := err.Error()
	for _, endpoint := range endpoints {
		u, parseErr := url.Parse(endpoint)
		if parseErr != nil {
			continue
		}
		var secrets []string
		for key, values := range u.Query() {
			key = strings.ToLower(key)
			if strings.Contains(key, "key") || strings.Contains(key, "token") || strings.Contains(key, "secret") {
				secrets = append(secrets, values...)
			}
		}
		if u.User != nil {
			password, _ := u.User.Password()
			secrets = append(secrets, password)
		}
		if bot, ok := strings.CutPrefix(u.Path, "/bot"); ok {
			token, _, _ := strings.Cut(bot, "/")
			secrets = append(secrets, token)
		}
		if base := path.Base(u.Path); len(base) >= 16 {
			secrets = append(secrets, base)
		}
		for _, secret := range secrets {
			if secret != "" {
				text = strings.ReplaceAll(text, secret, "[redacted]")
				text = strings.ReplaceAll(text, url.QueryEscape(secret), "[redacted]")
			}
		}
	}
	text = urls.ReplaceAllStringFunc(text, func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			return "[redacted URL]"
		}
		u.User, u.RawQuery, u.Fragment = nil, "", ""
		u.ForceQuery = false
		if path, ok := strings.CutPrefix(u.Path, "/bot"); ok {
			_, rest, _ := strings.Cut(path, "/")
			u.Path, u.RawPath = "/bot[redacted]/"+rest, ""
		}
		return u.String()
	})
	return &sanitizedError{cause: err, text: text}
}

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
		return Sanitize(fmt.Errorf("create %s request: %w", method, err), endpoint)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return Sanitize(fmt.Errorf("HTTP transport: %w", err), endpoint)
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		retry, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		if out != nil {
			_ = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out)
		}
		return Sanitize(fmt.Errorf("%s %s: %w", method, endpoint,
			&HTTPError{Status: res.StatusCode, RetryAfter: time.Duration(retry) * time.Second}), endpoint)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(out); err != nil {
		return Sanitize(fmt.Errorf("decode %s %s: %w", method, endpoint, err), endpoint)
	}
	return nil
}
