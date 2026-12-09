package transport

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/example/aptos-event-delivery/internal/delivery"
)

type HTTP struct {
	Client      *http.Client
	MaxBodyRead int64
}

func NewHTTP(client *http.Client) *HTTP {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	return &HTTP{Client: client, MaxBodyRead: 4096}
}

func (h *HTTP) Deliver(ctx context.Context, endpoint delivery.Endpoint, event delivery.Delivery, headers map[string]string) (delivery.TransportResponse, error) {
	body := strings.NewReader(string(event.Payload))
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.URL, body)
	if err != nil {
		return delivery.TransportResponse{}, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Delivery-ID", event.ID)
	request.Header.Set("X-Event-ID", event.EventID)
	request.Header.Set("X-Partition-Key", event.PartitionKey)
	request.Header.Set("X-Sequence", strconv.FormatInt(event.Sequence, 10))
	request.Header.Set("X-Event-Type", event.Type)
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := h.Client.Do(request)
	if err != nil {
		return delivery.TransportResponse{}, err
	}
	defer response.Body.Close()
	limit := h.MaxBodyRead
	if limit <= 0 {
		limit = 4096
	}
	bodySnippet, _ := io.ReadAll(io.LimitReader(response.Body, limit))
	result := delivery.TransportResponse{
		StatusCode:  response.StatusCode,
		BodySnippet: string(bodySnippet),
	}
	if value := response.Header.Get("Retry-After"); value != "" {
		result.RetryAfter = parseRetryAfter(value, time.Now())
	}
	return result, nil
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	if seconds, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil {
		if seconds < 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if date, err := http.ParseTime(value); err == nil {
		if date.After(now) {
			return date.Sub(now)
		}
	}
	return 0
}

func statusError(response delivery.TransportResponse) error {
	if response.StatusCode >= 200 && response.StatusCode <= 299 {
		return nil
	}
	return fmt.Errorf("partner returned HTTP %d: %s", response.StatusCode, response.BodySnippet)
}
