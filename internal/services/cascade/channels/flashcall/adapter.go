package flashcall

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/rs/zerolog"

	"github.com/magomed-gadzhiev/msgswitch/pkg/module/channel"
)

// Adapter — Flash Call адаптер, инициирует звонок через HTTP провайдера.
// Реализует SPI модуля канала (pkg/module/channel, ADR-0005 Д4): Delivery
// передаётся явным параметром, а не через context value.
type Adapter struct {
	httpClient *http.Client
	logger     zerolog.Logger
}

// NewAdapter создаёт новый Flash Call адаптер
func NewAdapter(logger zerolog.Logger) *Adapter {
	return &Adapter{
		httpClient: &http.Client{Timeout: 10 * time.Second},
		logger:     logger.With().Str("component", "flash_call_adapter").Logger(),
	}
}

// Send инициирует flash call через HTTP провайдера.
// Результат доставки приходит асинхронно через webhook.
func (a *Adapter) Send(ctx context.Context, attempt *channel.Attempt, delivery *channel.Delivery, cfg channel.Config) (channel.SendResult, error) {
	providerURL, _ := cfg.String("provider_url")
	if providerURL == "" {
		return channel.SendResult{}, fmt.Errorf("flash_call provider_url not configured")
	}

	payload := map[string]interface{}{
		"attempt_id": attempt.ID,
		"msisdn":     delivery.Recipient,
		"text":       delivery.Text,
		"request_id": delivery.RequestID,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("marshal flash call payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, providerURL, bytes.NewReader(body))
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("create flash call request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	if apiKey, ok := cfg.String("api_key"); ok && apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("flash call provider request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		respBody, _ := io.ReadAll(resp.Body)
		return channel.SendResult{}, fmt.Errorf("flash call provider error %d: %s", resp.StatusCode, string(respBody))
	}

	a.logger.Debug().
		Str("attempt_id", attempt.ID).
		Str("delivery_id", attempt.DeliveryID).
		Str("recipient", delivery.Recipient).
		Int("status_code", resp.StatusCode).
		Msg("flash call инициирован")

	return channel.SendResult{}, nil
}
