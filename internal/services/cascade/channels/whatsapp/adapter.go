// Package whatsapp — модуль канала WhatsApp Cloud API (ADR-0005, Д4).
//
// Send-путь: POST https://graph.facebook.com/{версия}/{phone_number_id}/messages
// с Authorization: Bearer {access_token}; ответ messages[0].id — это wamid,
// который диспетчер сохраняет в attempts.provider_ref.
//
// Статусы доставки платформа присылает webhook'ом (entry[].changes[].value.
// statuses[]) — произвольный attempt_id платформа НЕ эхо-возвращает, поэтому
// попытка сопоставляется по wamid через AttemptRepository.GetByProviderRef.
// Webhook авторизуется проверкой X-Hub-Signature-256 (HMAC-SHA256 тела с
// app secret); подписка Meta подтверждается GET-handshake (hub.verify_token).
// Креды (access_token, app_secret, verify_token) живут в
// delivery_channels.config стенда и не коммитятся в репозиторий.
package whatsapp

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

// Name — ключ канала в реестре (delivery_channels.channel_type).
const Name = "whatsapp"

const defaultTimeout = 15 * time.Second

// Adapter — адаптер отправки через WhatsApp Cloud API (SPI channel.Sender).
type Adapter struct {
	httpClient *http.Client
	logger     zerolog.Logger
}

// NewAdapter создаёт адаптер WhatsApp.
func NewAdapter(logger zerolog.Logger) *Adapter {
	return &Adapter{
		httpClient: &http.Client{Timeout: defaultTimeout},
		logger:     logger.With().Str("component", "whatsapp_adapter").Logger(),
	}
}

// sendMessageRequest — тело вызова POST /{phone_number_id}/messages.
type sendMessageRequest struct {
	MessagingProduct string   `json:"messaging_product"` // всегда "whatsapp"
	RecipientType    string   `json:"recipient_type"`    // "individual"
	To               string   `json:"to"`
	Type             string   `json:"type"` // "text"
	Text             textBody `json:"text"`
}

type textBody struct {
	PreviewURL bool   `json:"preview_url"`
	Body       string `json:"body"`
}

type sendMessageResponse struct {
	MessagingProduct string `json:"messaging_product"`
	Messages         []struct {
		ID string `json:"id"` // wamid
	} `json:"messages"`
	Error *graphError `json:"error,omitempty"`
}

type graphError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    int    `json:"code"`
}

// Send отправляет текстовое сообщение через Graph API (ADR-0005, Д4:
// Delivery — явный параметр SPI).
func (a *Adapter) Send(ctx context.Context, attempt *channel.Attempt, delivery *channel.Delivery, cfg channel.Config) (channel.SendResult, error) {
	providerURL, _ := cfg.String("provider_url")
	if providerURL == "" {
		return channel.SendResult{}, fmt.Errorf("whatsapp provider_url not configured (https://graph.facebook.com/{version}/{phone_number_id}/messages)")
	}

	accessToken, _ := cfg.String("access_token")
	if accessToken == "" {
		return channel.SendResult{}, fmt.Errorf("whatsapp access_token not configured")
	}

	body, err := json.Marshal(sendMessageRequest{
		MessagingProduct: "whatsapp",
		RecipientType:    "individual",
		To:               delivery.Recipient,
		Type:             "text",
		Text: textBody{
			PreviewURL: false,
			Body:       delivery.Text,
		},
	})
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("marshal whatsapp payload: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, providerURL, bytes.NewReader(body))
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("create whatsapp request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+accessToken)

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("whatsapp graph api request: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)

	var apiResp sendMessageResponse
	if err := json.Unmarshal(respBody, &apiResp); err != nil {
		return channel.SendResult{}, fmt.Errorf("whatsapp graph api response (HTTP %d): invalid json: %w", resp.StatusCode, err)
	}

	if resp.StatusCode >= 400 || apiResp.Error != nil {
		desc := ""
		if apiResp.Error != nil {
			desc = fmt.Sprintf("%s (type=%s code=%d)", apiResp.Error.Message, apiResp.Error.Type, apiResp.Error.Code)
		}
		return channel.SendResult{}, fmt.Errorf("whatsapp graph api error %d: %s", resp.StatusCode, desc)
	}

	if len(apiResp.Messages) == 0 || apiResp.Messages[0].ID == "" {
		return channel.SendResult{}, fmt.Errorf("whatsapp graph api: ответ без messages[0].id")
	}

	wamid := apiResp.Messages[0].ID

	a.logger.Debug().
		Str("attempt_id", attempt.ID).
		Str("delivery_id", attempt.DeliveryID).
		Str("wamid", wamid).
		Msg("whatsapp сообщение принято платформой")

	return channel.SendResult{ProviderRef: wamid}, nil
}
