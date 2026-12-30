// Package telegram — модуль канала Telegram Bot API (ADR-0005, Д4).
//
// Send-путь: POST https://api.telegram.org/bot{token}/sendMessage (токен бота
// в пути URL — форма авторизации Bot API). Результат доставки в Bot API
// приходит БЕЗ delivery receipts: sendMessage возвращает message_id
// синхронно, статусов «доставлено/прочитано» платформа не присылает.
// Подтверждение доставки моделируется inline-кнопкой (reply_markup,
// callback_data = attempt_id, лимит Bot API 64 байта — UUID помещается):
// нажатие получателя приходит webhook'ом как callback_query, и только оно
// переводит попытку в delivered (см. WebhookHandler).
//
// Auth webhook: при setWebhook оператор передаёт secret_token (1-256 байт);
// Telegram шлёт его в каждом запросе заголовком X-Telegram-Bot-Api-Secret-Token,
// хендлер сверяет его с webhook_secret из конфига канала. Токен бота и
// секрет webhook берутся из delivery_channels.config (JSONB) стенда и не
// коммитятся в репозиторий.
package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/rs/zerolog"

	"github.com/magomed-gadzhiev/msgswitch/pkg/module/channel"
)

// Name — ключ канала в реестре (delivery_channels.channel_type).
const Name = "telegram"

const (
	defaultAPIURL  = "https://api.telegram.org"
	defaultTimeout = 15 * time.Second

	// ConfirmButtonText — текст кнопки подтверждения доставки по умолчанию.
	ConfirmButtonText = "Подтвердить доставку"
)

// Adapter — адаптер отправки через Telegram Bot API (SPI channel.Sender).
type Adapter struct {
	httpClient *http.Client
	logger     zerolog.Logger
}

// NewAdapter создаёт адаптер Telegram.
func NewAdapter(logger zerolog.Logger) *Adapter {
	return &Adapter{
		httpClient: &http.Client{Timeout: defaultTimeout},
		logger:     logger.With().Str("component", "telegram_adapter").Logger(),
	}
}

// sendMessageRequest — тело вызова sendMessage.
type sendMessageRequest struct {
	// ChatID — уникальный идентификатор чата или @username канала. Числовые
	// chat_id отправляются числом (Bot API принимает число и строку).
	ChatID json.RawMessage `json:"chat_id"`
	Text   string          `json:"text"`
	// ReplyMarkup — inline-клавиатура подтверждения доставки (confirm_button).
	ReplyMarkup *inlineKeyboardMarkup `json:"reply_markup,omitempty"`
}

type inlineKeyboardMarkup struct {
	InlineKeyboard [][]inlineKeyboardButton `json:"inline_keyboard"`
}

type inlineKeyboardButton struct {
	Text         string `json:"text"`
	CallbackData string `json:"callback_data"` // максимум 64 байта
}

// telegramAPIResponse — стандартный ответ Bot API.
type telegramAPIResponse struct {
	OK          bool   `json:"ok"`
	ErrorCode   int    `json:"error_code,omitempty"`
	Description string `json:"description,omitempty"`
	Result      struct {
		MessageID int `json:"message_id"`
	} `json:"result"`
}

// Send отправляет сообщение через sendMessage (ADR-0005, Д4: Delivery —
// явный параметр SPI).
func (a *Adapter) Send(ctx context.Context, attempt *channel.Attempt, delivery *channel.Delivery, cfg channel.Config) (channel.SendResult, error) {
	botToken, _ := cfg.String("bot_token")
	if botToken == "" {
		return channel.SendResult{}, fmt.Errorf("telegram bot_token not configured")
	}

	apiURL := defaultAPIURL
	if v, ok := cfg.String("api_url"); ok && v != "" {
		apiURL = v
	}

	chatID, err := marshalChatID(delivery.Recipient)
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("marshal telegram chat_id: %w", err)
	}

	reqBody := sendMessageRequest{
		ChatID: chatID,
		Text:   delivery.Text,
	}

	if confirm, _ := cfg.Bool("confirm_button"); confirm {
		confirmText := ConfirmButtonText
		if v, ok := cfg.String("confirm_text"); ok && v != "" {
			confirmText = v
		}
		reqBody.ReplyMarkup = &inlineKeyboardMarkup{
			InlineKeyboard: [][]inlineKeyboardButton{
				{{Text: confirmText, CallbackData: attempt.ID}},
			},
		}
	}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("marshal telegram payload: %w", err)
	}

	endpoint := fmt.Sprintf("%s/bot%s/sendMessage", apiURL, botToken)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("create telegram request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return channel.SendResult{}, fmt.Errorf("telegram api request: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)

	var apiResp telegramAPIResponse
	if err := json.Unmarshal(respBody, &apiResp); err != nil {
		return channel.SendResult{}, fmt.Errorf("telegram api response (HTTP %d): invalid json: %w", resp.StatusCode, err)
	}

	if resp.StatusCode >= 400 || !apiResp.OK {
		return channel.SendResult{}, fmt.Errorf("telegram api error %d: %s", resp.StatusCode, apiResp.Description)
	}

	a.logger.Debug().
		Str("attempt_id", attempt.ID).
		Str("delivery_id", attempt.DeliveryID).
		Int("message_id", apiResp.Result.MessageID).
		Msg("telegram сообщение отправлено")

	return channel.SendResult{ProviderRef: strconv.Itoa(apiResp.Result.MessageID)}, nil
}

// marshalChatID кодирует chat_id: числовые идентификаторы уходят числом JSON,
// остальные (например @channelusername) — строкой.
func marshalChatID(recipient string) (json.RawMessage, error) {
	if n, err := strconv.ParseInt(recipient, 10, 64); err == nil {
		return json.Marshal(n)
	}
	return json.Marshal(recipient)
}
