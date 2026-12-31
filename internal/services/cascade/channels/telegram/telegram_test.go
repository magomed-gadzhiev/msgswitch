package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/domain"
	cascadekafka "github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/infrastructure/kafka"
	"github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/mocks"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/channel"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Adapter — отправка через Telegram Bot API (stub HTTP-сервер вместо api.telegram.org)
// ---------------------------------------------------------------------------

func newTestDelivery() *channel.Delivery {
	return &channel.Delivery{
		ID:        uuid.NewString(),
		Recipient: "100200300",
		Text:      "Привет из каскада",
		RequestID: "req-tg-1",
	}
}

func newTestAttempt() *channel.Attempt {
	return &channel.Attempt{
		ID:          uuid.NewString(),
		DeliveryID:  uuid.NewString(),
		ChannelType: Name,
		StepOrder:   1,
	}
}

func TestAdapter_SendMessage_HappyPath(t *testing.T) {
	var gotPath, gotAuthHeader string
	var gotBody map[string]interface{}

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuthHeader = r.Header.Get("Authorization")
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"ok":     true,
			"result": map[string]interface{}{"message_id": 42},
		})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{ChannelType: Name, Values: channel.ConfigValues{
		"api_url":   stub.URL,
		"bot_token": "TEST-BOT-TOKEN",
	}}

	result, err := adapter.Send(context.Background(), newTestAttempt(), newTestDelivery(), cfg)

	require.NoError(t, err)
	assert.Equal(t, "/botTEST-BOT-TOKEN/sendMessage", gotPath, "POST https://api.telegram.org/bot{token}/sendMessage")
	assert.Empty(t, gotAuthHeader, "Bot API авторизуется токеном в пути, а не header'ом")
	assert.Equal(t, float64(100200300), gotBody["chat_id"], "числовой chat_id уходит числом JSON")
	assert.Equal(t, "Привет из каскада", gotBody["text"])
	assert.Equal(t, "42", result.ProviderRef, "provider ref = result.message_id")
}

func TestAdapter_SendMessage_NumericChatIDAsNumber(t *testing.T) {
	var gotBody map[string]interface{}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "result": map[string]interface{}{"message_id": 1}})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{"api_url": stub.URL, "bot_token": "T"}}
	delivery := newTestDelivery()
	delivery.Recipient = "100200300"

	_, err := adapter.Send(context.Background(), newTestAttempt(), delivery, cfg)
	require.NoError(t, err)

	// chat_id, парсящийся как число, уходит числом (Telegram принимает и число, и строку)
	assert.Equal(t, float64(100200300), gotBody["chat_id"])
}

func TestAdapter_SendMessage_ConfirmButton(t *testing.T) {
	var gotBody struct {
		ReplyMarkup *struct {
			InlineKeyboard [][]struct {
				Text         string `json:"text"`
				CallbackData string `json:"callback_data"`
			} `json:"inline_keyboard"`
		} `json:"reply_markup"`
	}
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"ok": true, "result": map[string]interface{}{"message_id": 1}})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	attempt := newTestAttempt()
	cfg := channel.Config{Values: channel.ConfigValues{
		"api_url":        stub.URL,
		"bot_token":      "T",
		"confirm_button": true,
	}}

	_, err := adapter.Send(context.Background(), attempt, newTestDelivery(), cfg)
	require.NoError(t, err)

	require.NotNil(t, gotBody.ReplyMarkup, "confirm_button=true добавляет inline-клавиатуру")
	require.Len(t, gotBody.ReplyMarkup.InlineKeyboard, 1)
	require.Len(t, gotBody.ReplyMarkup.InlineKeyboard[0], 1)
	assert.Equal(t, attempt.ID, gotBody.ReplyMarkup.InlineKeyboard[0][0].CallbackData,
		"callback_data = attempt_id (лимит Bot API 64 байта, UUID = 36)")
}

func TestAdapter_SendMessage_APIError(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"ok":          false,
			"error_code":  400,
			"description": "Bad Request: chat not found",
		})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{"api_url": stub.URL, "bot_token": "T"}}

	_, err := adapter.Send(context.Background(), newTestAttempt(), newTestDelivery(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "chat not found")
}

func TestAdapter_SendMessage_MissingBotToken(t *testing.T) {
	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{"api_url": "http://localhost"}}

	_, err := adapter.Send(context.Background(), newTestAttempt(), newTestDelivery(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bot_token")
}

func TestAdapter_SendMessage_ResponseBodyNotOK(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"ok": false, "description": "Unauthorized"})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{"api_url": stub.URL, "bot_token": "T"}}

	_, err := adapter.Send(context.Background(), newTestAttempt(), newTestDelivery(), cfg)
	require.Error(t, err, "ok=false при HTTP 200 — тоже ошибка Bot API")
}

// ---------------------------------------------------------------------------
// WebhookHandler — приём updates с проверкой X-Telegram-Bot-Api-Secret-Token
// ---------------------------------------------------------------------------

const testWebhookSecret = "telegram-webhook-secret-0123456789abcdef"

func newWebhookTestDeps(t *testing.T) (*mocks.MockChannelRepository, *mocks.MockAttemptRepository, *mocks.MockCascadeProducer) {
	t.Helper()

	channelRepo := &mocks.MockChannelRepository{}
	channelRepo.On("GetByType", mock.Anything, domain.ChannelType(Name)).Return(&domain.ChannelConfig{
		ChannelType: domain.ChannelType(Name),
		Config:      map[string]interface{}{"webhook_secret": testWebhookSecret},
	}, nil).Maybe()

	return channelRepo, &mocks.MockAttemptRepository{}, &mocks.MockCascadeProducer{}
}

func tgWebhookRequest(t *testing.T, handler *WebhookHandler, secret string, payload interface{}) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/cascade/telegram", bytes.NewReader(body))
	if secret != "" {
		req.Header.Set("X-Telegram-Bot-Api-Secret-Token", secret)
	}
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)
	return rec
}

func TestWebhook_CallbackQueryConfirmsDelivery(t *testing.T) {
	ctx := context.Background()
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)

	attemptID := uuid.New()
	deliveryID := uuid.New()
	attempt := &domain.DeliveryAttempt{
		ID:          attemptID,
		DeliveryID:  deliveryID,
		ChannelType: Name,
		Status:      domain.AttemptSent,
	}
	attemptRepo.On("Get", ctx, attemptID).Return(attempt, nil)

	var published cascadekafka.CascadeAttemptResultEvent
	producer.On("PublishAttemptResult", ctx, mock.Anything).Run(func(args mock.Arguments) {
		published = args.Get(1).(cascadekafka.CascadeAttemptResultEvent)
	}).Return(nil)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, testWebhookSecret, map[string]interface{}{
		"update_id": 1,
		"callback_query": map[string]interface{}{
			"id":   "cq-1",
			"data": attemptID.String(),
			"message": map[string]interface{}{
				"message_id": 42,
				"chat":       map[string]interface{}{"id": 100200300},
			},
		},
	})

	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "delivered", published.Status)
	assert.Equal(t, attemptID.String(), published.AttemptID)
	assert.Equal(t, deliveryID.String(), published.DeliveryID)
	assert.Equal(t, Name, published.ChannelType)
	assert.Equal(t, "42", published.ProviderRef, "provider ref = message_id исходного сообщения")

	channelRepo.AssertExpectations(t)
	attemptRepo.AssertExpectations(t)
	producer.AssertExpectations(t)
}

func TestWebhook_InvalidSecretRejected(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, "wrong-secret", map[string]interface{}{
		"update_id": 1,
		"message":   map[string]interface{}{"text": "hi", "chat": map[string]interface{}{"id": 1}},
	})

	assert.Equal(t, http.StatusUnauthorized, rec.Code, "невалидный secret_token не помечает доставку")
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_MissingSecretHeaderRejected(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, "", map[string]interface{}{"update_id": 1})

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_UnconfiguredSecretRejected(t *testing.T) {
	// Канал сконфигурирован без webhook_secret — все webhook отклоняются
	channelRepo := &mocks.MockChannelRepository{}
	channelRepo.On("GetByType", mock.Anything, domain.ChannelType(Name)).Return(&domain.ChannelConfig{
		Config: map[string]interface{}{},
	}, nil)
	handler := NewWebhookHandler(channelRepo, &mocks.MockAttemptRepository{}, &mocks.MockCascadeProducer{}, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, testWebhookSecret, map[string]interface{}{"update_id": 1})

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestWebhook_LateDuplicate(t *testing.T) {
	ctx := context.Background()
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)

	attemptID := uuid.New()
	attempt := &domain.DeliveryAttempt{
		ID:          attemptID,
		DeliveryID:  uuid.New(),
		ChannelType: Name,
		Status:      domain.AttemptDelivered, // уже финализирована
	}
	attemptRepo.On("Get", ctx, attemptID).Return(attempt, nil)

	var published cascadekafka.CascadeAttemptResultEvent
	producer.On("PublishAttemptResult", ctx, mock.Anything).Run(func(args mock.Arguments) {
		published = args.Get(1).(cascadekafka.CascadeAttemptResultEvent)
	}).Return(nil)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, testWebhookSecret, map[string]interface{}{
		"update_id": 2,
		"callback_query": map[string]interface{}{
			"id":   "cq-2",
			"data": attemptID.String(),
		},
	})

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "late_duplicate", published.Status)
}

func TestWebhook_UnknownAttempt(t *testing.T) {
	ctx := context.Background()
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)

	attemptID := uuid.New()
	attemptRepo.On("Get", ctx, attemptID).Return(nil, domain.ErrAttemptNotFound)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, testWebhookSecret, map[string]interface{}{
		"update_id": 3,
		"callback_query": map[string]interface{}{
			"id":   "cq-3",
			"data": attemptID.String(),
		},
	})

	assert.Equal(t, http.StatusNotFound, rec.Code)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_PlainMessageUpdateAcknowledged(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	// Обычные message-updates (эхо чата) подтверждаются 200 без изменения статуса:
	// Telegram Bot API не присылает delivery receipts для sendMessage.
	rec := tgWebhookRequest(t, handler, testWebhookSecret, map[string]interface{}{
		"update_id": 4,
		"message": map[string]interface{}{
			"message_id": 7,
			"chat":       map[string]interface{}{"id": 100200300},
			"text":       "спасибо",
		},
	})

	require.Equal(t, http.StatusOK, rec.Code)
	attemptRepo.AssertNotCalled(t, "Get", mock.Anything, mock.Anything)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_InvalidCallbackDataAcknowledged(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookTestDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := tgWebhookRequest(t, handler, testWebhookSecret, map[string]interface{}{
		"update_id": 5,
		"callback_query": map[string]interface{}{
			"id":   "cq-5",
			"data": "not-a-uuid",
		},
	})

	assert.Equal(t, http.StatusOK, rec.Code, "callback_data не нашего формата — ack без статуса")
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

// Guard: ResultPublisher хоста (*cascadekafka.CascadeProducer) удовлетворяет интерфейсу.
func TestResultPublisherInterface(t *testing.T) {
	var _ ResultPublisher = (*cascadekafka.CascadeProducer)(nil)
	_ = time.Now()
}
