package whatsapp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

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

const (
	testAppSecret   = "whatsapp-app-secret-for-tests"
	testVerifyToken = "verify-token-123"
)

// hubSignature — значение X-Hub-Signature-256: "sha256=" + hex(HMAC-SHA256(app_secret, body)).
func hubSignature(appSecret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// ---------------------------------------------------------------------------
// Adapter — отправка через Graph API (stub HTTP-сервер вместо graph.facebook.com)
// ---------------------------------------------------------------------------

func newWADelivery() *channel.Delivery {
	return &channel.Delivery{
		ID:        uuid.NewString(),
		Recipient: "79001234567",
		Text:      "Привет из каскада",
		RequestID: "req-wa-1",
	}
}

func newWAAttempt() *channel.Attempt {
	return &channel.Attempt{
		ID:          uuid.NewString(),
		DeliveryID:  uuid.NewString(),
		ChannelType: Name,
		StepOrder:   1,
	}
}

func TestAdapter_SendMessage_HappyPath(t *testing.T) {
	var gotPath, gotAuth string
	var gotBody map[string]interface{}

	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotBody))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"messaging_product": "whatsapp",
			"contacts":          []interface{}{map[string]interface{}{"input": "79001234567", "wa_id": "79001234567"}},
			"messages":          []interface{}{map[string]interface{}{"id": "wamid.TEST001"}},
		})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{ChannelType: Name, Values: channel.ConfigValues{
		"provider_url": stub.URL + "/v21.0/123456789/messages",
		"access_token": "EAAG-TEST-TOKEN",
	}}

	result, err := adapter.Send(context.Background(), newWAAttempt(), newWADelivery(), cfg)

	require.NoError(t, err)
	assert.Equal(t, "/v21.0/123456789/messages", gotPath,
		"POST https://graph.facebook.com/{версия}/{phone_number_id}/messages")
	assert.Equal(t, "Bearer EAAG-TEST-TOKEN", gotAuth)
	assert.Equal(t, "whatsapp", gotBody["messaging_product"])
	assert.Equal(t, "79001234567", gotBody["to"])
	assert.Equal(t, "text", gotBody["type"])
	text, ok := gotBody["text"].(map[string]interface{})
	require.True(t, ok)
	assert.Equal(t, "Привет из каскада", text["body"])
	assert.Equal(t, "wamid.TEST001", result.ProviderRef, "provider ref = messages[0].id (wamid)")
}

func TestAdapter_SendMessage_GraphError(t *testing.T) {
	stub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"error": map[string]interface{}{
				"message": "Invalid OAuth access token",
				"type":    "OAuthException",
				"code":    190,
			},
		})
	}))
	defer stub.Close()

	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{
		"provider_url": stub.URL + "/v21.0/123/messages",
		"access_token": "BAD",
	}}

	_, err := adapter.Send(context.Background(), newWAAttempt(), newWADelivery(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Invalid OAuth access token")
}

func TestAdapter_SendMessage_MissingAccessToken(t *testing.T) {
	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{"provider_url": "https://graph.facebook.com/v21.0/123/messages"}}

	_, err := adapter.Send(context.Background(), newWAAttempt(), newWADelivery(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "access_token")
}

func TestAdapter_SendMessage_MissingProviderURL(t *testing.T) {
	adapter := NewAdapter(zerolog.Nop())
	cfg := channel.Config{Values: channel.ConfigValues{"access_token": "T"}}

	_, err := adapter.Send(context.Background(), newWAAttempt(), newWADelivery(), cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "provider_url")
}

// ---------------------------------------------------------------------------
// WebhookHandler — GET handshake подписки Meta + POST статусов с auth
// X-Hub-Signature-256
// ---------------------------------------------------------------------------

func newWebhookDeps(t *testing.T) (*mocks.MockChannelRepository, *mocks.MockAttemptRepository, *mocks.MockCascadeProducer) {
	t.Helper()

	channelRepo := &mocks.MockChannelRepository{}
	channelRepo.On("GetByType", mock.Anything, domain.ChannelType(Name)).Return(&domain.ChannelConfig{
		ChannelType: domain.ChannelType(Name),
		Config: map[string]interface{}{
			"app_secret":   testAppSecret,
			"verify_token": testVerifyToken,
		},
	}, nil).Maybe()

	return channelRepo, &mocks.MockAttemptRepository{}, &mocks.MockCascadeProducer{}
}

func waStatusPayload(wamid, status string, errs ...map[string]interface{}) map[string]interface{} {
	st := map[string]interface{}{
		"id":           wamid,
		"status":       status,
		"timestamp":    "1735555555",
		"recipient_id": "79001234567",
	}
	if len(errs) > 0 {
		st["errors"] = errs
	}
	return map[string]interface{}{
		"object": "whatsapp_business_account",
		"entry": []interface{}{
			map[string]interface{}{
				"id": "WABA-ID",
				"changes": []interface{}{
					map[string]interface{}{
						"field": "messages",
						"value": map[string]interface{}{
							"messaging_product": "whatsapp",
							"metadata":          map[string]interface{}{"display_phone_number": "78001112233", "phone_number_id": "123456789"},
							"statuses":          []interface{}{st},
						},
					},
				},
			},
		},
	}
}

func waPost(t *testing.T, handler *WebhookHandler, appSecret string, payload interface{}) *httptest.ResponseRecorder {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/cascade/whatsapp", bytes.NewReader(body))
	if appSecret != "" {
		req.Header.Set("X-Hub-Signature-256", hubSignature(appSecret, body))
	}
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)
	return rec
}

func TestWebhook_GETVerificationHandshake(t *testing.T) {
	channelRepo, _, _ := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, &mocks.MockAttemptRepository{}, &mocks.MockCascadeProducer{}, zerolog.Nop())

	req := httptest.NewRequest(http.MethodGet, "/webhooks/cascade/whatsapp?hub.mode=subscribe&hub.verify_token="+testVerifyToken+"&hub.challenge=CHALLENGE123", nil)
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "CHALLENGE123", rec.Body.String(), "handshake эхо-возвращает hub.challenge")
}

func TestWebhook_GETVerificationWrongToken(t *testing.T) {
	channelRepo, _, _ := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, &mocks.MockAttemptRepository{}, &mocks.MockCascadeProducer{}, zerolog.Nop())

	req := httptest.NewRequest(http.MethodGet, "/webhooks/cascade/whatsapp?hub.mode=subscribe&hub.verify_token=WRONG&hub.challenge=X", nil)
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)

	assert.Equal(t, http.StatusForbidden, rec.Code)
}

func TestWebhook_DeliveredStatus(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)

	attemptID := uuid.New()
	deliveryID := uuid.New()
	attempt := &domain.DeliveryAttempt{
		ID:          attemptID,
		DeliveryID:  deliveryID,
		ChannelType: Name,
		Status:      domain.AttemptPending,
	}
	attemptRepo.On("GetByProviderRef", mock.Anything, "wamid.DELIVERED").Return(attempt, nil)

	var published cascadekafka.CascadeAttemptResultEvent
	producer.On("PublishAttemptResult", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		published = args.Get(1).(cascadekafka.CascadeAttemptResultEvent)
	}).Return(nil)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.DELIVERED", "delivered"))

	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	assert.Equal(t, "delivered", published.Status)
	assert.Equal(t, attemptID.String(), published.AttemptID)
	assert.Equal(t, deliveryID.String(), published.DeliveryID)
	assert.Equal(t, Name, published.ChannelType)
	assert.Equal(t, "wamid.DELIVERED", published.ProviderRef)

	channelRepo.AssertExpectations(t)
	attemptRepo.AssertExpectations(t)
	producer.AssertExpectations(t)
}

func TestWebhook_ReadStatusMeansDelivered(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)

	attempt := &domain.DeliveryAttempt{ID: uuid.New(), DeliveryID: uuid.New(), Status: domain.AttemptPending}
	attemptRepo.On("GetByProviderRef", mock.Anything, "wamid.READ").Return(attempt, nil)
	producer.On("PublishAttemptResult", mock.Anything, mock.Anything).Return(nil)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())
	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.READ", "read"))

	require.Equal(t, http.StatusOK, rec.Code)
	producer.AssertCalled(t, "PublishAttemptResult", mock.Anything, mock.MatchedBy(func(e cascadekafka.CascadeAttemptResultEvent) bool {
		return e.Status == "delivered"
	}))
}

func TestWebhook_FailedStatusWithError(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)

	attempt := &domain.DeliveryAttempt{ID: uuid.New(), DeliveryID: uuid.New(), Status: domain.AttemptPending}
	attemptRepo.On("GetByProviderRef", mock.Anything, "wamid.FAILED").Return(attempt, nil)

	var published cascadekafka.CascadeAttemptResultEvent
	producer.On("PublishAttemptResult", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		published = args.Get(1).(cascadekafka.CascadeAttemptResultEvent)
	}).Return(nil)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())
	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.FAILED", "failed",
		map[string]interface{}{"code": 131047, "title": "Re-engagement message", "message": "re-engagement"}))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "failed", published.Status)
	assert.Contains(t, published.ErrorMessage, "Re-engagement message")
}

func TestWebhook_SentStatusAcknowledgedWithoutResult(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.SENT", "sent"))

	require.Equal(t, http.StatusOK, rec.Code, "sent не имеет каскадной семантики — ack")
	attemptRepo.AssertNotCalled(t, "GetByProviderRef", mock.Anything, mock.Anything)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_InvalidSignatureRejected(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	body, err := json.Marshal(waStatusPayload("wamid.X", "delivered"))
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/cascade/whatsapp", bytes.NewReader(body))
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString([]byte("deadbeef")))
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code, "невалидная подпись не помечает доставку")
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_MissingSignatureRejected(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	body, err := json.Marshal(waStatusPayload("wamid.X", "delivered"))
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/webhooks/cascade/whatsapp", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_TamperedPayloadRejected(t *testing.T) {
	// Подпись для одного тела, а отправлено другое — подпись не сходится
	channelRepo, _, producer := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, &mocks.MockAttemptRepository{}, producer, zerolog.Nop())

	signedBody, err := json.Marshal(waStatusPayload("wamid.OK", "delivered"))
	require.NoError(t, err)
	otherBody, err := json.Marshal(waStatusPayload("wamid.EVIL", "delivered"))
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/cascade/whatsapp", bytes.NewReader(otherBody))
	req.Header.Set("X-Hub-Signature-256", hubSignature(testAppSecret, signedBody))
	rec := httptest.NewRecorder()
	handler.Handle(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_UnconfiguredAppSecretRejected(t *testing.T) {
	channelRepo := &mocks.MockChannelRepository{}
	channelRepo.On("GetByType", mock.Anything, domain.ChannelType(Name)).Return(&domain.ChannelConfig{
		Config: map[string]interface{}{},
	}, nil)
	handler := NewWebhookHandler(channelRepo, &mocks.MockAttemptRepository{}, &mocks.MockCascadeProducer{}, zerolog.Nop())

	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.X", "delivered"))

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
}

func TestWebhook_UnknownWamidReturns404(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)
	attemptRepo.On("GetByProviderRef", mock.Anything, "wamid.UNKNOWN").Return(nil, domain.ErrAttemptNotFound)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())
	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.UNKNOWN", "delivered"))

	// Не-200: Meta ретраит вебхуки без 200 OK — закрывает гонку
	// «persist wamid vs первый быстрый статус».
	assert.Equal(t, http.StatusNotFound, rec.Code)
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_LateDuplicate(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)

	attempt := &domain.DeliveryAttempt{
		ID:          uuid.New(),
		DeliveryID:  uuid.New(),
		ChannelType: Name,
		Status:      domain.AttemptFailed, // уже финализирована
	}
	attemptRepo.On("GetByProviderRef", mock.Anything, "wamid.LATE").Return(attempt, nil)

	var published cascadekafka.CascadeAttemptResultEvent
	producer.On("PublishAttemptResult", mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		published = args.Get(1).(cascadekafka.CascadeAttemptResultEvent)
	}).Return(nil)

	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())
	rec := waPost(t, handler, testAppSecret, waStatusPayload("wamid.LATE", "delivered"))

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "late_duplicate", published.Status)
}

func TestWebhook_InboundMessageAcknowledged(t *testing.T) {
	channelRepo, attemptRepo, producer := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, attemptRepo, producer, zerolog.Nop())

	payload := map[string]interface{}{
		"object": "whatsapp_business_account",
		"entry": []interface{}{
			map[string]interface{}{
				"id": "WABA-ID",
				"changes": []interface{}{
					map[string]interface{}{
						"field": "messages",
						"value": map[string]interface{}{
							"messaging_product": "whatsapp",
							"messages": []interface{}{
								map[string]interface{}{
									"from": "79001234567",
									"id":   "wamid.INBOUND",
									"type": "text",
									"text": map[string]interface{}{"body": "спасибо"},
								},
							},
						},
					},
				},
			},
		},
	}

	rec := waPost(t, handler, testAppSecret, payload)
	require.Equal(t, http.StatusOK, rec.Code, "входящие сообщения — ack без статуса")
	producer.AssertNotCalled(t, "PublishAttemptResult", mock.Anything, mock.Anything)
}

func TestWebhook_EmptyStatusesPayloadOK(t *testing.T) {
	channelRepo, _, producer := newWebhookDeps(t)
	handler := NewWebhookHandler(channelRepo, &mocks.MockAttemptRepository{}, producer, zerolog.Nop())

	rec := waPost(t, handler, testAppSecret, waStatusPayload("", "sent"))
	require.Equal(t, http.StatusOK, rec.Code, "payload без коррелируемых статусов — ack")
}

// Guard: ResultPublisher хоста (*cascadekafka.CascadeProducer) удовлетворяет интерфейсу.
func TestWA_ResultPublisherInterface(t *testing.T) {
	var _ ResultPublisher = (*cascadekafka.CascadeProducer)(nil)
	_ = fmt.Sprint("")
}
