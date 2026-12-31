package httptransport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/internal/storage"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// capturedDLR — коллбек, запоминающий доставленные DLR.
type capturedDLR struct {
	mu   sync.Mutex
	dlrs []provider.DLR
}

func (c *capturedDLR) callback(d provider.DLR) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.dlrs = append(c.dlrs, d)
}

func (c *capturedDLR) all() []provider.DLR {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]provider.DLR, len(c.dlrs))
	copy(out, c.dlrs)
	return out
}

const providerUUID = "44444444-4444-4444-4444-444444444444"

// dlrConfigJSON — провайдер с настроенным DLR-вебхуком (bearer-секрет).
func dlrConfigJSON(auth string) string {
	return `{
	  "base_url": "https://api.example.com",
	  "submit": {"path": "/send", "params": {"to": "{{phone}}"}},
	  "response": {"message_id": "id"},
	  "dlr": {
	    "auth": ` + auth + `,
	    "message_id_field": "MessageSid",
	    "status_field": "MessageStatus",
	    "status_map": {"delivered": "DELIVRD", "failed": "UNDELIV", "undelivered": "UNDELIV", "expired": "EXPIRED"}
	  }
	}`
}

// newWebhookTransport строит транспорт с резолвером, отдающим конфиг configJSON
// для providerUUID.
func newWebhookTransport(t *testing.T, configJSON string, cb *capturedDLR) *Transport {
	t.Helper()
	tr, err := New(Options{
		ResolveConfig: func(_ context.Context, id string) (provider.Config, error) {
			if id != providerUUID {
				return provider.Config{}, storage.ErrNotFound
			}
			return provider.Config{
				ProviderID:   providerUUID,
				ProviderName: "stub",
				Transport:    "http",
				ConfigJSON:   []byte(configJSON),
			}, nil
		},
	})
	require.NoError(t, err)
	if cb != nil {
		tr.SetDLRCallback(cb.callback)
	}
	return tr
}

// postWebhook — POST {prefix}{providerID} с заданным content-type и телом.
func postWebhook(t *testing.T, tr *Transport, providerID, contentType, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerID, strings.NewReader(body))
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec, req)
	return rec
}

// TestWebhook_BearerAuth_DeliversMappedDLR — happy path: правильный bearer,
// Twilio-образный JSON-payload, статус маппится в DELIVRD.
func TestWebhook_BearerAuth_DeliversMappedDLR(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}
	tr := newWebhookTransport(t, dlrConfigJSON(`{"type": "bearer", "token": "wh-sec-1"}`), cap)

	req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
		strings.NewReader(`{"MessageSid": "SM8f10", "MessageStatus": "delivered"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer wh-sec-1")
	rec := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec, req)

	require.Equal(t, http.StatusNoContent, rec.Code, "body: %s", rec.Body.String())

	dlrs := cap.all()
	require.Len(t, dlrs, 1)
	assert.Equal(t, providerUUID, dlrs[0].ProviderID)
	assert.Equal(t, "SM8f10", dlrs[0].ProviderMessageID)
	assert.Equal(t, "DELIVRD", dlrs[0].Stat, "delivered должен маппиться в DELIVRD")
}

// TestWebhook_AuthIsRequired — fail closed: без dlr.auth (или с битой секцией)
// все запросы отклоняются, даже «правильные» по форме.
func TestWebhook_AuthIsRequired(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}

	t.Run("нет dlr-секции", func(t *testing.T) {
		cfg := `{"base_url": "https://x", "submit": {"path": "/s"}, "response": {"message_id": "id"}}`
		tr := newWebhookTransport(t, cfg, cap)
		rec := postWebhook(t, tr, providerUUID, "application/json", `{"MessageSid": "S", "MessageStatus": "delivered"}`)
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code, "нет dlr.auth — отклоняем всё")
		assert.Empty(t, cap.all(), "коллбек не должен вызываться")
	})

	t.Run("dlr.auth не задана", func(t *testing.T) {
		cfg := strings.Replace(dlrConfigJSON(`{"type": "bearer", "token": "t"}`),
			`"auth": {"type": "bearer", "token": "t"}`, `"auth": null`, 1)
		tr := newWebhookTransport(t, cfg, cap)
		rec := postWebhook(t, tr, providerUUID, "application/json", `{"MessageSid": "S", "MessageStatus": "delivered"}`)
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
		assert.Empty(t, cap.all())
	})
}

// TestWebhook_WrongSecretRejected — неверный секрет → 401, коллбек не зовётся.
func TestWebhook_WrongSecretRejected(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}
	tr := newWebhookTransport(t, dlrConfigJSON(`{"type": "bearer", "token": "wh-sec-1"}`), cap)

	rec := postWebhook(t, tr, providerUUID, "application/json", `{"MessageSid": "S", "MessageStatus": "delivered"}`)
	assert.Equal(t, http.StatusUnauthorized, rec.Code, "без Authorization вообще")
	assert.Empty(t, cap.all())

	req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
		strings.NewReader(`{"MessageSid": "S", "MessageStatus": "delivered"}`))
	req.Header.Set("Authorization", "Bearer wrong-secret")
	rec2 := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec2, req)
	assert.Equal(t, http.StatusUnauthorized, rec2.Code, "чужой секрет")
	assert.Empty(t, cap.all())
}

// TestWebhook_HeaderAuth — shared-secret в кастомном заголовке.
func TestWebhook_HeaderAuth(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}
	tr := newWebhookTransport(t, dlrConfigJSON(`{"type": "header", "name": "X-Webhook-Secret", "value": "h-sec"}`), cap)

	req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
		strings.NewReader(`{"MessageSid": "S1", "MessageStatus": "failed"}`))
	req.Header.Set("X-Webhook-Secret", "h-sec")
	rec := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec, req)
	require.Equal(t, http.StatusNoContent, rec.Code)

	dlrs := cap.all()
	require.Len(t, dlrs, 1)
	assert.Equal(t, "UNDELIV", dlrs[0].Stat)
}

// TestWebhook_QueryAuth_FormPayload — SMSC-образный сценарий: секрет в
// query/форме (SMSC.ru пересылает параметры URL обработчика в POST-теле),
// payload — form-urlencoded с числовым кодом статуса.
func TestWebhook_QueryAuth_FormPayload(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}
	cfg := `{
	  "base_url": "https://smsc.example",
	  "submit": {"path": "/rest/send/", "params": {"phone": "{{phone}}"}},
	  "response": {"message_id": "id"},
	  "dlr": {
	    "auth": {"type": "query", "name": "secret", "value": "q-sec"},
	    "message_id_field": "id",
	    "status_field": "status",
	    "status_map": {"1": "DELIVRD", "3": "EXPIRED", "20": "UNDELIV", "22": "UNDELIV", "23": "REJECTD"}
	  }
	}`
	tr := newWebhookTransport(t, cfg, cap)

	form := url.Values{}
	form.Set("id", "12345")
	form.Set("status", "1") // доставлено (коды статусов SMSC.ru)
	form.Set("phone", "+79001234567")
	form.Set("secret", "q-sec") // SMSC.ru пересылает параметры URL обработчика в POST-теле
	rec := postWebhook(t, tr, providerUUID, "application/x-www-form-urlencoded", form.Encode())
	require.Equal(t, http.StatusNoContent, rec.Code, "body: %s", rec.Body.String())

	dlrs := cap.all()
	require.Len(t, dlrs, 1)
	assert.Equal(t, "12345", dlrs[0].ProviderMessageID)
	assert.Equal(t, "DELIVRD", dlrs[0].Stat)

	// Секрет в query URL — тоже валидный путь (обработчик монтируется как
	// prefix-handler, query идёт вместе с запросом).
	form2 := url.Values{}
	form2.Set("id", "12346")
	form2.Set("status", "20")
	req := httptest.NewRequest(http.MethodPost,
		WebhookPathPrefix+providerUUID+"?secret=q-sec", strings.NewReader(form2.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec2 := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec2, req)
	require.Equal(t, http.StatusNoContent, rec2.Code)
	require.Len(t, cap.all(), 2)
	assert.Equal(t, "UNDELIV", cap.all()[1].Stat)
}

// TestWebhook_UnknownProviderNotFound — неизвестный провайдер → 404.
func TestWebhook_UnknownProviderNotFound(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}
	tr := newWebhookTransport(t, dlrConfigJSON(`{"type": "bearer", "token": "t"}`), cap)

	rec := postWebhook(t, tr, "55555555-5555-5555-5555-555555555555",
		"application/json", `{}`)
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Empty(t, cap.all())
}

// TestWebhook_BadRequests —method/path/payload-валидация.
func TestWebhook_BadRequests(t *testing.T) {
	t.Parallel()

	cap := &capturedDLR{}
	tr := newWebhookTransport(t, dlrConfigJSON(`{"type": "bearer", "token": "t"}`), cap)

	t.Run("GET отклоняется", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, WebhookPathPrefix+providerUUID, nil)
		rec := httptest.NewRecorder()
		tr.WebhookHandler().ServeHTTP(rec, req)
		assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	})

	t.Run("не-UUID в пути", func(t *testing.T) {
		rec := postWebhook(t, tr, "not-a-uuid", "application/json", `{}`)
		assert.Equal(t, http.StatusBadRequest, rec.Code)
	})

	t.Run("нет message id", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
			strings.NewReader(`{"MessageStatus": "delivered"}`))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		tr.WebhookHandler().ServeHTTP(rec, req)
		assert.Equal(t, http.StatusBadRequest, rec.Code)
	})

	t.Run("нет статуса", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
			strings.NewReader(`{"MessageSid": "S"}`))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		tr.WebhookHandler().ServeHTTP(rec, req)
		assert.Equal(t, http.StatusBadRequest, rec.Code)
	})

	t.Run("неизвестный статус доставляется как есть", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
			strings.NewReader(`{"MessageSid": "S9", "MessageStatus": "queued"}`))
		req.Header.Set("Authorization", "Bearer t")
		rec := httptest.NewRecorder()
		tr.WebhookHandler().ServeHTTP(rec, req)
		require.Equal(t, http.StatusNoContent, rec.Code,
			"queued — промежуточный статус Twilio; downstream игнорирует unknown безопасно")
		dlrs := cap.all()
		require.Len(t, dlrs, 1)
		assert.Equal(t, "queued", dlrs[0].Stat)
	})
}

// TestWebhook_NoCallbackRegistered — коллбек не зарегистрирован → 503
// (хост должен регистрировать его до начала приёма вебхуков).
func TestWebhook_NoCallbackRegistered(t *testing.T) {
	t.Parallel()

	tr := newWebhookTransport(t, dlrConfigJSON(`{"type": "bearer", "token": "t"}`), nil)

	req := httptest.NewRequest(http.MethodPost, WebhookPathPrefix+providerUUID,
		strings.NewReader(`{"MessageSid": "S", "MessageStatus": "delivered"}`))
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
}
