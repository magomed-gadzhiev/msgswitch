package httptransport

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// stubAggregator — Twilio-образный HTTP-агрегатор для тестов: фиксирует
// запрос (auth, путь, тело) и отвечает заготовленным JSON.
type stubAggregator struct {
	srv *httptest.Server

	gotAuth      string
	gotPath      string
	gotHeaders   http.Header
	gotQuery     url.Values
	gotForm      url.Values
	gotJSONBody  map[string]any
	gotRawBody   string
	respStatus   int
	respBody     string
	didRespondFn func(w http.ResponseWriter, r *http.Request)
}

func newStubAggregator(t *testing.T, status int, body string) *stubAggregator {
	t.Helper()
	st := &stubAggregator{respStatus: status, respBody: body}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		st.gotAuth = r.Header.Get("Authorization")
		st.gotPath = r.URL.Path
		st.gotHeaders = r.Header.Clone()
		st.gotQuery = r.URL.Query()
		body, rerr := io.ReadAll(r.Body)
		require.NoError(t, rerr)
		st.gotRawBody = string(body)
		ct := r.Header.Get("Content-Type")
		if strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
			form, perr := url.ParseQuery(st.gotRawBody)
			require.NoError(t, perr)
			st.gotForm = form
		} else if strings.HasPrefix(ct, "application/json") {
			require.NoError(t, json.Unmarshal([]byte(st.gotRawBody), &st.gotJSONBody))
		}
		if st.didRespondFn != nil {
			st.didRespondFn(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(st.respStatus)
		_, _ = w.Write([]byte(st.respBody))
	})
	st.srv = httptest.NewServer(mux)
	t.Cleanup(st.srv.Close)
	return st
}

func (s *stubAggregator) baseURL() string { return s.srv.URL }

// twilioFormConfig — конфиг в форме Twilio: basic auth {{account_sid}}:token,
// путь с подстановкой, form-urlencoded тело.
const twilioFormConfig = `{
  "base_url": "%s",
  "vars": {"account_sid": "AC7e17"},
  "auth": {"type": "basic", "username": "{{account_sid}}", "password": "tok-123"},
  "submit": {
    "path": "/2010-04-01/Accounts/{{account_sid}}/Messages.json",
    "content_type": "application/x-www-form-urlencoded",
    "params": {"To": "{{phone}}", "From": "{{sender}}", "Body": "{{text}}"}
  },
  "response": {"message_id": "sid"},
  "error": {"message": "message"}
}`

func newTestTransport(t *testing.T, opts Options) *Transport {
	t.Helper()
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{}
	}
	if opts.ResolveConfig == nil {
		opts.ResolveConfig = func(context.Context, string) (provider.Config, error) { return provider.Config{}, nil }
	}
	tr, err := New(opts)
	require.NoError(t, err)
	return tr
}

func testMessage() *provider.Message {
	return &provider.Message{
		ID:          "11111111-1111-1111-1111-111111111111",
		ClientID:    "22222222-2222-2222-2222-222222222222",
		Source:      "App",
		Destination: "+79001234567",
		Text:        "Hello, world",
	}
}

func cfgWithConfig(t *testing.T, raw string) provider.Config {
	t.Helper()
	return provider.Config{
		ProviderID:   "33333333-3333-3333-3333-333333333333",
		ProviderName: "stub",
		Transport:    "http",
		ConfigJSON:   json.RawMessage(raw),
	}
}

// TestSubmit_TwilioLikeFormBasicAuth — Twilio-образный сценарий: POST
// form-urlencoded с basic auth (username = account SID), путь с {{vars}},
// ответ {"sid": ...} → ProviderMessageID.
func TestSubmit_TwilioLikeFormBasicAuth(t *testing.T) {
	t.Parallel()

	stub := newStubAggregator(t, http.StatusOK, `{"sid": "SM8f10", "status": "queued"}`)
	tr := newTestTransport(t, Options{})

	res, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, sprintf(twilioFormConfig, stub.baseURL())))
	require.NoError(t, err)
	assert.Equal(t, "SM8f10", res.ProviderMessageID)

	// basic auth: AccountSid как username (форма Twilio API)
	require.Contains(t, stub.gotAuth, "Basic ")
	decoded, derr := decodeBasicAuth(stub.gotAuth)
	require.NoError(t, derr)
	assert.Equal(t, "AC7e17", decoded[0])
	assert.Equal(t, "tok-123", decoded[1])

	// путь с подстановкой vars
	assert.Equal(t, "/2010-04-01/Accounts/AC7e17/Messages.json", stub.gotPath)

	// form-поля с подстановками сообщения
	assert.Equal(t, "+79001234567", stub.gotForm.Get("To"))
	assert.Equal(t, "App", stub.gotForm.Get("From"))
	assert.Equal(t, "Hello, world", stub.gotForm.Get("Body"))
}

// TestSubmit_JSONBody — SMSC-образный сценарий: POST JSON-телом
// (rest/send), ответ с числовым id → строка.
func TestSubmit_JSONBody(t *testing.T) {
	t.Parallel()

	stub := newStubAggregator(t, http.StatusOK, `{"id": 12345, "cnt": 1}`)
	tr := newTestTransport(t, Options{})

	cfg := `{
	  "base_url": "%s",
	  "auth": {"type": "bearer", "token": "api-key-42"},
	  "submit": {
	    "path": "/rest/send/",
	    "content_type": "application/json",
	    "params": {"phone": "{{phone}}", "mes": "{{text}}", "sender": "{{sender}}"}
	  },
	  "response": {"message_id": "id"}
	}`
	res, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, sprintf(cfg, stub.baseURL())))
	require.NoError(t, err)
	assert.Equal(t, "12345", res.ProviderMessageID, "числовой id должен превращаться в строку")

	assert.Equal(t, "Bearer api-key-42", stub.gotAuth)
	require.NotNil(t, stub.gotJSONBody)
	assert.Equal(t, "+79001234567", stub.gotJSONBody["phone"])
	assert.Equal(t, "Hello, world", stub.gotJSONBody["mes"])
	assert.Equal(t, "App", stub.gotJSONBody["sender"])
}

// TestSubmit_HeaderAuthAndQueryParams — custom header + query-параметры.
func TestSubmit_HeaderAuthAndQueryParams(t *testing.T) {
	t.Parallel()

	stub := newStubAggregator(t, http.StatusOK, `{"data": {"message_id": "abc-9"}}`)
	tr := newTestTransport(t, Options{})

	cfg := `{
	  "base_url": "%s",
	  "auth": {"type": "header", "name": "X-Api-Key", "value": "key-77"},
	  "submit": {
	    "path": "/v1/sms",
	    "params": {"to": "{{phone}}", "body": "{{text}}"},
	    "query": {"api_version": "2", "account": "{{provider_id}}"}
	  },
	  "response": {"message_id": "data.message_id"}
	}`
	res, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, sprintf(cfg, stub.baseURL())))
	require.NoError(t, err)
	assert.Equal(t, "abc-9", res.ProviderMessageID, "вложенный dotted-path должен работать")

	assert.Equal(t, "key-77", stub.gotHeaders.Get("X-Api-Key"), "custom header auth")
	assert.Empty(t, stub.gotAuth, "Authorization не должен выставляться для header-auth")
	assert.Equal(t, "2", stub.gotQuery.Get("api_version"), "query-параметры должны подставляться")
	assert.Equal(t, "33333333-3333-3333-3333-333333333333", stub.gotQuery.Get("account"),
		"{{provider_id}} должен подставляться в query")
}

// TestSubmit_NetworkErrorIsUnavailable — сетевая ошибка обязана оборачиваться
// в provider.UnavailableError (errors.Is по sentinel), чтобы хост отличал
// «провайдер недоступен» от ошибки submit'а.
func TestSubmit_NetworkErrorIsUnavailable(t *testing.T) {
	t.Parallel()

	// Сервер, который никто не слушает: соединение не установится.
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()

	tr := newTestTransport(t, Options{})
	cfg := sprintf(twilioFormConfig, url)
	_, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, cfg))
	require.Error(t, err)
	assert.True(t, errors.Is(err, provider.ErrProviderUnavailable),
		"сетевая ошибка должна быть UnavailableError, got: %v", err)
}

// TestSubmit_Non2xx_ExtractsErrorMessage — отклонённый submit (HTTP 4xx/5xx)
// НЕ UnavailableError: тело ошибки разбирается по error.message.
func TestSubmit_Non2xx_ExtractsErrorMessage(t *testing.T) {
	t.Parallel()

	stub := newStubAggregator(t, http.StatusBadRequest, `{"code": 21211, "message": "The 'To' number is not a valid phone number"}`)
	tr := newTestTransport(t, Options{})

	_, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, sprintf(twilioFormConfig, stub.baseURL())))
	require.Error(t, err)
	assert.False(t, errors.Is(err, provider.ErrProviderUnavailable), "4xx — не «провайдер недоступен»")
	assert.Contains(t, err.Error(), "not a valid phone number")
}

// TestSubmit_MissingMessageID — ответ без указанного пути → ошибка, а не
// пустой ProviderMessageID (иначе DLR не сопоставится).
func TestSubmit_MissingMessageID(t *testing.T) {
	t.Parallel()

	stub := newStubAggregator(t, http.StatusOK, `{"oops": true}`)
	tr := newTestTransport(t, Options{})

	_, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, sprintf(twilioFormConfig, stub.baseURL())))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sid")
}

// TestSubmit_InvalidConfig — битый/неполный конфиг даёт ошибку конфигурации
// с именем провайдера.
func TestSubmit_InvalidConfig(t *testing.T) {
	t.Parallel()

	tr := newTestTransport(t, Options{})

	cases := map[string]string{
		"не JSON":         `{invalid`,
		"нет base_url":    `{"submit": {"path": "/x"}, "response": {"message_id": "id"}}`,
		"нет submit.path": `{"base_url": "https://x", "response": {"message_id": "id"}}`,
		"нет message_id":  `{"base_url": "https://x", "submit": {"path": "/x"}}`,
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := tr.Submit(context.Background(), testMessage(), cfgWithConfig(t, cfg))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "stub", "ошибка должна упоминать провайдера")
		})
	}
}

// TestExpand_UnknownPlaceholder — опечатка в подстановке должна падать, а не
// тихо отправлять пустое значение провайдеру.
func TestExpand_UnknownPlaceholder(t *testing.T) {
	t.Parallel()

	_, err := expand("Hello {{naame}}", map[string]string{"name": "x"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "naame")
}

// TestExpand_Builtins — встроенные переменные сообщения и провайдера.
func TestExpand_Builtins(t *testing.T) {
	t.Parallel()

	out, err := expand("{{phone}}|{{text}}|{{sender}}|{{message_id}}|{{provider_id}}", map[string]string{
		"phone": "+7", "text": "t", "sender": "s", "message_id": "m", "provider_id": "p",
	})
	require.NoError(t, err)
	assert.Equal(t, "+7|t|s|m|p", out)
}

// --- helpers -------------------------------------------------------------

func sprintf(format, arg string) string {
	return strings.ReplaceAll(format, "%s", arg)
}

func decodeBasicAuth(header string) ([]string, error) {
	const prefix = "Basic "
	if !strings.HasPrefix(header, prefix) {
		return nil, errors.New("не Basic")
	}
	payload, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(header, prefix))
	if err != nil {
		return nil, err
	}
	parts := strings.SplitN(string(payload), ":", 2)
	if len(parts) != 2 {
		return nil, errors.New("нет разделителя :")
	}
	return parts, nil
}
