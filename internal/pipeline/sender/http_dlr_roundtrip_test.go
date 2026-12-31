package sender

// Приёмочный сценарий тикета #76 (W2): сообщение доходит до Twilio-образного
// HTTP API (stub на httptest), затем DLR-вебхук с этим provider message id и
// статусом delivered доставляет DLR до коллбека хоста и — через хост-клей
// (DeliverSMDataFromDLR → buildDLRMessage) — до DLRMessage, который status
// stage переводит в delivered.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/internal/module/httptransport"
	"github.com/magomed-gadzhiev/msgswitch/internal/queue"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared/messagestatus"
	"github.com/magomed-gadzhiev/msgswitch/internal/smsc"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// twilioStub — Twilio-образный API: проверяет basic auth и форму запроса,
// возвращает JSON с sid.
type twilioStub struct {
	srv        *httptest.Server
	gotAuth    string
	gotForm    map[string]string
	gotPath    string
	sidCounter int
	mu         sync.Mutex
}

func newTwilioStub(t *testing.T) *twilioStub {
	t.Helper()
	st := &twilioStub{}
	st.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st.mu.Lock()
		defer st.mu.Unlock()
		st.gotAuth = r.Header.Get("Authorization")
		st.gotPath = r.URL.Path
		st.gotForm = map[string]string{}
		require.NoError(t, r.ParseForm())
		for k := range r.Form {
			st.gotForm[k] = r.Form.Get(k)
		}
		// Twilio: без базовой авторизации — 401
		if st.gotAuth == "" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "authenticate"})
			return
		}
		st.sidCounter++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sid":    "SM0000000000000000000000000000000" + string(rune('0'+st.sidCounter)),
			"status": "queued",
		})
	}))
	t.Cleanup(st.srv.Close)
	return st
}

func (s *twilioStub) lastSID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return "SM0000000000000000000000000000000" + string(rune('0'+s.sidCounter))
}

// capturingDLRHost — имитация host-клея sender stage: коллбек транспорта
// конвертирует provider.DLR через smsc.DeliverSMDataFromDLR в DeliverSMData
// и buildDLRMessage — в queue.DLRMessage (как publishDLR в stage.go).
type capturingDLRHost struct {
	ctx    context.Context
	lookup dlrMessageLookup
	now    time.Time

	mu      sync.Mutex
	dlrMsgs []*queue.DLRMessage
}

func (h *capturingDLRHost) callback(e provider.DLR) {
	data := smsc.DeliverSMDataFromDLR(e)
	dlrMsg, ok := buildDLRMessage(h.ctx, h.lookup, &data, h.now)
	h.mu.Lock()
	defer h.mu.Unlock()
	if ok {
		h.dlrMsgs = append(h.dlrMsgs, dlrMsg)
	}
}

func (h *capturingDLRHost) messages() []*queue.DLRMessage {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]*queue.DLRMessage, len(h.dlrMsgs))
	copy(out, h.dlrMsgs)
	return out
}

// sidCapturingLookup — dlrMessageLookup, который запоминает, по какому
// provider message id искали внутреннее сообщение (шов
// storage.MessageRepository.GetBySMPPMessageID).
type sidCapturingLookup struct {
	msg *shared.Message

	mu     sync.Mutex
	gotSID string
}

func (l *sidCapturingLookup) GetBySMPPMessageID(_ context.Context, smppMessageID string) (*shared.Message, error) {
	l.mu.Lock()
	l.gotSID = smppMessageID
	l.mu.Unlock()
	return l.msg, nil
}

func (l *sidCapturingLookup) queriedSID() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.gotSID
}

// TestHTTPTransport_Acceptance_SubmitAndDLRWebhook — приёмка: submit доходит
// до Twilio-образного API, DLR-вебхук переводит Message в delivered
// (через DLRMessage с Stat=DELIVRD и messagestatus.FromDLRStat).
func TestHTTPTransport_Acceptance_SubmitAndDLRWebhook(t *testing.T) {
	t.Parallel()

	// 1. Twilio-образный stub-агрегатор.
	stub := newTwilioStub(t)

	// 2. Внутреннее сообщение, которое мы «отправили».
	internalMsgID := uuid.New()
	clientID := uuid.New()
	providerID := uuid.New()

	// 3. Транспорт http с Twilio-образным providers.config
	//    (webhook-секрет — bearer).
	const cfg = `{
	  "base_url": "%s",
	  "vars": {"account_sid": "AC7e17"},
	  "auth": {"type": "basic", "username": "{{account_sid}}", "password": "auth-token"},
	  "submit": {
	    "path": "/2010-04-01/Accounts/{{account_sid}}/Messages.json",
	    "content_type": "application/x-www-form-urlencoded",
	    "params": {"To": "{{phone}}", "From": "{{sender}}", "Body": "{{text}}", "StatusCallback": "https://hub.example/webhooks/dlr/http/{{provider_id}}"}
	  },
	  "response": {"message_id": "sid"},
	  "error": {"message": "message"},
	  "dlr": {
	    "auth": {"type": "bearer", "token": "wh-sec-77"},
	    "message_id_field": "MessageSid",
	    "status_field": "MessageStatus",
	    "status_map": {"delivered": "DELIVRD", "failed": "UNDELIV", "undelivered": "UNDELIV"}
	  }
	}`
	rawCfg := strings.ReplaceAll(cfg, "%s", stub.srv.URL)

	// 4. Хост-клей: коллбек → DeliverSMDataFromDLR → buildDLRMessage.
	lookup := &sidCapturingLookup{msg: &shared.Message{
		ID:       internalMsgID,
		ClientID: &clientID,
	}}
	host := &capturingDLRHost{
		ctx:    context.Background(),
		lookup: lookup,
		now:    time.Now(),
	}

	tr, err := httptransport.New(httptransport.Options{
		ResolveConfig: func(_ context.Context, id string) (provider.Config, error) {
			return provider.Config{
				ProviderID:   providerID.String(),
				ProviderName: "twilio-like",
				Transport:    "http",
				ConfigJSON:   []byte(rawCfg),
			}, nil
		},
	})
	require.NoError(t, err)
	tr.SetDLRCallback(host.callback)

	// 5. Submit: сообщение доходит до API провайдера.
	res, err := tr.Submit(t.Context(), &provider.Message{
		ID:          internalMsgID.String(),
		ClientID:    clientID.String(),
		Source:      "App",
		Destination: "+79001234567",
		Text:        "Hello, Twilio-like world",
	}, provider.Config{ProviderID: providerID.String(), ProviderName: "twilio-like", Transport: "http", ConfigJSON: []byte(rawCfg)})
	require.NoError(t, err)
	require.NotEmpty(t, res.ProviderMessageID)
	sid := res.ProviderMessageID

	// Stub получил Twilio-образный запрос: basic auth (AccountSid:Token),
	// путь с {{account_sid}}, form-поля с подстановками и StatusCallback
	// с {{provider_id}}.
	assert.Contains(t, stub.gotAuth, "Basic ")
	assert.Equal(t, "/2010-04-01/Accounts/AC7e17/Messages.json", stub.gotPath)
	assert.Equal(t, "+79001234567", stub.gotForm["To"])
	assert.Equal(t, "Hello, Twilio-like world", stub.gotForm["Body"])
	assert.Equal(t,
		"https://hub.example/webhooks/dlr/http/"+providerID.String(),
		stub.gotForm["StatusCallback"], "{{provider_id}} подставлен в StatusCallback")

	// 6. Провайдер дёргает наш вебхук с sid и статусом delivered.
	webhookReq := httptest.NewRequest(http.MethodPost,
		httptransport.WebhookPathPrefix+providerID.String(),
		strings.NewReader(`{"MessageSid": "`+sid+`", "MessageStatus": "delivered"}`))
	webhookReq.Header.Set("Content-Type", "application/json")
	webhookReq.Header.Set("Authorization", "Bearer wh-sec-77")
	rec := httptest.NewRecorder()
	tr.WebhookHandler().ServeHTTP(rec, webhookReq)
	require.Equal(t, http.StatusNoContent, rec.Code, "body: %s", rec.Body.String())

	// 7. DLR доехал до DLRMessage: MessageID = внутренний uuid,
	//    SMPPMessageID = sid провайдера, Stat = DELIVRD.
	assert.Equal(t, sid, lookup.queriedSID(),
		"lookup должен вызываться по provider message id из вебхука")

	msgs := host.messages()
	require.Len(t, msgs, 1, "buildDLRMessage должен сопоставить sid с внутренним сообщением")
	dlrMsg := msgs[0]
	assert.Equal(t, internalMsgID, dlrMsg.MessageID)
	require.NotNil(t, dlrMsg.ClientID)
	assert.Equal(t, clientID, *dlrMsg.ClientID)
	assert.Equal(t, sid, dlrMsg.SMPPMessageID)
	assert.Equal(t, "DELIVRD", dlrMsg.Stat)

	// 8. Status stage переводит Message в delivered: messagestatus.FromDLRStat.
	status, known := messagestatus.FromDLRStat(dlrMsg.Stat)
	require.True(t, known)
	assert.Equal(t, messagestatus.Delivered, status,
		"цепочка вебхук → DLRMessage → status stage завершается статусом delivered")
}
