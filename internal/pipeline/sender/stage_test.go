package sender

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/internal/config"
	"github.com/magomed-gadzhiev/msgswitch/internal/pipeline"
	"github.com/magomed-gadzhiev/msgswitch/internal/queue"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
	"github.com/magomed-gadzhiev/msgswitch/internal/smsc"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// ---------------------------------------------------------------------------
// buildDLRMessage — регрессия на F-D1/F-D2 (docs/.../2026-04-21-fix-dlr-webhook-delivery.md)
// ---------------------------------------------------------------------------

// stubDLRLookup реализует dlrMessageLookup для юнит-теста без реального DB.
type stubDLRLookup struct {
	msg *shared.Message
	err error
}

func (s *stubDLRLookup) GetBySMPPMessageID(_ context.Context, _ string) (*shared.Message, error) {
	return s.msg, s.err
}

func TestBuildDLRMessage_PopulatesMessageIDAndClientID(t *testing.T) {
	t.Parallel()

	msgID := uuid.New()
	clientID := uuid.New()
	providerID := uuid.New()
	submittedAt := time.Now().Add(-5 * time.Minute)
	now := time.Now()

	repo := &stubDLRLookup{
		msg: &shared.Message{
			ID:          msgID,
			ClientID:    &clientID,
			SubmittedAt: &submittedAt,
		},
	}
	data := &smsc.DeliverSMData{
		SMPPMessageID: "provider-msg-xyz",
		ProviderID:    providerID,
		Stat:          "DELIVRD",
		Source:        "Sender",
		Destination:   "+79001234567",
		Text:          "id:provider-msg-xyz stat:DELIVRD",
	}

	dlrMsg, ok := buildDLRMessage(context.Background(), repo, data, now)

	require.True(t, ok, "должны успешно построить DLR когда message найден")
	require.NotNil(t, dlrMsg)
	assert.Equal(t, msgID, dlrMsg.MessageID, "MessageID должен быть populated из lookup")
	require.NotNil(t, dlrMsg.ClientID)
	assert.Equal(t, clientID, *dlrMsg.ClientID, "ClientID должен скопироваться из найденного message")
	assert.Equal(t, "provider-msg-xyz", dlrMsg.SMPPMessageID)
	assert.Equal(t, &providerID, dlrMsg.ProviderID)
	assert.Equal(t, "DELIVRD", dlrMsg.Stat)
	require.NotNil(t, dlrMsg.SubmitDate)
	assert.Equal(t, submittedAt, *dlrMsg.SubmitDate)
	require.NotNil(t, dlrMsg.DoneDate)
	assert.Equal(t, now, *dlrMsg.DoneDate)
}

func TestBuildDLRMessage_SkipsWhenMessageNotFound(t *testing.T) {
	t.Parallel()

	repo := &stubDLRLookup{msg: nil, err: nil}
	data := &smsc.DeliverSMData{
		SMPPMessageID: "unknown-smpp-id",
		ProviderID:    uuid.New(),
		Stat:          "DELIVRD",
	}

	dlrMsg, ok := buildDLRMessage(context.Background(), repo, data, time.Now())

	assert.False(t, ok, "должны skip publish когда сообщение не найдено")
	assert.Nil(t, dlrMsg)
}

func TestBuildDLRMessage_SkipsOnLookupError(t *testing.T) {
	t.Parallel()

	repo := &stubDLRLookup{msg: nil, err: errors.New("db connection lost")}
	data := &smsc.DeliverSMData{
		SMPPMessageID: "some-smpp-id",
		ProviderID:    uuid.New(),
		Stat:          "UNDELIV",
	}

	dlrMsg, ok := buildDLRMessage(context.Background(), repo, data, time.Now())

	assert.False(t, ok, "должны skip publish на lookup error")
	assert.Nil(t, dlrMsg)
}

func TestBuildDLRMessage_NilSubmittedAt(t *testing.T) {
	t.Parallel()

	clientID := uuid.New()
	repo := &stubDLRLookup{
		msg: &shared.Message{
			ID:          uuid.New(),
			ClientID:    &clientID,
			SubmittedAt: nil, // message ещё не submitted / поле пустое
		},
	}
	data := &smsc.DeliverSMData{
		SMPPMessageID: "some-id",
		ProviderID:    uuid.New(),
		Stat:          "ENROUTE",
	}

	dlrMsg, ok := buildDLRMessage(context.Background(), repo, data, time.Now())

	require.True(t, ok)
	require.NotNil(t, dlrMsg)
	assert.Nil(t, dlrMsg.SubmitDate, "SubmitDate должен остаться nil если message.SubmittedAt nil")
}

// ---------------------------------------------------------------------------
// routedToProviderMessage
// ---------------------------------------------------------------------------

func TestRoutedToProviderMessage_AllFields(t *testing.T) {
	t.Parallel()

	clientID := uuid.New()
	providerID := uuid.New()
	fallbackID := uuid.New()
	routeID := uuid.New()

	rm := &pipeline.RoutedMessage{
		SchemaVersion:      1,
		MessageID:          uuid.New(),
		Source:             "TestSender",
		Destination:        "+79001234567",
		Text:               "Hello from sender",
		ClientID:           &clientID,
		ProviderID:         providerID,
		FallbackProviderID: &fallbackID,
		RouteID:            &routeID,
		Priority:           3,
		RetryCount:         1,
		MaxRetries:         5,
		RoutedAt:           time.Now(),
		CreatedAt:          time.Now().Add(-time.Hour),
		Metadata:           map[string]interface{}{"key": "val"},
	}

	msg := routedToProviderMessage(rm)

	assert.Equal(t, rm.MessageID.String(), msg.ID)
	assert.Equal(t, clientID.String(), msg.ClientID)
	assert.Equal(t, rm.Source, msg.Source)
	assert.Equal(t, rm.Destination, msg.Destination)
	assert.Equal(t, rm.Text, msg.Text)
	assert.Equal(t, rm.Priority, msg.PriorityFlag)
}

func TestRoutedToProviderMessage_NilOptionalFields(t *testing.T) {
	t.Parallel()

	rm := &pipeline.RoutedMessage{
		SchemaVersion: 1,
		MessageID:     uuid.New(),
		Source:        "Src",
		Destination:   "+79009990000",
		Text:          "Hi",
		ProviderID:    uuid.New(),
		// ClientID, FallbackProviderID, RouteID are nil
	}

	msg := routedToProviderMessage(rm)

	assert.Empty(t, msg.ClientID, "nil ClientID даёт пустую строку в SPI-сообщении")
}

func TestRoutedToProviderMessage_ZeroValues(t *testing.T) {
	t.Parallel()

	rm := &pipeline.RoutedMessage{
		SchemaVersion: 1,
		MessageID:     uuid.New(),
		ProviderID:    uuid.New(),
		// All other fields are zero values
	}

	msg := routedToProviderMessage(rm)

	assert.Empty(t, msg.Source)
	assert.Empty(t, msg.Destination)
	assert.Empty(t, msg.Text)
	assert.Equal(t, 0, msg.PriorityFlag)
}

// TestProviderConfigFromShared_CopiesConfigAndConfigJSON проверяет проекцию
// провайдера из БД в SPI-конфиг: transport и сырой providers.config
// (json.RawMessage, миграция 000147) должны доезжать до транспорта —
// transporter парсит ConfigJSON по своей схеме (для http — см.
// internal/module/httptransport).
func TestProviderConfigFromShared_CopiesConfigAndConfigJSON(t *testing.T) {
	t.Parallel()

	raw := json.RawMessage(`{"base_url":"https://api.example.com"}`)
	p := &shared.Provider{
		ID:        uuid.New(),
		Name:      "twilio-like",
		Transport: "http",
		Config:    raw,
	}

	cfg := providerConfigFromShared(p)

	assert.Equal(t, "http", cfg.Transport)
	assert.JSONEq(t, string(raw), string(cfg.ConfigJSON))
}

// TestProviderConfigFromShared_EmptyConfigJSON — провайдер без config
// (NULL JSONB) проецируется с nil ConfigJSON: транспорт обязан считать это
// ошибкой конфигурации при Submit, а не паникой.
func TestProviderConfigFromShared_EmptyConfigJSON(t *testing.T) {
	t.Parallel()

	p := &shared.Provider{
		ID:        uuid.New(),
		Name:      "smpp-legacy",
		Transport: provider.TransportSMPP,
	}

	cfg := providerConfigFromShared(p)

	assert.Equal(t, provider.TransportSMPP, cfg.Transport)
	assert.Nil(t, cfg.ConfigJSON)
}

// ---------------------------------------------------------------------------
// transportFor — выбор транспорта из реестра по providers.transport с
// совместимостью по system_type (ADR-0005 Д2, миграция 000146).
// ---------------------------------------------------------------------------

// fakeTransport с именем — для проверки диспетчера stage.
type namedTransport struct {
	name string
}

func (f *namedTransport) Submit(_ context.Context, _ *provider.Message, _ provider.Config) (provider.SubmitResult, error) {
	return provider.SubmitResult{ProviderMessageID: f.name}, nil
}

func newTestTransports() *provider.Registry {
	reg := provider.NewRegistry()
	_ = reg.Register(provider.TransportSMPP, func() (provider.Transport, error) {
		return &namedTransport{name: "smpp-impl"}, nil
	})
	_ = reg.Register(provider.TransportSimulator, func() (provider.Transport, error) {
		return &namedTransport{name: "simulator-impl"}, nil
	})
	_ = reg.Register("http_generic", func() (provider.Transport, error) {
		return &namedTransport{name: "http-impl"}, nil
	})
	return reg
}

func TestStage_TransportFor_ResolvesByTransportField(t *testing.T) {
	t.Parallel()

	stage := &Stage{transports: newTestTransports()}

	cases := []struct {
		name string
		p    *shared.Provider
		want string
	}{
		{"transport=smpp", &shared.Provider{ID: uuid.New(), Transport: provider.TransportSMPP, SystemType: "CMT"}, "smpp-impl"},
		{"transport=simulator независимо от system_type", &shared.Provider{ID: uuid.New(), Transport: provider.TransportSimulator, SystemType: "CMT"}, "simulator-impl"},
		{"compat: system_type SIMULATOR с дефолтным smpp", &shared.Provider{ID: uuid.New(), Transport: provider.TransportSMPP, SystemType: "SIMULATOR"}, "simulator-impl"},
		{"compat: пустой transport + SIMULATOR", &shared.Provider{ID: uuid.New(), SystemType: "SIMULATOR"}, "simulator-impl"},
		{"неизвестный транспорт резолвится в реестр", &shared.Provider{ID: uuid.New(), Transport: "http_generic"}, "http-impl"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, tr, err := stage.transportFor(tc.p)
			require.NoError(t, err)
			res, subErr := tr.Submit(context.Background(), &provider.Message{}, provider.Config{})
			require.NoError(t, subErr)
			assert.Equal(t, tc.want, res.ProviderMessageID)
		})
	}
}

func TestStage_TransportFor_UnknownTransportErrors(t *testing.T) {
	t.Parallel()

	stage := &Stage{transports: newTestTransports()}
	name, _, err := stage.transportFor(&shared.Provider{ID: uuid.New(), Transport: "carrier_pigeon"})
	require.Error(t, err, "незарегистрированный транспорт должен дать ошибку — она уйдёт в sendErr/failed-путь")
	assert.Equal(t, "carrier_pigeon", name, "имя транспорта возвращается для трейса")
}

// ---------------------------------------------------------------------------
// RoutedMessage deserialization for processMessage
// ---------------------------------------------------------------------------

func TestRoutedMessage_RoundTrip(t *testing.T) {
	t.Parallel()

	clientID := uuid.New()
	routeID := uuid.New()
	fallback := uuid.New()

	rm := &pipeline.RoutedMessage{
		SchemaVersion:      1,
		MessageID:          uuid.New(),
		Source:             "App",
		Destination:        "+79009990000",
		Text:               "Test message",
		ClientID:           &clientID,
		ProviderID:         uuid.New(),
		FallbackProviderID: &fallback,
		RouteID:            &routeID,
		Priority:           2,
		RetryCount:         0,
		MaxRetries:         3,
		RoutedAt:           time.Now().Truncate(time.Millisecond),
		CreatedAt:          time.Now().Add(-time.Minute).Truncate(time.Millisecond),
		Metadata:           map[string]interface{}{"campaign": "test"},
	}

	data, err := rm.Serialize()
	require.NoError(t, err)

	decoded, err := pipeline.DeserializeRoutedMessage(data)
	require.NoError(t, err)

	// Verify the deserialized message matches the original
	assert.Equal(t, rm.SchemaVersion, decoded.SchemaVersion)
	assert.Equal(t, rm.MessageID, decoded.MessageID)
	assert.Equal(t, rm.Source, decoded.Source)
	assert.Equal(t, rm.Destination, decoded.Destination)
	assert.Equal(t, rm.Text, decoded.Text)
	assert.Equal(t, rm.ClientID, decoded.ClientID)
	assert.Equal(t, rm.ProviderID, decoded.ProviderID)
	assert.Equal(t, rm.FallbackProviderID, decoded.FallbackProviderID)
	assert.Equal(t, rm.RouteID, decoded.RouteID)
	assert.Equal(t, rm.Priority, decoded.Priority)
	assert.Equal(t, rm.RetryCount, decoded.RetryCount)
	assert.Equal(t, rm.MaxRetries, decoded.MaxRetries)

	// Verify routedToProviderMessage produces correct output
	require.NotNil(t, decoded.ClientID)
	msg := routedToProviderMessage(decoded)
	assert.Equal(t, decoded.MessageID.String(), msg.ID)
	assert.Equal(t, decoded.ClientID.String(), msg.ClientID)
}

func TestRoutedMessage_DeserializeInvalid(t *testing.T) {
	t.Parallel()

	_, err := pipeline.DeserializeRoutedMessage([]byte("not json"))
	require.Error(t, err)
}

// ---------------------------------------------------------------------------
// SentMessage construction pattern (used in processMessage)
// ---------------------------------------------------------------------------

func TestSentMessage_SuccessCase(t *testing.T) {
	t.Parallel()

	providerID := uuid.New()
	sentMsg := &pipeline.SentMessage{
		SchemaVersion: 1,
		MessageID:     uuid.New(),
		ProviderID:    providerID,
		SMPPMessageID: "SMPP-12345",
		Status:        "sent",
		SentAt:        time.Now(),
		SegmentsCount: 1,
		ConnectionID:  "conn-1",
	}

	data, err := sentMsg.Serialize()
	require.NoError(t, err)

	decoded, err := pipeline.DeserializeSentMessage(data)
	require.NoError(t, err)

	assert.Equal(t, "sent", decoded.Status)
	assert.Equal(t, "SMPP-12345", decoded.SMPPMessageID)
	assert.Nil(t, decoded.ErrorMessage)
	assert.Nil(t, decoded.ErrorCode)
}

func TestSentMessage_FailureCase(t *testing.T) {
	t.Parallel()

	errMsg := "connection refused"
	sentMsg := &pipeline.SentMessage{
		SchemaVersion: 1,
		MessageID:     uuid.New(),
		ProviderID:    uuid.New(),
		Status:        "failed",
		ErrorMessage:  &errMsg,
		SentAt:        time.Now(),
		SegmentsCount: 1,
		ConnectionID:  "conn-2",
	}

	data, err := sentMsg.Serialize()
	require.NoError(t, err)

	decoded, err := pipeline.DeserializeSentMessage(data)
	require.NoError(t, err)

	assert.Equal(t, "failed", decoded.Status)
	require.NotNil(t, decoded.ErrorMessage)
	assert.Equal(t, errMsg, *decoded.ErrorMessage)
	assert.Empty(t, decoded.SMPPMessageID)
}

// ---------------------------------------------------------------------------
// FailedMessage construction (used in retry path)
// ---------------------------------------------------------------------------

func TestFailedMessage_ForRetry(t *testing.T) {
	t.Parallel()

	msgID := uuid.New()
	clientID := uuid.New()

	rm := &pipeline.RoutedMessage{
		MessageID:   msgID,
		Source:      "App",
		Destination: "+79001234567",
		Text:        "Retry me",
		ClientID:    &clientID,
		ProviderID:  uuid.New(),
		Priority:    1,
		RetryCount:  1,
		MaxRetries:  3,
		CreatedAt:   time.Now(),
		Metadata:    map[string]interface{}{"key": "val"},
	}

	// Simulate what processMessage does when both providers fail
	failedMsg := &queue.FailedMessage{
		MessageID:  rm.MessageID,
		Error:      "send_failed",
		ErrorCode:  "send_failed",
		RetryCount: rm.RetryCount + 1,
		FailedAt:   time.Now(),
		KafkaMessage: &queue.KafkaMessage{
			ID:          rm.MessageID.String(),
			MessageID:   rm.MessageID,
			Source:      rm.Source,
			Destination: rm.Destination,
			Text:        rm.Text,
			ClientID:    rm.ClientID,
			Priority:    rm.Priority,
			RetryCount:  rm.RetryCount + 1,
			MaxRetries:  rm.MaxRetries,
			CreatedAt:   rm.CreatedAt,
			Metadata:    rm.Metadata,
		},
	}

	data, err := failedMsg.Serialize()
	require.NoError(t, err)

	decoded, err := queue.DeserializeFailed(data)
	require.NoError(t, err)

	assert.Equal(t, msgID, decoded.MessageID)
	assert.Equal(t, 2, decoded.RetryCount)
	require.NotNil(t, decoded.KafkaMessage)
	assert.Equal(t, rm.Source, decoded.KafkaMessage.Source)
	assert.Equal(t, rm.Destination, decoded.KafkaMessage.Destination)
	assert.Equal(t, 2, decoded.KafkaMessage.RetryCount)
	assert.Equal(t, 3, decoded.KafkaMessage.MaxRetries)
}

func TestFailedMessage_NoRetryWhenExhausted(t *testing.T) {
	t.Parallel()

	rm := &pipeline.RoutedMessage{
		MessageID:  uuid.New(),
		RetryCount: 3,
		MaxRetries: 3,
	}

	// In processMessage, this condition prevents publishing to sms.failed:
	// sendErr != nil && routedMsg.RetryCount < routedMsg.MaxRetries
	assert.False(t, rm.RetryCount < rm.MaxRetries,
		"should not retry when RetryCount >= MaxRetries")
}

func TestFailedMessage_RetryAllowed(t *testing.T) {
	t.Parallel()

	rm := &pipeline.RoutedMessage{
		MessageID:  uuid.New(),
		RetryCount: 2,
		MaxRetries: 3,
	}

	assert.True(t, rm.RetryCount < rm.MaxRetries,
		"should allow retry when RetryCount < MaxRetries")
}

// ---------------------------------------------------------------------------
// handleSendOutcome — регрессия на bug #13 (iter 2)
// (docs/.../2026-04-21-network-stats-*... see review feedback):
// при unreachable провайдере sendErr проходит через общий failed-path:
// SentMessage{status=failed} публикуется, failover или refund — по условиям.
// ---------------------------------------------------------------------------

// publishedMsg — захваченное обращение к producer.PublishAsync.
type publishedMsg struct {
	Topic   string
	Key     string
	Value   []byte
	Headers []sarama.RecordHeader
}

// capturingPublisher реализует messagePublisher и собирает все publish'ы.
type capturingPublisher struct {
	msgs []publishedMsg
}

func (p *capturingPublisher) PublishAsync(topic, key string, value []byte, headers []sarama.RecordHeader) {
	p.msgs = append(p.msgs, publishedMsg{
		Topic:   topic,
		Key:     key,
		Value:   append([]byte(nil), value...),
		Headers: headers,
	})
}

func (p *capturingPublisher) byTopic(topic string) []publishedMsg {
	var out []publishedMsg
	for _, m := range p.msgs {
		if m.Topic == topic {
			out = append(out, m)
		}
	}
	return out
}

func newTestStage(pub *capturingPublisher) *Stage {
	return &Stage{
		cfg: &config.Config{
			Kafka: config.KafkaConfig{
				TopicSent:   "sms.sent",
				TopicFailed: "sms.failed",
			},
		},
		logger:        zerolog.Nop(),
		testPublisher: pub,
	}
}

// TestHandleSendOutcome_UnreachableProvider_RetryAvailable проверяет что при
// sendErr (неважно — unreachable или submit failure) и RetryCount < MaxRetries:
//   - SentMessage{status=failed} публикуется в sms.sent
//   - FailedMessage публикуется в sms.failed для failover
func TestHandleSendOutcome_UnreachableProvider_RetryAvailable(t *testing.T) {
	t.Parallel()

	pub := &capturingPublisher{}
	stage := newTestStage(pub)

	providerID := uuid.New()
	clientID := uuid.New()
	routedMsg := &pipeline.RoutedMessage{
		SchemaVersion: 1,
		MessageID:     uuid.New(),
		Source:        "Sender",
		Destination:   "+79001234567",
		Text:          "Hello",
		ClientID:      &clientID,
		ProviderID:    providerID,
		RetryCount:    0,
		MaxRetries:    3,
		CreatedAt:     time.Now(),
	}

	sentMsg, err := stage.handleSendOutcome(context.Background(), sendOutcomeInput{
		routedMsg:      routedMsg,
		traceID:        "trace-1",
		sendErr:        errors.New("провайдер X недоступен: connection refused"),
		usedProviderID: providerID,
	})
	require.NoError(t, err)
	require.NotNil(t, sentMsg)
	assert.Equal(t, "failed", sentMsg.Status)
	assert.Equal(t, providerID, sentMsg.ProviderID)
	require.NotNil(t, sentMsg.ErrorMessage)
	assert.Contains(t, *sentMsg.ErrorMessage, "недоступен")

	// SentMessage{failed} published
	sent := pub.byTopic("sms.sent")
	require.Len(t, sent, 1, "должен быть один publish в sms.sent")
	assert.Equal(t, providerID.String(), sent[0].Key)

	// FailedMessage published для failover
	failed := pub.byTopic("sms.failed")
	require.Len(t, failed, 1, "должен быть один publish в sms.failed для failover retry")
	decoded, derr := queue.DeserializeFailed(failed[0].Value)
	require.NoError(t, derr)
	assert.Equal(t, routedMsg.MessageID, decoded.MessageID)
	assert.Equal(t, 1, decoded.RetryCount, "retry_count инкрементирован")
}

// TestHandleSendOutcome_UnreachableProvider_RetriesExhausted проверяет что при
// sendErr + RetryCount >= MaxRetries:
//   - FailedMessage НЕ публикуется (retries исчерпаны, failover бесполезен)
//   - SentMessage{status=failed} публикуется
//
// Refund при провале не нужен: TarifyMessage read-only, CommitCharge при
// sendErr != nil не вызывался — деньги не списаны.
func TestHandleSendOutcome_UnreachableProvider_RetriesExhausted(t *testing.T) {
	t.Parallel()

	pub := &capturingPublisher{}
	stage := newTestStage(pub)

	providerID := uuid.New()
	clientID := uuid.New()
	routedMsg := &pipeline.RoutedMessage{
		MessageID:  uuid.New(),
		ClientID:   &clientID,
		ProviderID: providerID,
		RetryCount: 3,
		MaxRetries: 3, // исчерпаны
	}

	sentMsg, err := stage.handleSendOutcome(context.Background(), sendOutcomeInput{
		routedMsg:      routedMsg,
		traceID:        "trace-2",
		sendErr:        errors.New("провайдер Y недоступен"),
		usedProviderID: providerID,
	})
	require.NoError(t, err)
	assert.Equal(t, "failed", sentMsg.Status)

	// FailedMessage НЕ опубликован — retries исчерпаны
	assert.Empty(t, pub.byTopic("sms.failed"), "sms.failed не должен публиковаться при исчерпанных retries")
	// SentMessage{failed} публикуется
	require.Len(t, pub.byTopic("sms.sent"), 1)
}

// ---------------------------------------------------------------------------
// Permanent-error classification (порт из legacy RetryManager cmd/worker):
// перманентные ESME-ошибки не должны попадать в retry-цикл sms.failed.
// ---------------------------------------------------------------------------

func TestIsPermanentSendError(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil error", nil, false},
		{"permanent dst", errors.New("submit failed: ESME_RINVDSTADR (0x0000000B)"), true},
		{"permanent lowercase", errors.New("smpp error: esme_rinvmsglen"), true},
		{"transient timeout", errors.New("context deadline exceeded"), false},
		{"transient refused", errors.New("провайдер X недоступен: connection refused"), false},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, isPermanentSendError(tc.err))
		})
	}
}

// TestHandleSendOutcome_PermanentError_NoRetryPublish: при перманентной
// ESME-ошибке и неисчерпанном retry-бюджете sms.failed НЕ публикуется —
// повторная отправка того же PDU бессмысленна; финальный failed уходит
// в sms.sent как обычно.
func TestHandleSendOutcome_PermanentError_NoRetryPublish(t *testing.T) {
	t.Parallel()

	pub := &capturingPublisher{}
	stage := newTestStage(pub)

	providerID := uuid.New()
	clientID := uuid.New()
	routedMsg := &pipeline.RoutedMessage{
		MessageID:  uuid.New(),
		ClientID:   &clientID,
		ProviderID: providerID,
		RetryCount: 0,
		MaxRetries: 3, // бюджет есть, но ошибка перманентная
	}

	sentMsg, err := stage.handleSendOutcome(context.Background(), sendOutcomeInput{
		routedMsg:      routedMsg,
		traceID:        "trace-3",
		sendErr:        errors.New("submit failed: ESME_RINVDSTADR"),
		usedProviderID: providerID,
	})
	require.NoError(t, err)
	assert.Equal(t, "failed", sentMsg.Status)

	assert.Empty(t, pub.byTopic("sms.failed"),
		"перманентная ошибка не должна публиковаться в sms.failed")
	require.Len(t, pub.byTopic("sms.sent"), 1,
		"финальный failed должен публиковаться в sms.sent")
}
