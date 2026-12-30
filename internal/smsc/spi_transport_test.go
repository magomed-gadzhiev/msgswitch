package smsc

import (
	"context"
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/internal/config"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// ---------------------------------------------------------------------------
// ResolveTransport — выбор транспорта по providers.transport с совместимостью
// по system_type (миграция 000146, тикет #75).
// ---------------------------------------------------------------------------

func TestResolveTransport_CompatMatrix(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		transport   string
		systemType  string
		want        string
	}{
		{"transport smpp по умолчанию", provider.TransportSMPP, "CMT", provider.TransportSMPP},
		{"compat: system_type SIMULATOR с дефолтным transport", provider.TransportSMPP, "SIMULATOR", provider.TransportSimulator},
		{"compat: пустой transport + SIMULATOR", "", "SIMULATOR", provider.TransportSimulator},
		{"compat: пустой transport + обычный провайдер", "", "CMT", provider.TransportSMPP},
		{"transport — источник истины: simulator поверх system_type", provider.TransportSimulator, "CMT", provider.TransportSimulator},
		{"неизвестный транспорт пробрасывается как есть", "http_generic", "CMT", "http_generic"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := &shared.Provider{ID: uuid.New(), Transport: tc.transport, SystemType: tc.systemType}
			assert.Equal(t, tc.want, ResolveTransport(p))
		})
	}
}

// ---------------------------------------------------------------------------
// SMPPTransport — SPI-транспорт поверх Sender+Pool: submit через async
// соединение со sliding window, поведение 1-в-1 с SenderFactory.For→SendMessageAsync.
// ---------------------------------------------------------------------------

// newFakeAsyncConnection создает AsyncConnection без TCP: тест-респондер
// читает PDU из WriterCh и отвечает через PendingResponses, как это делает
// reader-горутина реального соединения.
func newFakeAsyncConnection(providerID uuid.UUID, id string) *AsyncConnection {
	return &AsyncConnection{
		ID:         id,
		ProviderID: providerID,
		Bound:      true,
		WindowSem:  make(chan struct{}, 4),
		WriterCh:   make(chan []byte, 16),
		CreatedAt:  time.Now(),
		LastUsed:   time.Now().UnixNano(),
		cancel:     func() {},
		done:       make(chan struct{}),
	}
}

// respondSubmitSMResp имитирует reader-горутину: парсит sequence number из
// PDU и доставляет SubmitSMResponse с message_id.
func respondSubmitSMResp(t *testing.T, ac *AsyncConnection, messageID string) {
	t.Helper()
	for pdu := range ac.WriterCh {
		seq := binary.BigEndian.Uint32(pdu[12:16])
		ch, ok := ac.PendingResponses.Load(seq)
		if !ok {
			continue
		}
		ch.(chan *SubmitSMResponse) <- &SubmitSMResponse{
			MessageID:     messageID,
			CommandStatus: 0,
			SequenceNum:   seq,
		}
	}
}

func TestSMPPTransport_Submit_ReturnsProviderMessageIDAndConnectionID(t *testing.T) {
	t.Parallel()

	pool := NewPool(&config.WorkerConfig{})
	defer pool.Close()

	providerID := uuid.New()
	ac := newFakeAsyncConnection(providerID, "conn-1")
	pool.mu.Lock()
	pool.asyncConnections[providerID] = []*AsyncConnection{ac}
	pool.mu.Unlock()

	go respondSubmitSMResp(t, ac, "smpp-42")

	tr := NewSMPPTransport(pool)
	res, err := tr.Submit(context.Background(), &provider.Message{
		ID:          uuid.New().String(),
		Source:      "Sender",
		Destination: "79001234567",
		Text:        "hello",
	}, provider.Config{
		ProviderID:       providerID.String(),
		ProviderName:     "smpp-provider",
		Transport:        provider.TransportSMPP,
		ThroughputPerSec: 10,
	})
	require.NoError(t, err)
	assert.Equal(t, "smpp-42", res.ProviderMessageID, "provider message id из submit_sm_resp")
	assert.Equal(t, "conn-1", res.ConnectionID, "ID async-соединения для SentMessage.ConnectionID")

	// Слот sliding window освобождён после ответа.
	assert.Empty(t, ac.WindowSem, "слот window должен освободиться после ответа")
}

func TestSMPPTransport_Submit_Unavailable_WhenNoConnections(t *testing.T) {
	t.Parallel()

	pool := NewPool(&config.WorkerConfig{})
	defer pool.Close()

	providerID := uuid.New()
	tr := NewSMPPTransport(pool)
	_, err := tr.Submit(context.Background(), &provider.Message{ID: uuid.New().String()},
		provider.Config{ProviderID: providerID.String(), ProviderName: "offline-provider"})
	require.Error(t, err)
	require.ErrorIs(t, err, provider.ErrProviderUnavailable,
		"недоступность соединения должна распознаваться через ErrProviderUnavailable")
	assert.Contains(t, err.Error(), "недоступен",
		"текст ошибки сохраняется 1-в-1 для SentMessage.ErrorMessage")
}

func TestSMPPTransport_SetDLRCallback_ConvertsDeliverSMData(t *testing.T) {
	t.Parallel()

	pool := NewPool(&config.WorkerConfig{})
	defer pool.Close()

	tr := NewSMPPTransport(pool)

	var got provider.DLR
	tr.SetDLRCallback(func(e provider.DLR) { got = e })

	// Коллбек установлен на пул — транспорт сконвертировал SPI-тип.
	require.NotNil(t, pool.dlrCallback)

	providerID := uuid.New()
	pool.dlrCallback(&DeliverSMData{
		ProviderID:    providerID,
		SMPPMessageID: "smpp-42",
		Source:        "Sender",
		Destination:   "79001234567",
		Stat:          "DELIVRD",
		Err:           "000",
		Text:          "id:smpp-42 stat:DELIVRD",
		SubmitDate:    "260101000000",
		DoneDate:      "260101000001",
	})

	assert.Equal(t, providerID.String(), got.ProviderID)
	assert.Equal(t, "smpp-42", got.ProviderMessageID)
	assert.Equal(t, "Sender", got.Source)
	assert.Equal(t, "79001234567", got.Destination)
	assert.Equal(t, "DELIVRD", got.Stat)
	assert.Equal(t, "000", got.Err)
	assert.Equal(t, "id:smpp-42 stat:DELIVRD", got.Text)
	assert.Equal(t, "260101000000", got.SubmitDate)
	assert.Equal(t, "260101000001", got.DoneDate)
}

func TestDeliverSMDataFromDLR_RoundTrip(t *testing.T) {
	t.Parallel()

	providerID := uuid.New()
	orig := DeliverSMData{
		ProviderID:    providerID,
		SMPPMessageID: "smpp-42",
		Source:        "Sender",
		Destination:   "79001234567",
		Stat:          "UNDELIV",
		Err:           "001",
		Text:          "text",
		SubmitDate:    "sd",
		DoneDate:      "dd",
	}

	restored := DeliverSMDataFromDLR(orig.toDLR())

	assert.Equal(t, orig, restored, "конверсия туда-обратно должна быть точной")
}

// ---------------------------------------------------------------------------
// SimulatorTransport — SPI-транспорт поверх StubSender: stub-DLR расписание
// и фейковые соединения пула без TCP, поведение 1-в-1.
// ---------------------------------------------------------------------------

func TestSimulatorTransport_Submit_ReturnsStubID(t *testing.T) {
	t.Parallel()

	pool := NewPool(&config.WorkerConfig{})
	defer pool.Close()

	tr := NewSimulatorTransport(pool, nil, nil, "")
	providerID := uuid.New()
	res, err := tr.Submit(context.Background(), &provider.Message{
		ID:          uuid.New().String(),
		Source:      "Sender",
		Destination: "79001234567",
		Text:        "hello",
	}, provider.Config{
		ProviderID:   providerID.String(),
		ProviderName: "sim-provider",
		Transport:    provider.TransportSimulator,
	})
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(res.ProviderMessageID, "stub-"),
		"stub-DLR расписание сохраняется: id с префиксом stub-")
	assert.Empty(t, res.ConnectionID, "у симулятора нет соединений — ConnectionID пустой")
}

func TestSimulatorTransport_Connect_CreatesFakeConnection(t *testing.T) {
	t.Parallel()

	pool := NewPool(&config.WorkerConfig{})
	defer pool.Close()

	tr := NewSimulatorTransport(pool, nil, nil, "")
	providerID := uuid.New()
	require.NoError(t, tr.Connect(context.Background(), provider.Config{
		ProviderID:       providerID.String(),
		ProviderName:     "sim-provider",
		Transport:        provider.TransportSimulator,
		ThroughputPerSec: 5,
	}, 8))

	pool.mu.RLock()
	conns := pool.asyncConnections[providerID]
	pool.mu.RUnlock()

	require.Len(t, conns, 1, "фейковое соединение пула создаётся как раньше")
	assert.True(t, conns[0].Bound)
	assert.Nil(t, conns[0].Conn, "соединение симулятора — без TCP")
}
