package smsc

import (
	"context"
	"fmt"

	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// SMPPTransport — модуль провайдера для SMPP-транспорта (ADR-0005, Д1).
// Поведение 1-в-1 с прежним dispatch SenderFactory.For→AsyncSender:
// submit идёт через async-соединение пула со sliding window (Sender.
// SendMessageAsync), недоступность соединения выдаётся как UnavailableError.
type SMPPTransport struct {
	pool   *Pool
	sender *Sender
}

// NewSMPPTransport создает SMPP-транспорт поверх пула соединений.
// Пул создаётся на композиционном корне и живёт столько же, сколько stage.
func NewSMPPTransport(pool *Pool) *SMPPTransport {
	return &SMPPTransport{
		pool:   pool,
		sender: NewSender(pool),
	}
}

// Submit отправляет сообщение через SMPP: берёт async-соединение провайдера
// из пула (sliding window) и ждёт submit_sm_resp. Ошибка соединения
// оборачивается в provider.UnavailableError, ошибка submit'а — как есть.
func (t *SMPPTransport) Submit(ctx context.Context, msg *provider.Message, cfg provider.Config) (provider.SubmitResult, error) {
	p := providerConfigToShared(cfg)

	conn, err := t.pool.GetAsyncConnection(p.ID)
	if err != nil {
		return provider.SubmitResult{}, provider.NewUnavailableError(
			fmt.Errorf("провайдер %s недоступен: %w", cfg.ProviderName, err))
	}

	smppMsgID, err := t.sender.SendMessageAsync(ctx, providerMessageToShared(msg), p, conn)
	if err != nil {
		return provider.SubmitResult{}, err
	}

	return provider.SubmitResult{
		ProviderMessageID: smppMsgID,
		ConnectionID:      conn.ID,
	}, nil
}

// Connect устанавливает async-соединение провайдера (bind с retry, как в
// прежнем init-цикле stage). Диспатч внутри пула по system_type='SIMULATOR'
// сохраняет легаси-семантику фейковых соединений для старых данных.
func (t *SMPPTransport) Connect(ctx context.Context, cfg provider.Config, windowSize int) error {
	_, err := t.pool.ConnectAsync(ctx, providerConfigToShared(cfg), windowSize)
	return err
}

// SetDLRCallback регистрирует приём DLR (deliver_sm): конвертирует
// smsc.DeliverSMData из пула в SPI-тип provider.DLR.
func (t *SMPPTransport) SetDLRCallback(cb provider.DLRCallback) {
	t.pool.SetDLRCallback(func(data *DeliverSMData) {
		cb(data.toDLR())
	})
}
