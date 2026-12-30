package smsc

import (
	"context"

	"github.com/magomed-gadzhiev/msgswitch/internal/queue"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// SimulatorTransport — модуль провайдера для SIMULATOR (ADR-0005, Д1).
// Поведение 1-в-1 с прежним StubSender: задержка/случайная ошибка,
// stub-DLR расписание (планируется внутри StubSender), фейковые соединения
// пула без TCP.
type SimulatorTransport struct {
	pool       *Pool
	configRepo StubConfigRepository
	stub       *StubSender
}

// NewSimulatorTransport создает симулятор-транспорт. configRepo грузит
// per-provider поведение из БД (nil — дефолты), dlrProducer/dlrTopic —
// прямой publish DLR симулятора (как раньше StubSender).
func NewSimulatorTransport(pool *Pool, configRepo StubConfigRepository, dlrProducer *queue.AsyncProducer, dlrTopic string) *SimulatorTransport {
	return &SimulatorTransport{
		pool:       pool,
		configRepo: configRepo,
		stub:       NewStubSender(configRepo, dlrProducer, dlrTopic),
	}
}

// Submit имитирует отправку через StubSender: возвращает ID с префиксом
// "stub-" и планирует DLR по расписанию. Соединений у симулятора нет —
// ConnectionID пустой.
func (t *SimulatorTransport) Submit(ctx context.Context, msg *provider.Message, cfg provider.Config) (provider.SubmitResult, error) {
	smppMsgID, err := t.stub.SendMessageAsync(ctx, providerMessageToShared(msg), providerConfigToShared(cfg), nil)
	if err != nil {
		return provider.SubmitResult{}, err
	}
	return provider.SubmitResult{ProviderMessageID: smppMsgID}, nil
}

// Connect создает фейковое соединение пула без TCP — как прежняя ветка
// IsSimulator в Pool.ConnectAsync (тот же лог, тот же throttler).
func (t *SimulatorTransport) Connect(ctx context.Context, cfg provider.Config, windowSize int) error {
	_, err := t.pool.ConnectSimulatorAsync(ctx, providerConfigToShared(cfg), windowSize)
	return err
}
