package sms

import (
	"context"

	"github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/domain"
	cascadekafka "github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/infrastructure/kafka"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/channel"
)

// CascadeProducer — минимальный интерфейс producer для SMS адаптера
type CascadeProducer interface {
	PublishAttemptSend(ctx context.Context, cmd cascadekafka.CascadeAttemptSendCommand) error
}

// Adapter — SMS адаптер, публикует команду на отправку в Kafka.
// Реализует SPI модуля канала (pkg/module/channel, ADR-0005 Д4): Delivery
// передаётся явным параметром, а не через context value.
type Adapter struct {
	producer CascadeProducer
}

// NewAdapter создаёт новый SMS адаптер
func NewAdapter(producer CascadeProducer) *Adapter {
	return &Adapter{producer: producer}
}

// Send публикует команду на отправку SMS через Kafka.
func (a *Adapter) Send(ctx context.Context, attempt *channel.Attempt, delivery *channel.Delivery, cfg channel.Config) (channel.SendResult, error) {
	timeoutS := 30
	if v, ok := cfg.Int("timeout_s"); ok {
		timeoutS = v
	}

	cmd := cascadekafka.NewCascadeAttemptSendCommand(
		attempt.ID,
		attempt.DeliveryID,
		domain.ChannelSMS.String(),
		cfg.Values,
		delivery.Recipient,
		delivery.Text,
		timeoutS,
		delivery.RequestID,
	)

	return channel.SendResult{}, a.producer.PublishAttemptSend(ctx, cmd)
}
