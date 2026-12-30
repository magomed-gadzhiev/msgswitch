package middleware

import (
	"context"

	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
)

// ClientRepository интерфейс для работы с клиентами
type ClientRepository interface {
	GetByAPIKey(ctx context.Context, apiKey string) (*shared.Client, error)
}
