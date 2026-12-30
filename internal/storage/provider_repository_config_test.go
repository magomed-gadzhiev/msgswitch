package storage

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
)

// setupTestProviderDB открывает *storage.DB поверх TEST_DATABASE_URL
// (репозиторий провайдеров работает через *DB, а не pgxpool).
// Тест пропускается, если переменная не задана.
func setupTestProviderDB(t *testing.T) (*DB, func()) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set — пропускаем storage-интеграционный тест")
	}
	sqlDB, err := sql.Open("pgx", dsn)
	require.NoError(t, err, "sql.Open failed")
	db := &DB{sqlDB}
	cleanup := func() { _ = db.Close() }
	return db, cleanup
}

// newConfigTestProvider — провайдер с заполненными NOT NULL полями DDL
// и transport/config, которые хвост (а) должен уметь писать и читать.
func newConfigTestProvider(t *testing.T) *shared.Provider {
	t.Helper()
	now := time.Now()
	return &shared.Provider{
		ID:               uuid.New(),
		Name:             "cfg-test-" + uuid.NewString()[:8],
		Host:             "api.example.com",
		Port:             443,
		SystemID:         "sys-" + uuid.NewString()[:6],
		Password:         "pw",
		SystemType:       "HTTP",
		Transport:        "http",
		Config:           shared.NullJSON(`{"base_url":"https://api.example.com","response":{"message_id":"sid"}}`),
		BindType:         "transceiver",
		MaxConnections:   1,
		Active:           true,
		Priority:         0,
		ThroughputPerSec: 10,
		CreatedAt:        now,
		UpdatedAt:        now,
	}
}

// TestProviderRepository_ConfigRoundTrip — хвост ревью фундамента (а):
// INSERT/UPDATE обязаны писать transport и config, SELECT — читать их.
// Без этого http-провайдер, созданный через API, терял бы транспорт
// и декларативный конфиг (миграция 000147).
func TestProviderRepository_ConfigRoundTrip(t *testing.T) {
	db, cleanup := setupTestProviderDB(t)
	defer cleanup()

	ctx := context.Background()
	repo := NewProviderRepository(db)
	p := newConfigTestProvider(t)

	t.Run("Create пишет transport и config, GetByID читает", func(t *testing.T) {
		require.NoError(t, repo.Create(ctx, p))

		got, err := repo.GetByID(ctx, p.ID)
		require.NoError(t, err)
		assert.Equal(t, "http", got.Transport, "transport должен сохраняться при Create")
		require.NotNil(t, got.Config)
		assert.JSONEq(t, string(p.Config), string(got.Config), "config должен сохраняться при Create")

		t.Cleanup(func() { _, _ = db.ExecContext(ctx, `DELETE FROM providers WHERE id = $1`, p.ID) })
	})

	t.Run("Update пишет transport и config", func(t *testing.T) {
		require.NoError(t, repo.Create(ctx, p))
		t.Cleanup(func() { _, _ = db.ExecContext(ctx, `DELETE FROM providers WHERE id = $1`, p.ID) })

		p.Transport = "smpp"
		p.Config = shared.NullJSON(`{"base_url":"https://other.example.com"}`)
		p.UpdatedAt = time.Now()
		require.NoError(t, repo.Update(ctx, p))

		got, err := repo.GetByID(ctx, p.ID)
		require.NoError(t, err)
		assert.Equal(t, "smpp", got.Transport, "transport должен обновляться при Update")
		require.NotNil(t, got.Config)
		assert.JSONEq(t, string(p.Config), string(got.Config), "config должен обновляться при Update")
	})

	t.Run("Create с пустым transport нормализуется в 'smpp' (DDL-дефолт)", func(t *testing.T) {
		p2 := newConfigTestProvider(t)
		p2.Transport = ""
		p2.Config = nil
		require.NoError(t, repo.Create(ctx, p2))
		t.Cleanup(func() { _, _ = db.ExecContext(ctx, `DELETE FROM providers WHERE id = $1`, p2.ID) })

		got, err := repo.GetByID(ctx, p2.ID)
		require.NoError(t, err)
		assert.Equal(t, "smpp", got.Transport,
			"пустой transport должен нормализоваться в DDL-дефолт, а не писать ''")
		assert.Nil(t, got.Config, "nil config должен читаться как NULL → nil")
	})

	t.Run("ListByClientID и GetByIDAndClientID читают transport и config", func(t *testing.T) {
		// clients.client_id — FK: сеем минимального клиента (по образцу
		// seedTestReseller из test_helpers_test.go).
		clientID := uuid.New()
		_, clientErr := db.ExecContext(ctx,
			`INSERT INTO clients (id, name, api_key, secret, email, active, plan_id)
			 VALUES ($1, $2, $3, 'secret', $4, true,
			         (SELECT id FROM subscription_plans ORDER BY monthly_price_rub LIMIT 1))`,
			clientID, "cfg-test-client-"+clientID.String()[:8],
			"apikey-"+clientID.String()[:8], "cfg-client-"+clientID.String()[:8]+"@test.local")
		require.NoError(t, clientErr, "seed клиента не удался")

		linkID := uuid.New()
		// Подтест Update выше мутирует общий p — возвращаем http-значения
		// для проверки клиентских SELECT-ов.
		p.Transport = "http"
		p.Config = shared.NullJSON(`{"base_url":"https://api.example.com","response":{"message_id":"sid"}}`)
		require.NoError(t, repo.Create(ctx, p))
		_, execErr := db.ExecContext(ctx,
			`INSERT INTO client_providers (id, client_id, provider_id, ownership, active, created_at, updated_at)
			 VALUES ($1, $2, $3, 'private', true, NOW(), NOW())`,
			linkID, clientID, p.ID)
		require.NoError(t, execErr)
		t.Cleanup(func() {
			_, _ = db.ExecContext(ctx, `DELETE FROM client_providers WHERE id = $1`, linkID)
			_, _ = db.ExecContext(ctx, `DELETE FROM providers WHERE id = $1`, p.ID)
			_, _ = db.ExecContext(ctx, `DELETE FROM clients WHERE id = $1`, clientID)
		})

		list, err := repo.ListByClientID(ctx, clientID)
		require.NoError(t, err)
		require.Len(t, list, 1)
		assert.Equal(t, "http", list[0].Transport,
			"ListByClientID должен читать p.transport (хвост а)")
		require.NotNil(t, list[0].Config)
		assert.JSONEq(t, string(p.Config), string(list[0].Config),
			"ListByClientID должен читать p.config (хвост а)")

		one, err := repo.GetByIDAndClientID(ctx, p.ID, clientID)
		require.NoError(t, err)
		assert.Equal(t, "http", one.Transport,
			"GetByIDAndClientID должен читать p.transport (хвост а)")
		require.NotNil(t, one.Config)
		assert.JSONEq(t, string(p.Config), string(one.Config),
			"GetByIDAndClientID должен читать p.config (хвост а)")
	})
}
