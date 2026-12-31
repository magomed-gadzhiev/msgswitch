package sender

import (
	"errors"
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"

	"github.com/magomed-gadzhiev/msgswitch/internal/monitoring"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// deltaProviderUnreachable — текущее значение счётчика provider_unreachable.
func deltaProviderUnreachable() float64 {
	return testutil.ToFloat64(monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "provider_unreachable"))
}

// TestReportProviderUnavailable_Classification — хвост ревью фундамента (в):
// ветка ErrProviderUnavailable в processMessage не была покрыта тестом.
// Классификация вынесена в reportProviderUnavailable и проверяется напрямую:
// UnavailableError (в т.ч. завёрнутый) помечается и метрика растёт, обычная
// ошибка submit'а — нет.
func TestReportProviderUnavailable_Classification(t *testing.T) {
	t.Parallel()

	t.Run("UnavailableError → true и метрика provider_unreachable", func(t *testing.T) {
		stage := &Stage{logger: zerolog.Nop()}

		before := deltaProviderUnreachable()

		wrapped := fmt.Errorf("выбор транспорта %s для провайдера %s: %w",
			"http", "stub", provider.NewUnavailableError(errors.New("connection refused")))
		ok := stage.reportProviderUnavailable("trace-1", "11111111-1111-1111-1111-111111111111",
			"44444444-4444-4444-4444-444444444444", "stub", wrapped)
		assert.True(t, ok, "errors.Is по sentinel должен классифицировать обёрнутую UnavailableError")
		assert.Greater(t, deltaProviderUnreachable(), before,
			"метрика provider_unreachable должна инкрементироваться")
	})

	t.Run("обычная ошибка submit → false, метрика не растёт", func(t *testing.T) {
		stage := &Stage{logger: zerolog.Nop()}

		before := deltaProviderUnreachable()

		ok := stage.reportProviderUnavailable("trace-2", "22222222-2222-2222-2222-222222222222",
			"44444444-4444-4444-4444-444444444444", "stub", errors.New("submit отклонён (HTTP 400): invalid phone"))
		assert.False(t, ok)
		assert.Equal(t, before, deltaProviderUnreachable())
	})

	t.Run("не связанная с sentinel ошибка → false", func(t *testing.T) {
		stage := &Stage{logger: zerolog.Nop()}

		before := deltaProviderUnreachable()

		ok := stage.reportProviderUnavailable("trace-3", "33333333-3333-3333-3333-333333333333",
			"44444444-4444-4444-4444-444444444444", "stub", fmt.Errorf("получение провайдера: %w", errors.New("db down")))
		assert.False(t, ok)
		assert.Equal(t, before, deltaProviderUnreachable())
	})
}
