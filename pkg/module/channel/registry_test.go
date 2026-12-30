package channel

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubSender — минимальная реализация Sender для тестов реестра.
type stubSender struct {
	calls int
}

func (s *stubSender) Send(ctx context.Context, attempt *Attempt, delivery *Delivery, cfg Config) (SendResult, error) {
	s.calls++
	return SendResult{ProviderRef: "stub-1"}, nil
}

func newStubFactory() func() (Sender, error) {
	var once sync.Once
	sender := &stubSender{}
	return func() (Sender, error) {
		once.Do(func() {})
		return sender, nil
	}
}

func TestRegistry_RegisterAndGet(t *testing.T) {
	r := NewRegistry()

	err := r.Register("telegram", func() (Sender, error) {
		return &stubSender{}, nil
	})
	require.NoError(t, err)

	sender, err := r.Get("telegram")
	require.NoError(t, err)
	require.NotNil(t, sender)
}

func TestRegistry_GetBuildsLazilyOnce(t *testing.T) {
	r := NewRegistry()

	factoryCalls := 0
	err := r.Register("sms", func() (Sender, error) {
		factoryCalls++
		return &stubSender{}, nil
	})
	require.NoError(t, err)

	first, err := r.Get("sms")
	require.NoError(t, err)
	second, err := r.Get("sms")
	require.NoError(t, err)

	assert.Same(t, first, second, "реестр должен кешировать построенный экземпляр")
	assert.Equal(t, 1, factoryCalls, "фабрика вызывается один раз")
}

func TestRegistry_RegisterErrors(t *testing.T) {
	r := NewRegistry()

	err := r.Register("", func() (Sender, error) { return &stubSender{}, nil })
	assert.Error(t, err, "пустое имя типа канала — ошибка")

	err = r.Register("sms", nil)
	assert.Error(t, err, "nil-фабрика — ошибка")

	err = r.Register("sms", func() (Sender, error) { return &stubSender{}, nil })
	require.NoError(t, err)

	err = r.Register("sms", func() (Sender, error) { return &stubSender{}, nil })
	assert.Error(t, err, "повторная регистрация того же имени — ошибка")
}

func TestRegistry_GetUnknown(t *testing.T) {
	r := NewRegistry()
	require.NoError(t, r.Register("sms", func() (Sender, error) { return &stubSender{}, nil }))

	_, err := r.Get("viber")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "viber")
	assert.Contains(t, err.Error(), "sms", "ошибка должна перечислять зарегистрированные типы")
}

func TestRegistry_Has(t *testing.T) {
	r := NewRegistry()
	require.NoError(t, r.Register("sms", func() (Sender, error) { return &stubSender{}, nil }))

	assert.True(t, r.Has("sms"))
	assert.False(t, r.Has("telegram"))
	assert.False(t, r.Has(""), "пустое имя не зарегистрировано")
}

func TestRegistry_Names(t *testing.T) {
	r := NewRegistry()
	require.NoError(t, r.Register("max_messenger", func() (Sender, error) { return &stubSender{}, nil }))
	require.NoError(t, r.Register("sms", func() (Sender, error) { return &stubSender{}, nil }))
	require.NoError(t, r.Register("flash_call", func() (Sender, error) { return &stubSender{}, nil }))

	assert.Equal(t, []string{"flash_call", "max_messenger", "sms"}, r.Names(), "имена отсортированы для детерминизма")
}

func TestRegistry_RegisterNewTypeWithoutEnumChange(t *testing.T) {
	// ADR-0005, Д4: новые типы каналов регистрируются фабрикой без правки
	// закрытого enum в core — ключ реестра это любая строка.
	r := NewRegistry()

	err := r.Register("telegram", func() (Sender, error) { return &stubSender{}, nil })
	require.NoError(t, err)
	require.True(t, r.Has("telegram"))

	err = r.Register("whatsapp", func() (Sender, error) { return &stubSender{}, nil })
	require.NoError(t, err)
	require.True(t, r.Has("whatsapp"))
}

func TestRegistry_GetFactoryError(t *testing.T) {
	r := NewRegistry()
	sentinel := errors.New("нет конфигурации")
	err := r.Register("broken", func() (Sender, error) { return nil, sentinel })
	require.NoError(t, err)

	_, err = r.Get("broken")
	require.Error(t, err)
	assert.True(t, errors.Is(err, sentinel), "ошибка фабрики должна оборачиваться, got: %v", err)
}
