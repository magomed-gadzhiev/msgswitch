package provider_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// fakeTransport — минимальный Transport для тестов реестра.
type fakeTransport struct {
	name string
}

func (f *fakeTransport) Submit(_ context.Context, _ *provider.Message, _ provider.Config) (provider.SubmitResult, error) {
	return provider.SubmitResult{ProviderMessageID: "fake-" + f.name}, nil
}

// fakeFactory — фабрика, считающая вызовы (для проверки ленивого построения 1 раз).
type fakeFactory struct {
	calls int
	tr    *fakeTransport
}

func (f *fakeFactory) Build() (provider.Transport, error) {
	f.calls++
	f.tr = &fakeTransport{name: "built"}
	return f.tr, nil
}

func TestRegistry_RegisterAndGet(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	f := &fakeFactory{}
	require.NoError(t, reg.Register("smpp", f.Build))

	tr, err := reg.Get("smpp")
	require.NoError(t, err)
	require.NotNil(t, tr)

	res, err := tr.Submit(context.Background(), &provider.Message{}, provider.Config{})
	require.NoError(t, err)
	assert.Equal(t, "fake-built", res.ProviderMessageID)
}

func TestRegistry_GetBuildsLazilyOnce(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	f := &fakeFactory{}
	require.NoError(t, reg.Register("smpp", f.Build))

	// Фабрика не вызывается до первого Get.
	assert.Equal(t, 0, f.calls, "фабрика должна вызываться лениво")

	tr1, err := reg.Get("smpp")
	require.NoError(t, err)
	tr2, err := reg.Get("smpp")
	require.NoError(t, err)

	assert.Same(t, tr1, tr2, "Get должен возвращать один и тот же экземпляр")
	assert.Equal(t, 1, f.calls, "фабрика должна строить транспорт один раз")
}

func TestRegistry_GetUnknownTransport(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	_, err := reg.Get("nonexistent")
	require.Error(t, err, "неизвестный транспорт должен давать ошибку")
	assert.Contains(t, err.Error(), "nonexistent")
}

func TestRegistry_RegisterDuplicate(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	require.NoError(t, reg.Register("smpp", func() (provider.Transport, error) {
		return &fakeTransport{name: "first"}, nil
	}))

	err := reg.Register("smpp", func() (provider.Transport, error) {
		return &fakeTransport{name: "second"}, nil
	})
	require.Error(t, err, "повторная регистрация того же транспорта должна давать ошибку")

	// Первый регистрант остаётся доступным.
	tr, getErr := reg.Get("smpp")
	require.NoError(t, getErr)
	res, subErr := tr.Submit(context.Background(), &provider.Message{}, provider.Config{})
	require.NoError(t, subErr)
	assert.Equal(t, "fake-first", res.ProviderMessageID)
}

func TestRegistry_RegisterEmptyName(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	err := reg.Register("", func() (provider.Transport, error) {
		return &fakeTransport{}, nil
	})
	require.Error(t, err, "пустое имя транспорта должно отклоняться")
}

func TestRegistry_RegisterNilFactory(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	err := reg.Register("smpp", nil)
	require.Error(t, err, "nil-фабрика должна отклоняться")
}

func TestRegistry_Names(t *testing.T) {
	t.Parallel()

	reg := provider.NewRegistry()
	require.NoError(t, reg.Register(provider.TransportSimulator, func() (provider.Transport, error) {
		return &fakeTransport{}, nil
	}))
	require.NoError(t, reg.Register(provider.TransportSMPP, func() (provider.Transport, error) {
		return &fakeTransport{}, nil
	}))

	names := reg.Names()
	assert.Equal(t, []string{provider.TransportSimulator, provider.TransportSMPP}, names,
		"имена должны быть отсортированы для детерминизма")
}

func TestRegistry_FactoryErrorPropagates(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	reg := provider.NewRegistry()
	require.NoError(t, reg.Register("smpp", func() (provider.Transport, error) {
		return nil, boom
	}))

	_, err := reg.Get("smpp")
	require.ErrorIs(t, err, boom, "ошибка фабрики должна пробрасываться из Get")
}
