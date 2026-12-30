package provider

import (
	"fmt"
	"sort"
	"sync"
)

// Factory строит экземпляр транспорта. Фабрика замыкается на инфраструктуре
// конкретного транспорта (пул SMPP-соединений, producer очереди, репозитории)
// в композиционном корне и вызывается реестром лениво — один раз, при первом
// Get соответствующего транспорта.
type Factory func() (Transport, error)

// Registry — реестр транспортов провайдеров (ADR-0005, Д2): сопоставляет имя
// транспорта (providers.transport) с фабрикой, строит и кеширует экземпляры.
// Регистрация выполняется на композиционном корне (cmd/pipeline-worker/main.go).
type Registry struct {
	mu        sync.Mutex
	factories map[string]Factory
	instances map[string]Transport
}

// NewRegistry создает пустой реестр транспортов.
func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[string]Factory),
		instances: make(map[string]Transport),
	}
}

// Register регистрирует фабрику транспорта по имени. Пустое имя, nil-фабрика
// и повторная регистрация того же имени — ошибки (ошибки связывания
// композиционного корня должны падать на старте, а не молча перезаписываться).
func (r *Registry) Register(transport string, factory Factory) error {
	if transport == "" {
		return fmt.Errorf("реестр транспортов: пустое имя транспорта")
	}
	if factory == nil {
		return fmt.Errorf("реестр транспортов: nil-фабрика для транспорта %q", transport)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.factories[transport]; exists {
		return fmt.Errorf("реестр транспортов: транспорт %q уже зарегистрирован", transport)
	}
	r.factories[transport] = factory
	return nil
}

// Get возвращает транспорт по имени, строя его фабрикой при первом обращении
// (и переиспользуя построенный экземпляр дальше). Неизвестное имя — ошибка со
// списком зарегистрированных транспортов.
func (r *Registry) Get(transport string) (Transport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if tr, ok := r.instances[transport]; ok {
		return tr, nil
	}

	factory, ok := r.factories[transport]
	if !ok {
		return nil, fmt.Errorf("реестр транспортов: транспорт %q не зарегистрирован (зарегистрированы: %v)", transport, r.namesLocked())
	}

	tr, err := factory()
	if err != nil {
		return nil, fmt.Errorf("реестр транспортов: ошибка построения транспорта %q: %w", transport, err)
	}
	r.instances[transport] = tr
	return tr, nil
}

// Names возвращает имена зарегистрированных транспортов, отсортированные для
// детерминизма (порядок DLR-регистраций, диагностика).
func (r *Registry) Names() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.namesLocked()
}

func (r *Registry) namesLocked() []string {
	names := make([]string, 0, len(r.factories))
	for name := range r.factories {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
