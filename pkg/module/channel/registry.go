package channel

import (
	"fmt"
	"sort"
	"sync"
)

// ConfigValues — конфигурация канала как JSONB-объект (delivery_channels.config).
// Значения после декодирования JSON: строки, bool, float64, вложенные объекты.
type ConfigValues map[string]interface{}

// Config — конфигурация канала для отправки. Хост собирает её из строки
// delivery_channels: идентификация канала + его config JSONB. Реализации
// Sender читают свои ключи через типизированные аксессуары (String/Int/Bool),
// не разбирая map-значения вручную.
type Config struct {
	// ChannelID — UUID строки delivery_channels (строкой).
	ChannelID string

	// ChannelType — тип канала, совпадает с ключом реестра.
	ChannelType string

	// Values — содержимое delivery_channels.config (JSONB).
	Values ConfigValues
}

// String возвращает строковое значение по ключу.
func (c Config) String(key string) (string, bool) {
	v, ok := c.Values[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

// Int возвращает целочисленное значение по ключу. Числа из JSON декодируются
// как float64 — это приведение выполняется здесь.
func (c Config) Int(key string) (int, bool) {
	v, ok := c.Values[key]
	if !ok {
		return 0, false
	}
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	default:
		return 0, false
	}
}

// Bool возвращает булево значение по ключу.
func (c Config) Bool(key string) (bool, bool) {
	v, ok := c.Values[key]
	if !ok {
		return false, false
	}
	b, ok := v.(bool)
	return b, ok
}

// Factory строит экземпляр Sender канала. Фабрика замыкается на
// инфраструктуре конкретного канала (Kafka producer, HTTP-клиент, метрики)
// в композиционном корне и вызывается реестром лениво — один раз, при первом
// Get соответствующего типа канала.
type Factory func() (Sender, error)

// Registry — реестр каналов каскада (ADR-0005, Д2/Д4): сопоставляет тип канала
// (строка из delivery_channels.channel_type, например "sms", "telegram") с
// фабрикой Sender. Множество каналов открыто: новый канал добавляется
// регистрацией фабрики на композиционном корне без правки enum'а в core.
// Валидация типа канала — lookup в реестре (Has/Get).
type Registry struct {
	mu        sync.Mutex
	factories map[string]Factory
	instances map[string]Sender
}

// NewRegistry создает пустой реестр каналов.
func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[string]Factory),
		instances: make(map[string]Sender),
	}
}

// Register регистрирует фабрику канала по имени типа. Пустое имя, nil-фабрика
// и повторная регистрация того же имени — ошибки (ошибки связывания
// композиционного корня должны падать на старте, а не молча перезаписываться).
func (r *Registry) Register(channelType string, factory Factory) error {
	if channelType == "" {
		return fmt.Errorf("реестр каналов: пустое имя типа канала")
	}
	if factory == nil {
		return fmt.Errorf("реестр каналов: nil-фабрика для канала %q", channelType)
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.factories[channelType]; exists {
		return fmt.Errorf("реестр каналов: канал %q уже зарегистрирован", channelType)
	}
	r.factories[channelType] = factory
	return nil
}

// Get возвращает Sender канала по имени типа, строя его фабрикой при первом
// обращении (и переиспользуя построенный экземпляр дальше). Неизвестное имя —
// ошибка со списком зарегистрированных типов.
func (r *Registry) Get(channelType string) (Sender, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if s, ok := r.instances[channelType]; ok {
		return s, nil
	}

	factory, ok := r.factories[channelType]
	if !ok {
		return nil, fmt.Errorf("реестр каналов: канал %q не зарегистрирован (зарегистрированы: %v)", channelType, r.namesLocked())
	}

	s, err := factory()
	if err != nil {
		return nil, fmt.Errorf("реестр каналов: ошибка построения канала %q: %w", channelType, err)
	}
	r.instances[channelType] = s
	return s, nil
}

// Has проверяет, зарегистрирован ли тип канала. Используется как валидация:
// множество каналов открыто, поэтому «допустимый тип» — это «тип, для которого
// зарегистрирован модуль».
func (r *Registry) Has(channelType string) bool {
	if channelType == "" {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.factories[channelType]
	return ok
}

// Names возвращает типы зарегистрированных каналов, отсортированные для
// детерминизма (порядок регистрации, диагностика).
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
