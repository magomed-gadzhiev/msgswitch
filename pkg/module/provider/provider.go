// Package provider — публичный SPI модулей провайдеров (транспортов отправки)
// send-пайплайна msgswitch.
//
// См. docs/adr/0005-provider-and-channel-modules.md (решения Д1/Д2): модуль
// провайдера реализует send-путь пайплайна — submit сообщения провайдеру с
// возвратом provider message id — и опционально приём DLR. Модули — это
// compile-time Go-пакеты: фабрики регистрируются в Registry на композиционном
// корне (cmd/pipeline-worker), а экземпляр транспорта для конкретного
// провайдера выбирается из данных — по полю providers.transport (миграция
// 000146; шаблон — adapter_type у HLR-провайдеров).
//
// SPI сознательно свободен от SMPP-типов: сигнатуры состоят только из типов
// этого пакета. Пакет — публичный API: переименования и изменения сигнатур —
// SemVer-ломающее событие с первого дня (ADR-0005, Consequences).
package provider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

// Имена встроенных транспортов — ключи Registry. Значение поля
// providers.transport по умолчанию — 'smpp' (DDL), для симуляторов
// миграция 000146 проставляет 'simulator'. 'http' — generic HTTP-транспорт
// (ADR-0005, Д3): декларативный конфиг из providers.config, реализация —
// internal/module/httptransport.
const (
	TransportSMPP      = "smpp"
	TransportSimulator = "simulator"
	TransportHTTP      = "http"
)

// Transport — SPI модуля провайдера: send-путь SMS-пайплайна (ADR-0005, Д1).
//
// Реализации живут в module-пакетах (например, internal/smsc для smpp и
// simulator) и регистрируются фабриками в Registry на композиционном корне.
// Экземпляр транспорта — долгоживущий синглтон, обслуживающий всех
// провайдеров своего transport; вся специфика провайдера передаётся в Submit
// через Config.
type Transport interface {
	// Submit отправляет сообщение через транспорт провайдера и возвращает
	// результат отправки: provider message id (для SMPP — message_id из
	// submit_sm_resp; ключ сопоставления DLR) и, если транспорт оперирует
	// соединениями, идентификатор использованного соединения.
	//
	// Ошибки соединения с провайдером оборачиваются в UnavailableError —
	// так хост отличает «провайдер недоступен» от ошибки submit'а; и те и
	// другие транзитивны и ретраятся через sms.failed.
	Submit(ctx context.Context, msg *Message, cfg Config) (SubmitResult, error)
}

// SubmitResult — результат успешного Submit.
type SubmitResult struct {
	// ProviderMessageID — ID сообщения на стороне провайдера. Хост
	// сохраняет его как smpp_message_id: по нему сопоставляются DLR.
	ProviderMessageID string

	// ConnectionID — идентификатор соединения/канала, использованного для
	// отправки (для SMPP — ID async-соединения пула). Может быть пустым,
	// если транспорт не оперирует соединениями (например, симулятор).
	ConnectionID string
}

// Message — сообщение для отправки через транспорт провайдера.
//
// Переносит параметры SMS-submit'а, общие для всех транспортов; транспорты
// отображают их в свой протокол как есть (SMPP — в submit_sm PDU).
type Message struct {
	// ID — внутренний UUID сообщения (строкой). В логи и DLR уходит как есть.
	ID string

	// ClientID — внутренний UUID клиента; может быть пустым.
	ClientID string

	Source      string
	Destination string
	Text        string

	// Параметры submit'а. Хост передаёт их из данных маршрутизации;
	// нулевые значения — легальны (так отправляются сообщения пайплайна).
	ServiceType        string
	SourceAddrTON      int
	SourceAddrNPI      int
	DestAddrTON        int
	DestAddrNPI        int
	ESMClass           int
	ProtocolID         int
	PriorityFlag       int
	RegisteredDelivery int
	ReplaceIfPresent   int
	DataCoding         int
}

// Config — конфигурация транспорта для конкретного провайдера. Проекция
// строки providers, которой достаточно транспорту для отправки и
// подключения: host/port/креды/TON-NPI/throughput. Заполняется хостом из
// провайдера, прочитанного из БД.
type Config struct {
	ProviderID   string
	ProviderName string
	Transport    string
	SystemType   string

	// ConfigJSON — сырой providers.config (JSONB, миграция 000147).
	// SPI-дополнение под Д3 (generic HTTP-транспорт): схемы URL/auth/DLR
	// у HTTP-агрегаторов различаются только в полях JSONB-конфига, поэтому
	// хост передаёт конфиг как есть, а transporter парсит его по своей
	// схеме (для 'http' — internal/module/httptransport). Nil/пусто для
	// транспортов, которым декларативный конфиг не нужен (smpp/simulator).
	ConfigJSON json.RawMessage

	Host             string
	Port             int
	SystemID         string
	Password         string
	BindType         string // transceiver, transmitter, receiver
	BindTON          int
	BindNPI          int
	AddrTON          int
	AddrNPI          int
	AddressRange     string
	MaxConnections   int
	ThroughputPerSec int
}

// ErrProviderUnavailable — sentinel: транспорт не смог установить/найти
// соединение с провайдером. Проверяется errors.Is поверх UnavailableError.
var ErrProviderUnavailable = errors.New("provider transport unavailable")

// UnavailableError — ошибка недоступности провайдера. Текст ошибки пробрасывает
// причину из транспорта как есть (например, «провайдер X недоступен: нет
// доступных async соединений для провайдера Y»), а errors.Is по
// ErrProviderUnavailable позволяет хосту классифицировать её для трейса и
// метрик, не разбирая текст.
type UnavailableError struct {
	Err error
}

func (e *UnavailableError) Error() string {
	if e.Err == nil {
		return ErrProviderUnavailable.Error()
	}
	return e.Err.Error()
}

func (e *UnavailableError) Unwrap() error { return e.Err }

func (e *UnavailableError) Is(target error) bool { return target == ErrProviderUnavailable }

// NewUnavailableError оборачивает причину в UnavailableError.
func NewUnavailableError(err error) *UnavailableError {
	return &UnavailableError{Err: err}
}

var _ error = (*UnavailableError)(nil)

// Connector — опциональное расширение транспорта: установка соединений для
// провайдера при инициализации хоста (для SMPP — bind async-соединений пула с
// sliding window; для симулятора — фейковое соединение без TCP). windowSize —
// размер sliding window на соединение (pipeline.smpp_window_size).
type Connector interface {
	Connect(ctx context.Context, cfg Config, windowSize int) error
}

// providerConfigFormat используется в сообщениях об ошибках конфигурации.
func (c Config) String() string {
	return fmt.Sprintf("%s (transport=%s)", c.ProviderName, c.Transport)
}
