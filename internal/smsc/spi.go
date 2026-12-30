package smsc

import (
	"github.com/google/uuid"

	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// ResolveTransport возвращает имя транспорта провайдера для реестра
// pkg/module/provider (ADR-0005, Д2; миграция 000146).
//
// providers.transport — источник истины. Совместимость: пути создания
// провайдеров, которые ещё не проставляют transport (репозиторий Create
// вставляет без transport), оставляют DDL-дефолт 'smpp' — поэтому связка
// дефолтного 'smpp' с system_type='SIMULATOR' трактуется как 'simulator'.
// Неизвестное значение пробрасывается как есть — реестр вернёт ошибку,
// и misconfiguration всплывёт на старте/отправке, а не молча уйдёт в SMPP.
func ResolveTransport(p *shared.Provider) string {
	if p.Transport != "" && p.Transport != provider.TransportSMPP {
		return p.Transport
	}
	if IsSimulator(p) {
		return provider.TransportSimulator
	}
	return provider.TransportSMPP
}

// providerMessageToShared конвертирует SPI-сообщение во внутреннее
// shared.Message для Sender.SendMessageAsync / StubSender.SendMessageAsync.
func providerMessageToShared(m *provider.Message) *shared.Message {
	id, err := uuid.Parse(m.ID)
	if err != nil {
		id = uuid.Nil
	}
	var clientID *uuid.UUID
	if m.ClientID != "" {
		if cid, parseErr := uuid.Parse(m.ClientID); parseErr == nil {
			clientID = &cid
		}
	}
	return &shared.Message{
		ID:                 id,
		ClientID:           clientID,
		Source:             m.Source,
		Destination:        m.Destination,
		Text:               m.Text,
		ServiceType:        m.ServiceType,
		SourceAddrTON:      m.SourceAddrTON,
		SourceAddrNPI:      m.SourceAddrNPI,
		DestAddrTON:        m.DestAddrTON,
		DestAddrNPI:        m.DestAddrNPI,
		ESMClass:           m.ESMClass,
		ProtocolID:         m.ProtocolID,
		PriorityFlag:       m.PriorityFlag,
		RegisteredDelivery: m.RegisteredDelivery,
		ReplaceIfPresent:   m.ReplaceIfPresent,
		DataCoding:         m.DataCoding,
	}
}

// providerConfigToShared конвертирует SPI-конфиг провайдера во внутреннюю
// shared.Provider — проекция, которой достаточно Sender/Pool для отправки
// и bind (host/port/креды/TON-NPI/address_range/throughput).
func providerConfigToShared(c provider.Config) *shared.Provider {
	id, err := uuid.Parse(c.ProviderID)
	if err != nil {
		id = uuid.Nil
	}
	return &shared.Provider{
		ID:               id,
		Name:             c.ProviderName,
		Transport:        c.Transport,
		SystemType:       c.SystemType,
		Host:             c.Host,
		Port:             c.Port,
		SystemID:         c.SystemID,
		Password:         c.Password,
		BindType:         c.BindType,
		BindTON:          c.BindTON,
		BindNPI:          c.BindNPI,
		AddrTON:          c.AddrTON,
		AddrNPI:          c.AddrNPI,
		AddressRange:     c.AddressRange,
		MaxConnections:   c.MaxConnections,
		ThroughputPerSec: c.ThroughputPerSec,
		Active:           true,
	}
}

// toDLR конвертирует DeliverSMData из пула в SPI-тип provider.DLR
// (граница модуля: наружу идут только типы pkg/module/provider).
func (d *DeliverSMData) toDLR() provider.DLR {
	return provider.DLR{
		ProviderID:        d.ProviderID.String(),
		ProviderMessageID: d.SMPPMessageID,
		Source:            d.Source,
		Destination:       d.Destination,
		Stat:              d.Stat,
		Err:               d.Err,
		Text:              d.Text,
		SubmitDate:        d.SubmitDate,
		DoneDate:          d.DoneDate,
	}
}

// DeliverSMDataFromDLR — обратная конверсия provider.DLR → DeliverSMData для
// хоста (sender stage переиспользует buildDLRMessage поверх DeliverSMData).
// Неразбираемый ProviderID даёт uuid.Nil — сопоставление сообщений идёт по
// SMPPMessageID, ProviderID там только метаданные.
func DeliverSMDataFromDLR(e provider.DLR) DeliverSMData {
	providerID, err := uuid.Parse(e.ProviderID)
	if err != nil {
		providerID = uuid.Nil
	}
	return DeliverSMData{
		ProviderID:    providerID,
		SMPPMessageID: e.ProviderMessageID,
		Source:        e.Source,
		Destination:   e.Destination,
		Stat:          e.Stat,
		Err:           e.Err,
		Text:          e.Text,
		SubmitDate:    e.SubmitDate,
		DoneDate:      e.DoneDate,
	}
}
