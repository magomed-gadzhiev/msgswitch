package provider

// DLR — уведомление о статусе доставки, полученное транспортом от провайдера
// (для SMPP — из deliver_sm PDU).
type DLR struct {
	// ProviderID — внутренний UUID провайдера, от которого получен DLR.
	ProviderID string

	// ProviderMessageID — ID сообщения на стороне провайдера
	// (receipted_message_id). Ключ сопоставления с внутренним сообщением.
	ProviderMessageID string

	Source      string
	Destination string

	// Stat — статус доставки: DELIVRD, UNDELIV, EXPIRED, ...
	Stat string
	Err  string
	Text string

	SubmitDate string
	DoneDate   string
}

// DLRCallback — коллбек хоста, обрабатывающий DLR от провайдера.
type DLRCallback func(DLR)

// DLRReceiver — опциональное расширение транспорта: приём DLR от провайдера.
// Хост регистрирует коллбек один раз при инициализации (до Connect), после
// чего транспорт доставляет в него все входящие DLR.
type DLRReceiver interface {
	SetDLRCallback(cb DLRCallback)
}
