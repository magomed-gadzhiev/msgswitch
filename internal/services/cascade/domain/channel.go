package domain

// ChannelType представляет тип канала доставки.
//
// Начиная с ADR-0005 (Д4) множество каналов ОТКРЫТО: ChannelType — это
// произвольная строка-ключ реестра каналов (pkg/module/channel), а не закрытый
// enum. Константы ниже — известные core-типы, на которые опирается
// существующий код; новые каналы (telegram, whatsapp, ...) регистрируются
// модулями в реестре на композиционном корне без правки этого файла.
//
// Валидация типа канала — lookup в реестре (Registry.Has/Get), а не проверка
// против закрытого списка: тип валиден, если для него зарегистрирован модуль.
type ChannelType string

const (
	ChannelSMS          ChannelType = "sms"
	ChannelFlashCall    ChannelType = "flash_call"
	ChannelReverseCall  ChannelType = "reverse_call"
	ChannelMessenger    ChannelType = "messenger"
	ChannelMaxMessenger ChannelType = "max_messenger"
)

// String возвращает строковое представление типа канала
func (ct ChannelType) String() string {
	return string(ct)
}
