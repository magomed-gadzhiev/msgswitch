package httptransport

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Схема декларативного конфига providers.config для transport='http'.
// Поля документированы в docs/how-to/connect-http-provider.md; примеры —
// там же (Twilio, SMSC.ru).

// authConfig — способ авторизации запроса провайдеру ИЛИ проверка входящего
// DLR-вебхука (секрет из config провайдера; вебхук без auth отклоняется —
// fail closed).
type authConfig struct {
	Type string `json:"type"` // basic | bearer | header | query

	// basic
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`

	// bearer
	Token string `json:"token,omitempty"`

	// header (запрос: произвольный заголовок; вебхук: ожидаемый заголовок)
	// и query (константный параметр query/формы)
	Name  string `json:"name,omitempty"`
	Value string `json:"value,omitempty"`
}

func (a *authConfig) validate(where string) error {
	if a == nil {
		return nil
	}
	switch a.Type {
	case "basic":
		if a.Username == "" || a.Password == "" {
			return fmt.Errorf("%s: auth.type=basic требует username и password", where)
		}
	case "bearer":
		if a.Token == "" {
			return fmt.Errorf("%s: auth.type=bearer требует token", where)
		}
	case "header":
		if a.Name == "" || a.Value == "" {
			return fmt.Errorf("%s: auth.type=header требует name и value", where)
		}
	case "query":
		if a.Name == "" || a.Value == "" {
			return fmt.Errorf("%s: auth.type=query требует name и value", where)
		}
	default:
		return fmt.Errorf("%s: неизвестный auth.type %q (basic|bearer|header|query)", where, a.Type)
	}
	return nil
}

type submitConfig struct {
	Method      string            `json:"method,omitempty"`       // default POST
	Path        string            `json:"path"`                   // с {{подстановками}}
	ContentType string            `json:"content_type,omitempty"` // form-urlencoded | application/json
	Params      map[string]string `json:"params,omitempty"`       // тело: form-поля или JSON-объект
	Query       map[string]string `json:"query,omitempty"`        // query-параметры URL
	TimeoutMS   int               `json:"timeout_ms,omitempty"`   // default 10000
}

type responseConfig struct {
	// MessageID — dotted-path по JSON-ответу, откуда берётся provider
	// message id: "sid", "data.message_id", "items.0.id".
	MessageID string `json:"message_id"`
}

type errorConfig struct {
	// Message — dotted-path по JSON-ответу с текстом ошибки при не-2xx.
	Message string `json:"message,omitempty"`
}

// dlrConfig — приём DLR-вебхука от провайдера. Auth обязательна: без неё
// любой, кто узнает URL, сможет пометить сообщение delivered.
type dlrConfig struct {
	Auth *authConfig `json:"auth"` // обязательна
	// MessageIDField — поле payload с provider message id
	// ("MessageSid" у Twilio, "id" у SMSC.ru).
	MessageIDField string `json:"message_id_field"`
	// StatusField — поле payload со статусом ("MessageStatus" у Twilio,
	// "status" у SMSC.ru).
	StatusField string `json:"status_field"`
	// StatusMap — статус провайдера → внутренний DLR-статус (словарь
	// messagestatus.FromDLRStat: DELIVRD, UNDELIV, EXPIRED, REJECTD).
	// Не попавший в маппинг статус доставляется как есть — вниз по потоку
	// неизвестный stat безопасно игнорируется (Message остаётся в sent).
	StatusMap map[string]string `json:"status_map,omitempty"`
}

// providerConfig — корень схемы providers.config для transport='http'.
type providerConfig struct {
	BaseURL  string            `json:"base_url"`
	Vars     map[string]string `json:"vars,omitempty"` // именованные константы (account_sid и т.п.)
	Auth     *authConfig       `json:"auth,omitempty"` // auth исходящего запроса
	Submit   *submitConfig     `json:"submit"`
	Response *responseConfig   `json:"response"`
	Error    *errorConfig      `json:"error,omitempty"`
	DLR      *dlrConfig        `json:"dlr,omitempty"`
}

// builtinVars — переменные, доступные в подстановках. Расширять этот набор
// можно только вместе с SPI: значения берутся из provider.Message/Config.
var builtinVars = []string{"phone", "text", "sender", "message_id", "client_id", "provider_id"}

func parseProviderConfig(raw json.RawMessage) (*providerConfig, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("providers.config пуст — для транспорта 'http' конфиг обязателен")
	}
	var pc providerConfig
	if err := json.Unmarshal(raw, &pc); err != nil {
		return nil, fmt.Errorf("providers.config не является валидным JSON: %w", err)
	}

	if pc.BaseURL == "" {
		return nil, fmt.Errorf("base_url обязателен")
	}
	if !strings.HasPrefix(pc.BaseURL, "http://") && !strings.HasPrefix(pc.BaseURL, "https://") {
		return nil, fmt.Errorf("base_url должен начинаться с http:// или https://")
	}
	if pc.Submit == nil || pc.Submit.Path == "" {
		return nil, fmt.Errorf("submit.path обязателен (шаблон пути запроса)")
	}
	if pc.Response == nil || pc.Response.MessageID == "" {
		return nil, fmt.Errorf("response.message_id обязателен (dotted-path к provider message id в ответе)")
	}
	for name := range pc.Vars {
		for _, b := range builtinVars {
			if name == b {
				return nil, fmt.Errorf("vars.%s перекрывает встроенную переменную — переименуйте", name)
			}
		}
	}
	if err := pc.Auth.validate("auth"); err != nil {
		return nil, err
	}
	return &pc, nil
}

// validateDLR проверяет DLR-секцию: auth обязательна (fail closed),
// message_id_field/status_field обязательны.
func (d *dlrConfig) validate() error {
	if d == nil {
		return fmt.Errorf("dlr-секция не настроена — вебхук для провайдера отклоняется")
	}
	if d.Auth == nil {
		return fmt.Errorf("dlr.auth обязательна: вебхук без секрета отклоняется (fail closed)")
	}
	if err := d.Auth.validate("dlr.auth"); err != nil {
		return err
	}
	if d.MessageIDField == "" {
		return fmt.Errorf("dlr.message_id_field обязателен")
	}
	if d.StatusField == "" {
		return fmt.Errorf("dlr.status_field обязателен")
	}
	return nil
}
