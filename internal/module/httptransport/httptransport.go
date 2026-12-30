// Package httptransport — generic HTTP-транспорт провайдеров (ADR-0005, Д3).
//
// Большинство HTTP-агрегаторов класса Twilio/SMSC.ru различаются только
// формой запроса, стилем авторизации, разбором ответа и маппингом DLR —
// всё это выражается декларативным конфигом providers.config (JSONB,
// миграция 000147), который парсится здесь по схеме config.go. Полная
// документация полей и примеры (Twilio, SMSC.ru):
// docs/how-to/connect-http-provider.md.
//
// Transport реализует SPI pkg/module/provider:
//   - Submit — отправка сообщения провайдеру (базовый URL + шаблон запроса,
//     подстановки {{phone}}/{{text}}/{{sender}}/{{message_id}}/{{client_id}}/
//     {{provider_id}} и vars, auth basic/bearer/header/query, разбор ответа
//     по dotted-path);
//   - SetDLRCallback (DLRReceiver) — коллбек хоста, в который доставляются
//     DLR из вебхука;
//   - WebhookHandler — http.Handler DLR-вебхука, хост монтирует его на
//     metrics-сервер pipeline-worker по префиксу WebhookPathPrefix. Auth
//     вебхука обязательна и проверяется по секрету из config провайдера —
//     без настроенного dlr.auth все запросы отклоняются (fail closed).
//
// Ошибки соединения (DNS/TCP/таймаут) оборачиваются в
// provider.UnavailableError; отклонённый submit (HTTP 4xx/5xx) — обычная
// ошибка: обе транзитивны и ретраятся через sms.failed, но первая помечается
// хостом как provider_unreachable.
package httptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/magomed-gadzhiev/msgswitch/internal/storage"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// WebhookPathPrefix — префикс, по которому хост обязан смонтировать
// WebhookHandler: POST {prefix}{provider_id}. provider_id в пути выбирает
// провайдера — из его config берутся секрет auth и маппинг статусов.
const WebhookPathPrefix = "/webhooks/dlr/http/"

// maxResponseBytes — защита от агрессивных ответов агрегатора.
const maxResponseBytes = 1 << 20 // 1 MiB

// defaultSubmitTimeout — таймаут исходящего submit, если не задан
// submit.timeout_ms.
const defaultSubmitTimeout = 10 * time.Second

// ConfigResolver возвращает SPI-конфиг провайдера по его ID. Нужен вебхуку:
// секрет auth и маппинг статусов DLR живут в providers.config, а транспорт
// получает конфиг провайдера только в Submit. Ошибка storage.ErrNotFound
// трактуется как неизвестный провайдер (404), остальное — как временная
// недоступность источника (503).
type ConfigResolver func(ctx context.Context, providerID string) (provider.Config, error)

// Options — параметры построения транспорта.
type Options struct {
	// HTTPClient — переопределяется в тестах. По умолчанию клиент без
	// глобального таймаута (per-submit таймаут задаётся конфигом).
	HTTPClient *http.Client

	// ResolveConfig — обязательный резолвер конфига провайдера для вебхука.
	ResolveConfig ConfigResolver

	// Logger — опциональный; nil (не задан) → zerolog.Nop().
	Logger *zerolog.Logger
}

// Transport — generic HTTP-транспорт провайдеров. Доложивущий синглтон для
// всех провайдеров с transport='http' (конкретика провайдера — в Config).
type Transport struct {
	client  *http.Client
	resolve ConfigResolver
	logger  zerolog.Logger

	mu       sync.RWMutex
	callback provider.DLRCallback
}

var (
	_ provider.Transport   = (*Transport)(nil)
	_ provider.DLRReceiver = (*Transport)(nil)
)

// New строит транспорт. ResolveConfig обязателен: без него вебхук не может
// проверить auth и найти маппинг статусов провайдера.
func New(opts Options) (*Transport, error) {
	if opts.ResolveConfig == nil {
		return nil, errors.New("httptransport: Options.ResolveConfig обязателен (вебхуку нужен конфиг провайдера)")
	}
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{}
	}
	logger := zerolog.Nop()
	if opts.Logger != nil {
		logger = *opts.Logger
	}
	return &Transport{client: client, resolve: opts.ResolveConfig, logger: logger}, nil
}

// Submit отправляет сообщение провайдеру по декларативному конфигу и
// возвращает provider message id, разобранный из JSON-ответа.
func (t *Transport) Submit(ctx context.Context, msg *provider.Message, cfg provider.Config) (provider.SubmitResult, error) {
	pc, err := parseProviderConfig(cfg.ConfigJSON)
	if err != nil {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: %w", cfg.ProviderName, err)
	}

	vars, err := buildVars(msg, cfg, pc)
	if err != nil {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: %w", cfg.ProviderName, err)
	}

	endpoint, err := buildEndpoint(pc, vars)
	if err != nil {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: некорректный endpoint: %w", cfg.ProviderName, err)
	}

	body, contentType, err := buildBody(pc, vars)
	if err != nil {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: %w", cfg.ProviderName, err)
	}

	method := pc.Submit.Method
	if method == "" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return provider.SubmitResult{}, provider.NewUnavailableError(fmt.Errorf("провайдер %s: построение запроса: %w", cfg.ProviderName, err))
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("Accept", "application/json")
	applyAuth(req.Header, endpoint, pc.Auth, vars)

	timeout := defaultSubmitTimeout
	if pc.Submit.TimeoutMS > 0 {
		timeout = time.Duration(pc.Submit.TimeoutMS) * time.Millisecond
	}
	sendCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, err := t.client.Do(req.WithContext(sendCtx))
	if err != nil {
		return provider.SubmitResult{}, provider.NewUnavailableError(
			fmt.Errorf("провайдер %s недоступен: %w", cfg.ProviderName, err))
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return provider.SubmitResult{}, provider.NewUnavailableError(
			fmt.Errorf("провайдер %s: чтение ответа: %w", cfg.ProviderName, err))
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: submit отклонён (HTTP %d): %s",
			cfg.ProviderName, resp.StatusCode, extractErrorMessage(pc, respBody))
	}

	parsed, err := decodeJSONNumbered(respBody)
	if err != nil {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: ответ не является JSON: %w", cfg.ProviderName, err)
	}
	providerMsgID, err := jsonPath(parsed, pc.Response.MessageID)
	if err != nil {
		return provider.SubmitResult{}, fmt.Errorf("провайдер %s: provider message id недоступен в ответе (%s): %w",
			cfg.ProviderName, pc.Response.MessageID, err)
	}

	return provider.SubmitResult{ProviderMessageID: providerMsgID}, nil
}

// buildVars — значения подстановок: встроенные переменные сообщения +
// именованные константы из vars (перекрытие встроенных запрещено парсером).
func buildVars(msg *provider.Message, cfg provider.Config, pc *providerConfig) (map[string]string, error) {
	vars := map[string]string{
		"phone":       msg.Destination,
		"text":        msg.Text,
		"sender":      msg.Source,
		"message_id":  msg.ID,
		"client_id":   msg.ClientID,
		"provider_id": cfg.ProviderID,
	}
	for k, v := range pc.Vars {
		vars[k] = v
	}
	return vars, nil
}

// buildEndpoint собирает базовый URL + путь и query-параметры. Отдельный
// auth.type=query (константный секрет в query, встречается у агрегаторов
// вида «ключ в URL») добавляется сюда же.
func buildEndpoint(pc *providerConfig, vars map[string]string) (string, error) {
	path, err := expand(pc.Submit.Path, vars)
	if err != nil {
		return "", err
	}
	u, err := url.Parse(strings.TrimSuffix(pc.BaseURL, "/") + path)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for k, tpl := range pc.Submit.Query {
		v, err := expand(tpl, vars)
		if err != nil {
			return "", err
		}
		q.Set(k, v)
	}
	if pc.Auth != nil && pc.Auth.Type == "query" {
		name, err := expand(pc.Auth.Name, vars)
		if err != nil {
			return "", err
		}
		val, err := expand(pc.Auth.Value, vars)
		if err != nil {
			return "", err
		}
		q.Set(name, val)
	}
	if len(q) > 0 {
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
}

// buildBody формирует тело: form-urlencoded (значения кодируются
// url.Values) или JSON-объект. Отдельный auth.type=query добавляется
// в query-параметры здесь же (applyAuth работает только с заголовками).
func buildBody(pc *providerConfig, vars map[string]string) ([]byte, string, error) {
	ct := pc.Submit.ContentType
	switch ct {
	case "", "application/x-www-form-urlencoded":
		form := url.Values{}
		for k, tpl := range pc.Submit.Params {
			v, err := expand(tpl, vars)
			if err != nil {
				return nil, "", err
			}
			form.Set(k, v)
		}
		return []byte(form.Encode()), "application/x-www-form-urlencoded", nil
	case "application/json":
		if len(pc.Submit.Params) == 0 {
			return []byte("{}"), ct, nil
		}
		obj := make(map[string]string, len(pc.Submit.Params))
		for k, tpl := range pc.Submit.Params {
			v, err := expand(tpl, vars)
			if err != nil {
				return nil, "", err
			}
			obj[k] = v
		}
		raw, err := json.Marshal(obj)
		if err != nil {
			return nil, "", err
		}
		return raw, ct, nil
	default:
		return nil, "", fmt.Errorf("неподдерживаемый submit.content_type %q (form-urlencoded или application/json)", ct)
	}
}

// applyAuth применяет header-based auth (basic/bearer/header). query-auth
// к URL применяется в buildEndpoint-пути вызова (applyQueryAuth).
func applyAuth(h http.Header, endpoint string, a *authConfig, vars map[string]string) {
	switch aType(a) {
	case "basic":
		user, _ := expand(a.Username, vars)
		pass, _ := expand(a.Password, vars)
		h.Set("Authorization", "Basic "+basicToken(user, pass))
	case "bearer":
		tok, _ := expand(a.Token, vars)
		h.Set("Authorization", "Bearer "+tok)
	case "header":
		name, _ := expand(a.Name, vars)
		val, _ := expand(a.Value, vars)
		h.Set(name, val)
	}
}

func aType(a *authConfig) string {
	if a == nil {
		return ""
	}
	return a.Type
}

// extractErrorMessage достаёт текст ошибки из не-2xx ответа (error.message),
// с деградацией до сырого тела, обрезанного до 200 символов.
func extractErrorMessage(pc *providerConfig, body []byte) string {
	if pc.Error != nil && pc.Error.Message != "" {
		if parsed, err := decodeJSONNumbered(body); err == nil {
			if msg, err := jsonPath(parsed, pc.Error.Message); err == nil && msg != "" {
				return msg
			}
		}
	}
	s := strings.TrimSpace(string(body))
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}

// SetDLRCallback реализует provider.DLRReceiver: хост регистрирует коллбек
// один раз при инициализации; вебхук доставляет в него DLR.
func (t *Transport) SetDLRCallback(cb provider.DLRCallback) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.callback = cb
}

func (t *Transport) getCallback() provider.DLRCallback {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.callback
}

// WebhookHandler возвращает обработчик DLR-вебхука. Хост монтирует его на
// metrics-сервер pipeline-worker: mux.Handle(WebhookPathPrefix, tr.WebhookHandler()).
func (t *Transport) WebhookHandler() http.Handler {
	return http.HandlerFunc(t.handleWebhook)
}

// handleWebhook — DLR-коллбек провайдера. Путь {prefix}{provider_id};
// auth обязательна и сверяется с секретом из providers.config провайдера
// (fail closed: нет dlr.auth — все запросы отклоняются).
func (t *Transport) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	providerID := strings.TrimPrefix(r.URL.Path, WebhookPathPrefix)
	if providerID == "" || strings.Contains(providerID, "/") || !isUUID(providerID) {
		http.Error(w, "bad provider id", http.StatusBadRequest)
		return
	}

	cfg, err := t.resolve(r.Context(), providerID)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		t.logger.Error().Err(err).Str("provider_id", providerID).
			Msg("DLR webhook: ошибка резолва провайдера")
		http.Error(w, "provider lookup failed", http.StatusServiceUnavailable)
		return
	}

	pc, err := parseProviderConfig(cfg.ConfigJSON)
	if err != nil || pc.DLR == nil {
		t.logger.Error().Err(err).Str("provider_id", providerID).
			Msg("DLR webhook: у провайдера нет корректной dlr-секции — запрос отклонён (fail closed)")
		http.Error(w, "webhook not configured", http.StatusServiceUnavailable)
		return
	}
	if err := pc.DLR.validate(); err != nil {
		t.logger.Error().Err(err).Str("provider_id", providerID).
			Msg("DLR webhook: dlr-секция некорректна — запрос отклонён (fail closed)")
		http.Error(w, "webhook not configured", http.StatusServiceUnavailable)
		return
	}

	if err := checkWebhookAuth(r, pc.DLR.Auth); err != nil {
		t.logger.Warn().Err(err).Str("provider_id", providerID).
			Msg("DLR webhook: отказано в доступе")
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	payload, err := parsePayload(r)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	providerMsgID, err := payloadString(payload, pc.DLR.MessageIDField)
	if err != nil || providerMsgID == "" {
		http.Error(w, "missing message id", http.StatusBadRequest)
		return
	}
	rawStatus, err := payloadString(payload, pc.DLR.StatusField)
	if err != nil || rawStatus == "" {
		http.Error(w, "missing status", http.StatusBadRequest)
		return
	}

	stat, mapped := pc.DLR.StatusMap[rawStatus]
	if !mapped {
		// Неизвестный статус доставляем как есть: вниз по потоку
		// messagestatus.FromDLRStat безопасно его игнорирует
		// (Message остаётся в sent — «unknown» никогда не хранится).
		stat = rawStatus
		t.logger.Warn().Str("provider_id", providerID).Str("status", rawStatus).
			Msg("DLR webhook: статус вне status_map — доставлен без маппинга")
	}

	cb := t.getCallback()
	if cb == nil {
		t.logger.Error().Str("provider_id", providerID).
			Msg("DLR webhook: коллбек хоста не зарегистрирован")
		http.Error(w, "callback not registered", http.StatusServiceUnavailable)
		return
	}

	cb(provider.DLR{
		ProviderID:        cfg.ProviderID,
		ProviderMessageID: providerMsgID,
		Stat:              stat,
	})

	t.logger.Info().
		Str("provider_id", providerID).
		Str("provider_message_id", providerMsgID).
		Str("stat", stat).
		Msg("DLR от HTTP-провайдера доставлен в коллбек хоста")
	w.WriteHeader(http.StatusNoContent)
}

// parsePayload разбирает тело вебхука: JSON-объект или form-urlencoded
// (SMSC.ru и Twilio шлют форму, JSON — встречается у других агрегаторов).
func parsePayload(r *http.Request) (map[string]any, error) {
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "application/x-www-form-urlencoded") {
		if err := r.ParseForm(); err != nil {
			return nil, err
		}
		out := make(map[string]any, len(r.PostForm))
		for k, vals := range r.PostForm {
			if len(vals) > 0 {
				out[k] = vals[0]
			}
		}
		return out, nil
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxResponseBytes))
	if err != nil {
		return nil, err
	}
	var out map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// payloadString достаёт строковое значение поля (числа — через json.Number).
func payloadString(payload map[string]any, field string) (string, error) {
	v, ok := payload[field]
	if !ok {
		return "", fmt.Errorf("поле %q отсутствует", field)
	}
	switch val := v.(type) {
	case string:
		return val, nil
	case json.Number:
		return val.String(), nil
	case bool:
		return strconv.FormatBool(val), nil
	default:
		return "", fmt.Errorf("поле %q — не строка/число", field)
	}
}

// checkWebhookAuth сверяет секрет запроса с ожидаемым из конфига.
// Сравнение — constant time. query-auth ищет параметр в query И в теле
// (SMSC.ru пересылает параметры URL обработчика в POST-форме).
func checkWebhookAuth(r *http.Request, a *authConfig) error {
	if a == nil {
		return errors.New("webhook auth не настроена (dlr.auth) — доступ запрещён")
	}
	switch a.Type {
	case "bearer":
		auth := r.Header.Get("Authorization")
		expected := "Bearer " + a.Token
		if !constEq(auth, expected) {
			return errors.New("bearer: неверный Authorization")
		}
		return nil
	case "header":
		if !constEq(r.Header.Get(a.Name), a.Value) {
			return errors.New("header: неверный секрет")
		}
		return nil
	case "query":
		if err := r.ParseForm(); err != nil {
			return err
		}
		if !constEq(r.Form.Get(a.Name), a.Value) {
			return errors.New("query: неверный секрет")
		}
		return nil
	default:
		return fmt.Errorf("неподдерживаемый webhook auth.type %q", a.Type)
	}
}

// constEq — constant-time сравнение строк.
func constEq(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	var diff byte
	for i := 0; i < len(a); i++ {
		diff |= a[i] ^ b[i]
	}
	return diff == 0
}

// isUUID — проверка формата провайдер ID (uuid.Validate без импорта:
// достаточная проверка формата для маршрутизации вебхука).
func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !isHexDigit(c) {
				return false
			}
		}
	}
	return true
}

func isHexDigit(c rune) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}
