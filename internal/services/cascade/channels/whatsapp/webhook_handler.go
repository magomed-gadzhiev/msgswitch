package whatsapp

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/rs/zerolog"

	"github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/domain"
	cascadekafka "github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/infrastructure/kafka"
)

// ResultPublisher — минимальный интерфейс хоста для публикации результата
// попытки (реализуется *cascadekafka.CascadeProducer).
type ResultPublisher interface {
	PublishAttemptResult(ctx context.Context, evt cascadekafka.CascadeAttemptResultEvent) error
}

// webhookPayload — тело webhook Meta (messages field).
type webhookPayload struct {
	Object string         `json:"object"`
	Entry  []webhookEntry `json:"entry"`
}

type webhookEntry struct {
	ID      string          `json:"id"`
	Changes []webhookChange `json:"changes"`
}

type webhookChange struct {
	Field string       `json:"field"`
	Value webhookValue `json:"value"`
}

type webhookValue struct {
	MessagingProduct string            `json:"messaging_product,omitempty"`
	Statuses         []webhookStatus   `json:"statuses,omitempty"`
	Messages         []json.RawMessage `json:"messages,omitempty"` // входящие сообщения — только ack
}

type webhookStatus struct {
	// ID — wamid сообщения; совпадает с messages[0].id из ответа на отправку
	// и attempts.provider_ref.
	ID          string         `json:"id"`
	Status      string         `json:"status"` // sent | delivered | read | failed | deleted
	Timestamp   string         `json:"timestamp,omitempty"`
	RecipientID string         `json:"recipient_id,omitempty"`
	Errors      []webhookError `json:"errors,omitempty"`
}

type webhookError struct {
	Code    int    `json:"code,omitempty"`
	Title   string `json:"title,omitempty"`
	Message string `json:"message,omitempty"`
}

// WebhookHandler обрабатывает входящие webhook WhatsApp Cloud API (POST
// /webhooks/cascade/whatsapp — статусы; GET — handshake подписки Meta).
// Auth обязательна: X-Hub-Signature-256 (HMAC-SHA256 тела с app secret из
// конфига канала) — без неё любой мог бы пометить доставку доставленной.
type WebhookHandler struct {
	channelRepo domain.ChannelRepository
	attemptRepo domain.AttemptRepository
	producer    ResultPublisher
	logger      zerolog.Logger
}

// NewWebhookHandler создаёт WebhookHandler WhatsApp.
func NewWebhookHandler(
	channelRepo domain.ChannelRepository,
	attemptRepo domain.AttemptRepository,
	producer ResultPublisher,
	logger zerolog.Logger,
) *WebhookHandler {
	return &WebhookHandler{
		channelRepo: channelRepo,
		attemptRepo: attemptRepo,
		producer:    producer,
		logger:      logger.With().Str("component", "whatsapp_webhook").Logger(),
	}
}

// Handle маршрутизирует GET (подписка Meta) и POST (статусы доставки).
func (h *WebhookHandler) Handle(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		h.handleVerification(w, r)
	case http.MethodPost:
		h.handleStatuses(w, r)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// handleVerification — handshake подписки Meta: подписка подтверждается
// эхо-возвратом hub.challenge при совпадении hub.verify_token с конфигом.
func (h *WebhookHandler) handleVerification(w http.ResponseWriter, r *http.Request) {
	ch, err := h.channelRepo.GetByType(r.Context(), domain.ChannelType(Name))
	if err != nil {
		h.logger.Error().Err(err).Msg("не удалось загрузить конфиг канала WhatsApp")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	verifyToken, _ := ch.Config["verify_token"].(string)

	mode := r.URL.Query().Get("hub.mode")
	token := r.URL.Query().Get("hub.verify_token")
	challenge := r.URL.Query().Get("hub.challenge")

	if mode == "subscribe" && verifyToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(verifyToken)) == 1 {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(challenge))
		return
	}

	h.logger.Warn().Msg("отклонён handshake подписки Meta (невалидный verify_token)")
	http.Error(w, "forbidden", http.StatusForbidden)
}

// handleStatuses обрабатывает статусы доставки из value.statuses[].
func (h *WebhookHandler) handleStatuses(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		h.logger.Warn().Err(err).Msg("ошибка чтения тела webhook")
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	// Загружаем app_secret из конфига канала
	ch, err := h.channelRepo.GetByType(r.Context(), domain.ChannelType(Name))
	if err != nil {
		h.logger.Error().Err(err).Msg("не удалось загрузить конфиг канала WhatsApp")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	appSecret, _ := ch.Config["app_secret"].(string)

	// Верифицируем X-Hub-Signature-256 = "sha256=" + hex(HMAC-SHA256(app_secret, body))
	signature := r.Header.Get("X-Hub-Signature-256")
	if !verifySignature(body, signature, appSecret) {
		h.logger.Warn().Msg("невалидная подпись X-Hub-Signature-256 в webhook WhatsApp")
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid signature"})
		return
	}

	// Парсим payload
	var payload webhookPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		h.logger.Warn().Err(err).Msg("невалидное тело webhook WhatsApp")
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}

	for _, entry := range payload.Entry {
		for _, change := range entry.Changes {
			for _, st := range change.Value.Statuses {
				status, isResult := mapWAStatus(st.Status)
				if !isResult {
					// sent и прочие статусы без каскадной семантики — ack
					continue
				}

				// Попытка сопоставляется по wamid = attempts.provider_ref
				attempt, err := h.attemptRepo.GetByProviderRef(r.Context(), st.ID)
				if err != nil {
					// Не-200: Meta ретраит вебхуки без 200 OK — закрывает гонку
					// «persist wamid vs первый быстрый статус».
					h.logger.Warn().Str("wamid", st.ID).Msg("attempt по wamid не найден")
					respondJSON(w, http.StatusNotFound, map[string]string{"error": "attempt not found"})
					return
				}

				if attempt.IsFinal() {
					status = "late_duplicate"
				}

				evt := cascadekafka.NewCascadeAttemptResultEvent(
					attempt.ID.String(),
					attempt.DeliveryID.String(),
					Name,
					status,
					st.ID,
					errorMessage(st),
					nowRFC3339(),
				)

				if err := h.producer.PublishAttemptResult(r.Context(), evt); err != nil {
					h.logger.Error().Err(err).Str("wamid", st.ID).Msg("ошибка публикации результата webhook WhatsApp")
					http.Error(w, "internal error", http.StatusInternalServerError)
					return
				}

				h.logger.Info().
					Str("wamid", st.ID).
					Str("attempt_id", attempt.ID.String()).
					Str("status", status).
					Msg("whatsapp webhook обработан")
			}
		}
	}

	respondJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// mapWAStatus маппит статусы WhatsApp в статусы попытки каскада:
// delivered/read → delivered; failed/deleted → failed; sent и неизвестные —
// не результат (нет каскадной семантики).
func mapWAStatus(waStatus string) (string, bool) {
	switch waStatus {
	case "delivered", "read":
		return "delivered", true
	case "failed", "deleted":
		return "failed", true
	default:
		return "", false
	}
}

// errorMessage собирает текст ошибки из statuses[].errors (первой).
func errorMessage(st webhookStatus) string {
	for _, e := range st.Errors {
		switch {
		case e.Title != "" && e.Message != "":
			return e.Title + ": " + e.Message
		case e.Title != "":
			return e.Title
		case e.Message != "":
			return e.Message
		}
	}
	return ""
}

// verifySignature сверяет X-Hub-Signature-256 с HMAC-SHA256 тела за
// константное время. Пустой app_secret в конфиге отвергает все запросы.
func verifySignature(body []byte, signature, appSecret string) bool {
	if appSecret == "" || signature == "" {
		return false
	}
	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write(body)
	expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	return subtle.ConstantTimeCompare([]byte(expected), []byte(signature)) == 1
}

func respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339)
}
