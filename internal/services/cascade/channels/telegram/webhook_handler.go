package telegram

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/domain"
	cascadekafka "github.com/magomed-gadzhiev/msgswitch/internal/services/cascade/infrastructure/kafka"
)

// ResultPublisher — минимальный интерфейс хоста для публикации результата
// попытки (реализуется *cascadekafka.CascadeProducer).
type ResultPublisher interface {
	PublishAttemptResult(ctx context.Context, evt cascadekafka.CascadeAttemptResultEvent) error
}

// telegramUpdate — update Bot API. Для сопоставления с попыткой используется
// только callback_query.data (UUID попытки из inline-кнопки подтверждения);
// обычные message-updates подтверждаются 200 без изменения статуса.
type telegramUpdate struct {
	UpdateID      int64                  `json:"update_id"`
	Message       *telegramMessage       `json:"message,omitempty"`
	CallbackQuery *telegramCallbackQuery `json:"callback_query,omitempty"`
}

type telegramMessage struct {
	MessageID int `json:"message_id"`
	Chat      struct {
		ID int64 `json:"id"`
	} `json:"chat"`
	Text string `json:"text,omitempty"`
}

type telegramCallbackQuery struct {
	ID      string           `json:"id"`
	Data    string           `json:"data,omitempty"`
	Message *telegramMessage `json:"message,omitempty"`
}

// WebhookHandler обрабатывает входящие webhook Telegram (POST
// /webhooks/cascade/telegram). Auth обязательна: заголовок
// X-Telegram-Bot-Api-Secret-Token (secret_token из setWebhook) сверяется с
// webhook_secret из конфига канала — без неё любой мог бы пометить доставку
// доставленной.
type WebhookHandler struct {
	channelRepo domain.ChannelRepository
	attemptRepo domain.AttemptRepository
	producer    ResultPublisher
	logger      zerolog.Logger
}

// NewWebhookHandler создаёт WebhookHandler Telegram.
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
		logger:      logger.With().Str("component", "telegram_webhook").Logger(),
	}
}

// Handle обрабатывает POST /webhooks/cascade/telegram.
func (h *WebhookHandler) Handle(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		h.logger.Warn().Err(err).Msg("ошибка чтения тела webhook")
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	// Загружаем webhook_secret из конфига канала
	ch, err := h.channelRepo.GetByType(r.Context(), domain.ChannelType(Name))
	if err != nil {
		h.logger.Error().Err(err).Msg("не удалось загрузить конфиг канала Telegram")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	webhookSecret, _ := ch.Config["webhook_secret"].(string)

	// Верифицируем secret_token (сравнение за константное время)
	secret := r.Header.Get("X-Telegram-Bot-Api-Secret-Token")
	if !verifySecret(secret, webhookSecret) {
		h.logger.Warn().Msg("невалидный secret_token в webhook Telegram")
		respondJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid secret token"})
		return
	}

	// Парсим update
	var update telegramUpdate
	if err := json.Unmarshal(body, &update); err != nil {
		h.logger.Warn().Err(err).Msg("невалидное тело webhook Telegram")
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}

	if update.CallbackQuery == nil || update.CallbackQuery.Data == "" {
		// Обычные message-updates и прочие типы обновлений: ack без статуса —
		// Bot API не присылает delivery receipts для sendMessage.
		h.logger.Debug().Int64("update_id", update.UpdateID).Msg("webhook Telegram без callback_query — подтверждён без статуса")
		respondJSON(w, http.StatusOK, map[string]bool{"ok": true})
		return
	}

	// callback_data = attempt_id (UUID попытки из кнопки подтверждения)
	attemptID, err := uuid.Parse(update.CallbackQuery.Data)
	if err != nil {
		// Чужой callback_data (кнопки другого бота/интеграции) — ack без статуса
		h.logger.Debug().Str("data", update.CallbackQuery.Data).Msg("callback_data не является attempt_id — подтверждён без статуса")
		respondJSON(w, http.StatusOK, map[string]bool{"ok": true})
		return
	}

	attempt, err := h.attemptRepo.Get(r.Context(), attemptID)
	if err != nil {
		h.logger.Warn().Str("attempt_id", attemptID.String()).Msg("attempt не найден")
		respondJSON(w, http.StatusNotFound, map[string]string{"error": "attempt not found"})
		return
	}

	providerRef := ""
	if update.CallbackQuery.Message != nil && update.CallbackQuery.Message.MessageID != 0 {
		providerRef = itoa(update.CallbackQuery.Message.MessageID)
	}

	status := "delivered"
	if attempt.IsFinal() {
		// Late duplicate: попытка уже финализирована
		status = "late_duplicate"
	}

	evt := cascadekafka.NewCascadeAttemptResultEvent(
		attemptID.String(),
		attempt.DeliveryID.String(),
		Name,
		status,
		providerRef,
		"",
		nowRFC3339(),
	)

	if err := h.producer.PublishAttemptResult(r.Context(), evt); err != nil {
		h.logger.Error().Err(err).Str("attempt_id", attemptID.String()).Msg("ошибка публикации результата webhook Telegram")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	h.logger.Info().
		Str("attempt_id", attemptID.String()).
		Str("status", status).
		Str("message_id", providerRef).
		Msg("telegram webhook обработан")

	respondJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// verifySecret сверяет secret_token из запроса с конфигурацией за константное
// время. Пустой секрет в конфиге отвергает все запросы.
func verifySecret(provided, configured string) bool {
	if configured == "" || provided == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(provided), []byte(configured)) == 1
}

func respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func itoa(n int) string {
	return strconv.Itoa(n)
}

func nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339)
}
