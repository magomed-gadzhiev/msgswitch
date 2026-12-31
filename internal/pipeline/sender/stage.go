package sender

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	billingv1 "github.com/magomed-gadzhiev/msgswitch/api/proto/billingv1"
	tarificationv1 "github.com/magomed-gadzhiev/msgswitch/api/proto/tarificationv1"
	"github.com/magomed-gadzhiev/msgswitch/internal/config"
	"github.com/magomed-gadzhiev/msgswitch/internal/monitoring"
	"github.com/magomed-gadzhiev/msgswitch/internal/pipeline"
	"github.com/magomed-gadzhiev/msgswitch/internal/pipeline/backpressure"
	"github.com/magomed-gadzhiev/msgswitch/internal/pipeline/limits"
	"github.com/magomed-gadzhiev/msgswitch/internal/pipeline/trace"
	"github.com/magomed-gadzhiev/msgswitch/internal/queue"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared/messagestatus"
	"github.com/magomed-gadzhiev/msgswitch/internal/smsc"
	"github.com/magomed-gadzhiev/msgswitch/internal/storage"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
)

// Stage — pipeline stage для отправки сообщений провайдерам.
// Потребляет RoutedMessage из sms.routed, применяет двухуровневый backpressure,
// тарифицирует сообщение, отправляет через транспорт из реестра
// pkg/module/provider (ADR-0005 Д2; выбор по providers.transport), публикует
// SentMessage в sms.sent.
type Stage struct {
	consumer           *queue.BatchConsumer
	producer           *queue.AsyncProducer
	pool               *smsc.Pool
	transports         *provider.Registry
	bpManager          *backpressure.Manager
	providerRepo       *storage.ProviderRepository
	limitResolver      *limits.CachedLimitResolver
	tarificationClient tarificationv1.TarificationServiceClient
	billingClient      billingv1.BillingServiceClient
	tarificationConn   *grpc.ClientConn
	billingConn        *grpc.ClientConn
	defaultOperatorID  string
	clientRepo         *storage.ClientRepository
	cfg                *config.Config
	logger             zerolog.Logger
	// testPublisher — override producer'а в юнит-тестах. В production всегда nil.
	testPublisher messagePublisher
}

// NewStage создает новый Sender stage pipeline. Пул SMPP-соединений,
// Kafka producer и реестр транспортов (с зарегистрированными фабриками)
// создаются на композиционном корне (cmd/pipeline-worker/main.go) и
// передаются сюда.
func NewStage(
	cfg *config.Config,
	db *storage.DB,
	rdb *redis.Client,
	pool *smsc.Pool,
	producer *queue.AsyncProducer,
	transports *provider.Registry,
) (*Stage, error) {
	consumer, err := queue.NewBatchConsumer(
		&cfg.Kafka,
		"pipeline-sender",
		[]string{cfg.Kafka.TopicRouted},
		cfg.Pipeline.BatchSize,
		cfg.Pipeline.BatchTimeout,
	)
	if err != nil {
		producer.Close()
		pool.Close()
		return nil, fmt.Errorf("ошибка создания batch consumer: %w", err)
	}

	// messageRepo нужен для резолва internal message UUID по SMPP message_id
	// провайдера. Без этого DLRMessage.MessageID остаётся uuid.Nil и HandleDLR
	// в webhook/delivery_service пропускает запись, а status-stage upsert не
	// матчит строки в messages — DLR-фича фактически не работает (см.
	// docs/superpowers/plans/2026-04-21-fix-dlr-webhook-delivery.md).
	dlrMessageRepo := storage.NewMessageRepository(db)

	// DLR-путь: buildDLRMessage сопоставляет provider message id с внутренним
	// сообщением (dlrMessageLookup) и публикует в sms.dlr. Коллбек получают
	// все транспорта с приёмом DLR; неудачный lookup — skip publish.
	// Транспорта строим eagerly: ошибки фабрик падают на старте, DLR-коллбеки
	// регистрируются до Connect.
	dlrTopic := cfg.Kafka.TopicDLR
	publishDLR := func(data *smsc.DeliverSMData) {
		lookupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		dlrMsg, ok := buildDLRMessage(lookupCtx, dlrMessageRepo, data, time.Now())
		if !ok {
			return
		}
		if dlrData, serErr := dlrMsg.Serialize(); serErr == nil {
			producer.PublishAsync(dlrTopic, data.SMPPMessageID, dlrData, nil)
			log.Info().
				Str("smpp_message_id", data.SMPPMessageID).
				Str("message_id", dlrMsg.MessageID.String()).
				Str("stat", data.Stat).
				Str("provider_id", data.ProviderID.String()).
				Msg("DLR опубликован в Kafka")
		} else {
			log.Error().Err(serErr).Msg("ошибка сериализации DLR")
		}
	}
	for _, transportName := range transports.Names() {
		tr, trErr := transports.Get(transportName)
		if trErr != nil {
			consumer.Close()
			producer.Close()
			pool.Close()
			return nil, fmt.Errorf("построение транспорта %s: %w", transportName, trErr)
		}
		if rcvr, ok := tr.(provider.DLRReceiver); ok {
			rcvr.SetDLRCallback(func(e provider.DLR) {
				data := smsc.DeliverSMDataFromDLR(e)
				publishDLR(&data)
			})
		}
	}

	bpManager := backpressure.NewManager()
	providerRepo := storage.NewProviderRepository(db)
	clientRepo := storage.NewClientRepository(db)

	logger := log.With().Str("component", "pipeline_sender").Logger()

	// Инициализация: подключаем все активные провайдеры и регистрируем backpressure.
	providers, err := providerRepo.GetAllActive(context.Background())
	if err != nil {
		consumer.Close()
		producer.Close()
		pool.Close()
		return nil, fmt.Errorf("ошибка загрузки активных провайдеров: %w", err)
	}

	for _, p := range providers {
		connsCount := p.MaxConnections
		if connsCount == 0 {
			connsCount = 1
		}

		// Подключение через транспорт провайдера (providers.transport,
		// system_type — совместимость). Незарегистрированный транспорт —
		// misconfiguration: логируем и пропускаем подключение, backpressure
		// и метрика считаются как раньше.
		transportName := smsc.ResolveTransport(p)
		tr, trErr := transports.Get(transportName)
		if trErr != nil {
			logger.Error().
				Err(trErr).
				Str("provider_id", p.ID.String()).
				Str("provider_name", p.Name).
				Str("transport", transportName).
				Msg("транспорт провайдера не зарегистрирован — подключение пропущено")
		} else if connector, ok := tr.(provider.Connector); ok {
			pcfg := providerConfigFromShared(p)
			for i := 0; i < connsCount; i++ {
				if connErr := connector.Connect(context.Background(), pcfg, cfg.Pipeline.SMPPWindowSize); connErr != nil {
					logger.Error().
						Err(connErr).
						Str("provider_id", p.ID.String()).
						Str("provider_name", p.Name).
						Int("connection", i+1).
						Msg("ошибка async подключения к провайдеру")
				}
			}
		}

		bpManager.Register(p.ID, p.ThroughputPerSec, cfg.Pipeline.SMPPWindowSize)
		monitoring.PipelineConnectionsActive.WithLabelValues(p.ID.String()).Set(float64(connsCount))

		logger.Info().
			Str("provider_id", p.ID.String()).
			Str("provider_name", p.Name).
			Str("transport", transportName).
			Int("connections", connsCount).
			Int("throughput_per_sec", p.ThroughputPerSec).
			Msg("провайдер подключён и зарегистрирован в backpressure")
	}

	// Инициализация LimitResolver
	var limitResolver *limits.CachedLimitResolver
	if rdb != nil {
		querier := storage.NewLimitQuerierDB(db)
		dbResolver := limits.NewDBLimitResolver(querier)
		limitResolver = limits.NewCachedLimitResolver(dbResolver, rdb)
	}

	// Загрузка per-client TPS из client_providers
	cpRepo := storage.NewClientProviderRepository(db)
	clientProviders, cpErr := cpRepo.GetAllActiveWithTPS(context.Background())
	if cpErr == nil {
		for _, cp := range clientProviders {
			if cp.TPSLimit != nil {
				bpManager.RegisterClient(cp.ClientID, cp.ProviderID, *cp.TPSLimit)
			}
		}
	}

	// Транспорта зарегистрированы и построены выше; фабрики (smpp/simulator)
	// подключены на композиционном корне.

	// Подключение к billing-service gRPC
	var billingClient billingv1.BillingServiceClient
	var billingGRPCConn *grpc.ClientConn
	billingAddr := os.Getenv("BILLING_SERVICE_ADDR")
	if billingAddr == "" {
		billingAddr = "billing-service:9097"
	}
	billingGRPCConn, err = grpc.NewClient(billingAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(false)),
	)
	if err != nil {
		logger.Warn().Err(err).Msg("не удалось подключиться к billing-service")
	} else {
		billingClient = billingv1.NewBillingServiceClient(billingGRPCConn)
		logger.Info().Str("addr", billingAddr).Msg("подключение к billing-service")
	}

	// Подключение к tarification-service gRPC
	var tarificationClient tarificationv1.TarificationServiceClient
	var tarificationGRPCConn *grpc.ClientConn
	tarificationAddr := os.Getenv("TARIFICATION_SERVICE_ADDR")
	if tarificationAddr == "" {
		tarificationAddr = "tarification-service:9100"
	}
	tarificationGRPCConn, err = grpc.NewClient(tarificationAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(false)),
	)
	if err != nil {
		logger.Warn().Err(err).Msg("не удалось подключиться к tarification-service")
	} else {
		tarificationClient = tarificationv1.NewTarificationServiceClient(tarificationGRPCConn)
		logger.Info().Str("addr", tarificationAddr).Msg("подключение к tarification-service")
	}

	defaultOperatorID := os.Getenv("TARIFICATION_DEFAULT_OPERATOR_ID")
	if defaultOperatorID == "" {
		defaultOperatorID = "d0000000-0000-0000-0000-000000000001"
	}

	// Pub/sub listener для инвалидации per-client TPS
	if limitResolver != nil && rdb != nil {
		go func() {
			redisSub := rdb.Subscribe(context.Background(), "limits:invalidate")
			ch := redisSub.Channel()
			for msg := range ch {
				parts := strings.SplitN(msg.Payload, ":", 2)
				if len(parts) != 2 {
					continue
				}
				cid, err1 := uuid.Parse(parts[0])
				pid, err2 := uuid.Parse(parts[1])
				if err1 != nil || err2 != nil {
					continue
				}
				tps, resolveErr := limitResolver.ResolveProviderTPS(context.Background(), cid, pid)
				if resolveErr == nil {
					bpManager.UpdateClient(cid, pid, tps)
					limitResolver.InvalidateProviderTPS(context.Background(), cid, pid)
				}
			}
		}()
	}

	return &Stage{
		consumer:           consumer,
		producer:           producer,
		pool:               pool,
		transports:         transports,
		bpManager:          bpManager,
		providerRepo:       providerRepo,
		limitResolver:      limitResolver,
		tarificationClient: tarificationClient,
		billingClient:      billingClient,
		tarificationConn:   tarificationGRPCConn,
		billingConn:        billingGRPCConn,
		defaultOperatorID:  defaultOperatorID,
		clientRepo:         clientRepo,
		cfg:                cfg,
		logger:             logger,
	}, nil
}

// Run запускает цикл потребления и отправки. Блокирует до отмены ctx.
func (s *Stage) Run(ctx context.Context) error {
	s.logger.Info().Msg("запуск sender stage")
	return s.consumer.ConsumeBatches(ctx, s.handleBatch)
}

// handleBatch обрабатывает пакет сообщений из Kafka.
// Каждое сообщение обрабатывается индивидуально: при throttle сообщение
// не маркируется и будет повторно доставлено Kafka.
func (s *Stage) handleBatch(ctx context.Context, msgs []*sarama.ConsumerMessage, session sarama.ConsumerGroupSession) error {
	start := time.Now()
	monitoring.PipelineBatchSize.WithLabelValues("sender").Observe(float64(len(msgs)))

	for _, msg := range msgs {
		if err := s.processMessage(ctx, msg, session); err != nil {
			s.logger.Error().
				Err(err).
				Str("topic", msg.Topic).
				Int32("partition", msg.Partition).
				Int64("offset", msg.Offset).
				Msg("ошибка обработки сообщения")
			monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "error").Inc()
			// Не маркируем — сообщение будет повторно доставлено.
			continue
		}
		monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "success").Inc()
	}

	elapsed := time.Since(start).Seconds()
	monitoring.PipelineProcessingDuration.WithLabelValues("sender").Observe(elapsed)

	// Возвращаем nil — ошибки отдельных сообщений не должны прерывать batch.
	return nil
}

// processMessage обрабатывает одно сообщение: десериализация, backpressure,
// отправка через SMPP, публикация результата в sms.sent.
func (s *Stage) processMessage(ctx context.Context, msg *sarama.ConsumerMessage, session sarama.ConsumerGroupSession) error {
	// 1. Десериализация RoutedMessage.
	routedMsg, err := pipeline.DeserializeRoutedMessage(msg.Value)
	if err != nil {
		return fmt.Errorf("десериализация RoutedMessage: %w", err)
	}

	pickupAt := time.Now()
	traceID := routedMsg.TraceID

	// 2. Проверка заморозки и тарификация — ДО отправки.
	if s.billingClient != nil && routedMsg.ClientID != nil {
		grpcCtx, grpcCancel := context.WithTimeout(ctx, 5*time.Second)
		balanceResp, balanceErr := s.billingClient.GetBalance(grpcCtx, &billingv1.GetBalanceRequest{
			ClientId: routedMsg.ClientID.String(),
		})
		grpcCancel()
		if balanceErr != nil {
			trace.Log(s.logger, traceID, routedMsg.MessageID.String(), "sender.billing", "transient_error").
				Err(balanceErr).
				Msg("billing service unavailable — сообщение вернётся через Kafka redelivery")
			monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "billing_unavailable").Inc()
			// Transient: НЕ маркируем, Kafka переотдаст сообщение после session.timeout.
			return fmt.Errorf("billing service unavailable: %w", balanceErr)
		} else if balanceResp != nil && balanceResp.Frozen {
			trace.Warn(s.logger, traceID, routedMsg.MessageID.String(), "sender.billing", "account_frozen").
				Str("client_id", routedMsg.ClientID.String()).
				Msg("account frozen, message rejected")
			monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "account_frozen").Inc()
			s.publishRejectedStatus(routedMsg, traceID, "Аккаунт заморожен")
			session.MarkMessage(msg, "")
			return nil
		}

		trace.Debug(s.logger, traceID, routedMsg.MessageID.String(), "sender.billing", "ok").
			Str("client_id", routedMsg.ClientID.String()).
			Msg("billing check passed")
	}

	var chargedAmount, chargedCurrency string
	// tarifyReq сохраняется для последующего вызова CommitCharge (Phase 2 dual-charge).
	var tarifyReq *tarificationv1.TarifyMessageRequest
	var tarifyApproved bool
	if s.tarificationClient != nil && routedMsg.ClientID != nil {
		segments := shared.SplitMessage(routedMsg.Text)
		segCount := int32(len(segments))
		if segCount == 0 {
			segCount = 1
		}
		operatorID := s.defaultOperatorID
		if routedMsg.OperatorID != nil {
			operatorID = routedMsg.OperatorID.String()
		}
		tarifyReq = &tarificationv1.TarifyMessageRequest{
			ClientId:       routedMsg.ClientID.String(),
			MessageId:      routedMsg.MessageID.String(),
			OperatorId:     operatorID,
			SenderName:     routedMsg.Source,
			SegmentCount:   segCount,
			IdempotencyKey: routedMsg.MessageID.String(),
		}
		tarifyCtx, tarifyCancel := context.WithTimeout(ctx, 5*time.Second)
		tarifyResp, tarifyErr := s.tarificationClient.TarifyMessage(tarifyCtx, tarifyReq)
		tarifyCancel()
		if tarifyErr != nil {
			trace.Log(s.logger, traceID, routedMsg.MessageID.String(), "sender.tarify", "transient_error").
				Err(tarifyErr).
				Msg("tarification service unavailable — сообщение вернётся через Kafka redelivery")
			monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "tarification_error").Inc()
			// Transient: НЕ маркируем, Kafka переотдаст сообщение.
			return fmt.Errorf("tarification service unavailable: %w", tarifyErr)
		}
		if tarifyResp != nil && !tarifyResp.Approved {
			reason := tarifyResp.RejectionReason
			if reason == "" {
				reason = "Сообщение отклонено тарификацией"
			}
			trace.Warn(s.logger, traceID, routedMsg.MessageID.String(), "sender.tarify", "tarify_rejected").
				Str("reason", reason).
				Msg("tarification rejected")
			monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "tarification_rejected").Inc()
			s.publishRejectedStatus(routedMsg, traceID, reason)
			session.MarkMessage(msg, "")
			return nil
		}
		if tarifyResp != nil {
			tarifyApproved = true
			chargedAmount = tarifyResp.TotalAmount
			chargedCurrency = tarifyResp.Currency
			trace.Debug(s.logger, traceID, routedMsg.MessageID.String(), "sender.tarify", "approved").
				Str("amount", chargedAmount).
				Str("currency", chargedCurrency).
				Int32("segments", segCount).
				Msg("tarification approved")
		}

		// Обновляем счётчик monthly_sms_count у клиента (quota subscription)
		if tarifyResp != nil && tarifyResp.Approved && s.clientRepo != nil && routedMsg.ClientID != nil {
			if incrErr := s.clientRepo.IncrementMonthlySMSCount(ctx, *routedMsg.ClientID, int(segCount)); incrErr != nil {
				s.logger.Warn().Err(incrErr).
					Str("client_id", routedMsg.ClientID.String()).
					Int32("seg_count", segCount).
					Msg("не удалось обновить monthly_sms_count")
			}
		}
	}

	// 3. Backpressure check: если провайдер throttled, не обрабатываем —
	// сообщение не маркируется и будет повторно доставлено Kafka.
	var bpClientID uuid.UUID
	if routedMsg.ClientID != nil {
		bpClientID = *routedMsg.ClientID
	}
	if !s.bpManager.TryAcquire(bpClientID, routedMsg.ProviderID) {
		trace.Warn(s.logger, traceID, routedMsg.MessageID.String(), "sender.backpressure", "throttled").
			Str("provider_id", routedMsg.ProviderID.String()).
			Msg("provider throttled, message will be redelivered")
		return fmt.Errorf("backpressure: провайдер %s throttled", routedMsg.ProviderID)
	}

	// 4. Получаем провайдера из БД. Имя providerRow — чтобы не затенять
	// пакет pkg/module/provider.
	providerRow, err := s.providerRepo.GetByID(ctx, routedMsg.ProviderID)
	if err != nil {
		return fmt.Errorf("получение провайдера %s: %w", routedMsg.ProviderID, err)
	}

	// 5-6. Выбор транспорта по providers.transport (system_type — совместимость,
	// см. smsc.ResolveTransport) и отправка через SPI pkg/module/provider.
	// Соединение приобретает сам транспорт: ошибка соединения приходит как
	// provider.UnavailableError и — как и раньше — проходит общий failed-путь
	// (refund/failover-блоки ниже, SentMessage{status=failed}).
	transportName, transport, trErr := s.transportFor(providerRow)

	var (
		sendErr       error
		providerMsgID string
		usedConnID    string
	)
	if trErr != nil {
		sendErr = fmt.Errorf("выбор транспорта %s для провайдера %s: %w", transportName, providerRow.Name, trErr)
	} else {
		// Ограничиваем время submit: внутри Submit шаги WindowSem/WriterCh
		// ждут только ctx.Done() — без явного deadline они могут подвиснуть на
		// всю длину session.Context() при забитом канале/зависшем
		// writer-goroutine. На шаге ожидания ответа defaultAsyncTimeout=30s —
		// это fallback, который активируется только если ctx без deadline.
		// С нашим 15s переопределяет его (см. sender.go SendMessageAsync).
		// TODO: вынести smppSubmitTimeout в config (currently hardcoded; в prod
		// под нагрузкой при window_size=10 и operator RTT 2-5s может быть впритык).
		// Ограничение: handler в batch-режиме при batch>2 медленных submit'ов
		// может исчерпать MaxProcessingTime=30s; будущая правка — параллелить
		// submit'ы или разбивать batch.
		pmsg := routedToProviderMessage(routedMsg)
		pcfg := providerConfigFromShared(providerRow)
		sendCtx, sendCancel := context.WithTimeout(ctx, 15*time.Second)
		var res provider.SubmitResult
		res, sendErr = transport.Submit(sendCtx, pmsg, pcfg)
		sendCancel()
		providerMsgID = res.ProviderMessageID
		usedConnID = res.ConnectionID
	}

	s.reportProviderUnavailable(traceID, routedMsg.MessageID.String(), routedMsg.ProviderID.String(), providerRow.Name, sendErr)

	usedProviderID := routedMsg.ProviderID

	// 6a. Phase 2 dual-charge: CommitCharge после успешной отправки.
	// TarifyMessage работает read-only — списания ещё не было.
	// CommitCharge идемпотентен (по MessageId): повторные вызовы при retry
	// безопасны. Ошибка CommitCharge не прерывает pipeline — сообщение уже
	// ушло, финансы синхронизируются retry-worker'ом.
	if sendErr == nil && tarifyApproved && tarifyReq != nil && s.tarificationClient != nil {
		commitCtx, commitCancel := context.WithTimeout(ctx, 10*time.Second)
		_, commitErr := s.tarificationClient.CommitCharge(commitCtx, &tarificationv1.CommitChargeRequest{
			MessageId:      tarifyReq.MessageId,
			ClientId:       tarifyReq.ClientId,
			OperatorId:     tarifyReq.OperatorId,
			SenderName:     tarifyReq.SenderName,
			SegmentCount:   tarifyReq.SegmentCount,
			IdempotencyKey: tarifyReq.IdempotencyKey,
		})
		commitCancel()
		if commitErr != nil {
			s.logger.Error().Err(commitErr).
				Str("message_id", routedMsg.MessageID.String()).
				Str("client_id", tarifyReq.ClientId).
				Str("operator_id", tarifyReq.OperatorId).
				Int32("segments", tarifyReq.SegmentCount).
				Msg("CommitCharge failed after successful send — message uncharged pending retry")
			monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "commit_charge_error").Inc()
		} else {
			// Note: фактические списанные суммы (sub/agg) известны только внутри
			// tarification-service после ChargeMessageDual. На уровне pipeline
			// логируем только сам факт успешного commit'а — детали в
			// tarification logs / aggregator_margin_log.
			trace.Debug(s.logger, traceID, routedMsg.MessageID.String(), "sender.commit", "ok").
				Str("client_id", tarifyReq.ClientId).
				Msg("CommitCharge applied")
		}
	}

	sentMsg, err := s.handleSendOutcome(ctx, sendOutcomeInput{
		routedMsg:      routedMsg,
		traceID:        traceID,
		sendErr:        sendErr,
		smppMsgID:      providerMsgID,
		usedProviderID: usedProviderID,
		usedConnID:     usedConnID,
	})
	if err != nil {
		return err
	}

	// DLR для симулятора генерируется транспортом simulator (StubSender)
	// внутренне, для SMPP — через DLRReceiver и buildDLRMessage выше.

	// senderType: для встроенных транспортов сохраняем прежние значения трейса
	// ("smpp"/"stub"), для будущих — имя транспорта как есть.
	senderType := transportName
	switch transportName {
	case provider.TransportSMPP:
		senderType = "smpp"
	case provider.TransportSimulator:
		senderType = "stub"
	}

	trace.Log(s.logger, traceID, routedMsg.MessageID.String(), "sender.send", "completed").
		Str("provider_id", routedMsg.ProviderID.String()).
		Str("smpp_message_id", sentMsg.SMPPMessageID).
		Str("status", sentMsg.Status).
		Str("connection_id", usedConnID).
		Str("sender_type", senderType).
		Int("segments", sentMsg.SegmentsCount).
		Int64("kafka_wait_ms", pickupAt.Sub(routedMsg.RoutedAt).Milliseconds()).
		Int64("processing_ms", time.Since(pickupAt).Milliseconds()).
		Msg("message processed by sender")

	// 9. Маркируем сообщение как обработанное.
	session.MarkMessage(msg, "")

	return nil
}

// messagePublisher описывает минимальный контракт producer'а для публикации
// SentMessage / FailedMessage. Вынесен отдельно чтобы handleSendOutcome был
// юнит-тестируемым без реального Kafka producer.
type messagePublisher interface {
	PublishAsync(topic string, key string, value []byte, headers []sarama.RecordHeader)
}

// sendOutcomeInput агрегирует входные параметры handleSendOutcome.
// Отдельная структура чтобы избежать 8-аргументного вызова.
type sendOutcomeInput struct {
	routedMsg      *pipeline.RoutedMessage
	traceID        string
	sendErr        error
	smppMsgID      string
	usedProviderID uuid.UUID
	usedConnID     string
}

// permanentSendErrors — SMPP-статусы протокольных ошибок, которые не исчезнут
// при повторной отправке того же PDU. Порт классификации из удалённого
// legacy RetryManager (cmd/worker): перманентная ошибка не ретраится.
var permanentSendErrors = []string{
	"ESME_RINVDSTADR", // Invalid destination address
	"ESME_RINVSRCADR", // Invalid source address
	"ESME_RINVPASWD",  // Invalid password
	"ESME_RINVSYSID",  // Invalid system ID
	"ESME_RALYBND",    // Already bound (логическая ошибка)
	"ESME_RINVCMDID",  // Invalid command ID
	"ESME_RINVCMDLEN", // Invalid command length
	"ESME_RINVMSGLEN", // Invalid message length
}

// isPermanentSendError сообщает, бессмысленна ли повторная отправка:
// протокольные ESME_RINV* ошибки детерминированы для того же PDU.
func isPermanentSendError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToUpper(err.Error())
	for _, code := range permanentSendErrors {
		if strings.Contains(msg, code) {
			return true
		}
	}
	return false
}

// handleSendOutcome обрабатывает результат попытки отправки:
//  1. Publish в sms.failed если retry_count < max_retries и ошибка
//     не перманентная (failover).
//  2. Сериализация и publish SentMessage в sms.sent (всегда).
//
// Refund при провале не требуется: TarifyMessage работает read-only,
// CommitCharge при sendErr != nil не вызывался — деньги не списаны.
//
// Возвращает собранный SentMessage (для трассировки в caller) и ошибку
// только при ошибке сериализации SentMessage — в остальных случаях nil.
func (s *Stage) handleSendOutcome(ctx context.Context, in sendOutcomeInput) (*pipeline.SentMessage, error) {
	routedMsg := in.routedMsg

	// 6c. Если retry_count < max_retries и ошибка неперманентная —
	// публикуем в sms.failed (R-007). Перманентные ESME-ошибки
	// (invalid destination и т.п.) не ретраим — сразу финальный failed.
	if in.sendErr != nil && routedMsg.RetryCount < routedMsg.MaxRetries && !isPermanentSendError(in.sendErr) {
		failedMsg := &queue.FailedMessage{
			MessageID:  routedMsg.MessageID,
			TraceID:    in.traceID,
			Error:      in.sendErr.Error(),
			ErrorCode:  "send_failed",
			RetryCount: routedMsg.RetryCount + 1,
			FailedAt:   time.Now(),
			KafkaMessage: &queue.KafkaMessage{
				ID:          routedMsg.MessageID.String(),
				MessageID:   routedMsg.MessageID,
				TraceID:     in.traceID,
				Source:      routedMsg.Source,
				Destination: routedMsg.Destination,
				Text:        routedMsg.Text,
				ClientID:    routedMsg.ClientID,
				Priority:    routedMsg.Priority,
				RetryCount:  routedMsg.RetryCount + 1,
				MaxRetries:  routedMsg.MaxRetries,
				CreatedAt:   routedMsg.CreatedAt,
				Metadata:    routedMsg.Metadata,
			},
		}
		failedData, fErr := failedMsg.Serialize()
		if fErr == nil {
			s.publisher().PublishAsync(
				s.cfg.Kafka.TopicFailed,
				routedMsg.MessageID.String(),
				failedData,
				[]sarama.RecordHeader{
					{Key: []byte("message_id"), Value: []byte(routedMsg.MessageID.String())},
					{Key: []byte("retry_count"), Value: []byte(fmt.Sprintf("%d", failedMsg.RetryCount))},
				},
			)
			s.logger.Info().
				Str("message_id", routedMsg.MessageID.String()).
				Int("retry_count", failedMsg.RetryCount).
				Msg("сообщение опубликовано в sms.failed для повторной маршрутизации")
		}
	}

	segments := shared.SplitMessage(routedMsg.Text)

	// 7. Формируем SentMessage.
	sentMsg := &pipeline.SentMessage{
		SchemaVersion: 1,
		MessageID:     routedMsg.MessageID,
		TraceID:       in.traceID,
		ProviderID:    in.usedProviderID,
		OperatorID:    routedMsg.OperatorID,
		RouteID:       routedMsg.RouteID,
		Channel:       "sms",
		SentAt:        time.Now(),
		ConnectionID:  in.usedConnID,
		SegmentsCount: len(segments),
	}

	if in.sendErr != nil {
		sentMsg.Status = string(messagestatus.Failed)
		errMsg := in.sendErr.Error()
		sentMsg.ErrorMessage = &errMsg
	} else {
		sentMsg.Status = string(messagestatus.Sent)
		sentMsg.SMPPMessageID = in.smppMsgID
	}

	// 8. Сериализуем и публикуем в sms.sent.
	data, err := sentMsg.Serialize()
	if err != nil {
		return nil, fmt.Errorf("сериализация SentMessage: %w", err)
	}

	s.publisher().PublishAsync(
		s.cfg.Kafka.TopicSent,
		routedMsg.ProviderID.String(),
		data,
		[]sarama.RecordHeader{
			{Key: []byte("message_id"), Value: []byte(routedMsg.MessageID.String())},
			{Key: []byte("provider_id"), Value: []byte(routedMsg.ProviderID.String())},
			{Key: []byte("status"), Value: []byte(sentMsg.Status)},
		},
	)

	return sentMsg, nil
}

// publisher возвращает тестируемый publisher. По умолчанию — реальный
// AsyncProducer. Юнит-тесты подменяют s.testPublisher напрямую.
func (s *Stage) publisher() messagePublisher {
	if s.testPublisher != nil {
		return s.testPublisher
	}
	return s.producer
}

// publishRejectedStatus публикует SentMessage{Status:"rejected"} в sms.sent.
// Без этого status-stage не обновит messages.status — сообщение навсегда
// останется в 'pending' при отказе billing/tarification до фактической попытки
// отправки. reason попадает в ErrorMessage и доступен клиенту в GetMessage.
func (s *Stage) publishRejectedStatus(routedMsg *pipeline.RoutedMessage, traceID, reason string) {
	segments := shared.SplitMessage(routedMsg.Text)
	errMsg := reason
	sentMsg := &pipeline.SentMessage{
		SchemaVersion: 1,
		MessageID:     routedMsg.MessageID,
		TraceID:       traceID,
		ProviderID:    routedMsg.ProviderID,
		OperatorID:    routedMsg.OperatorID,
		RouteID:       routedMsg.RouteID,
		Channel:       "sms",
		Status:        string(messagestatus.Rejected),
		ErrorMessage:  &errMsg,
		SentAt:        time.Now(),
		SegmentsCount: len(segments),
	}
	data, err := sentMsg.Serialize()
	if err != nil {
		s.logger.Error().Err(err).
			Str("message_id", routedMsg.MessageID.String()).
			Msg("ошибка сериализации rejected SentMessage")
		return
	}
	s.publisher().PublishAsync(
		s.cfg.Kafka.TopicSent,
		routedMsg.ProviderID.String(),
		data,
		[]sarama.RecordHeader{
			{Key: []byte("message_id"), Value: []byte(routedMsg.MessageID.String())},
			{Key: []byte("provider_id"), Value: []byte(routedMsg.ProviderID.String())},
			{Key: []byte("status"), Value: []byte(messagestatus.Rejected)},
		},
	)
}

// dlrMessageLookup описывает минимальный контракт, нужный для резолва
// SMPP message_id провайдера → internal message UUID при построении
// DLRMessage. Вынесен отдельно чтобы buildDLRMessage был юнит-тестируемым
// без реального *storage.MessageRepository.
type dlrMessageLookup interface {
	GetBySMPPMessageID(ctx context.Context, smppMessageID string) (*shared.Message, error)
}

// buildDLRMessage конвертирует DeliverSMData из провайдера в DLRMessage
// для публикации в Kafka. Возвращает (msg, true) если lookup внутреннего
// message UUID успешен; (nil, false) если SMPP message_id неизвестен —
// callback должен skip publish, иначе DLR уйдёт в очередь с uuid.Nil и
// downstream потребители его silently дропнут (см. docs/superpowers/plans/2026-04-21-fix-dlr-webhook-delivery.md).
func buildDLRMessage(ctx context.Context, repo dlrMessageLookup, data *smsc.DeliverSMData, now time.Time) (*queue.DLRMessage, bool) {
	msg, err := repo.GetBySMPPMessageID(ctx, data.SMPPMessageID)
	if err != nil || msg == nil {
		log.Warn().
			Err(err).
			Str("smpp_message_id", data.SMPPMessageID).
			Str("provider_id", data.ProviderID.String()).
			Msg("DLR для неизвестного SMPP message_id — skipping publish")
		return nil, false
	}
	dlrMsg := &queue.DLRMessage{
		MessageID:          msg.ID,
		ClientID:           msg.ClientID,
		SMPPMessageID:      data.SMPPMessageID,
		ProviderID:         &data.ProviderID,
		ReceiptedMessageID: data.SMPPMessageID,
		Stat:               data.Stat,
		Source:             data.Source,
		Destination:        data.Destination,
		Text:               data.Text,
		DoneDate:           &now,
		CreatedAt:          now,
	}
	if msg.SubmittedAt != nil {
		dlrMsg.SubmitDate = msg.SubmittedAt
	}
	return dlrMsg, true
}

// reportProviderUnavailable классифицирует ошибку отправки как недоступность
// провайдера (provider.UnavailableError / ErrProviderUnavailable): пишет
// трейс-событие и инкрементирует метрику provider_unreachable. Вынесено из
// processMessage отдельно, чтобы ветка ErrProviderUnavailable была покрыта
// юнит-тестом без Kafka/DB (хвост ревью фундамента (в)). Возвращает true,
// если ошибка классифицирована как недоступность.
func (s *Stage) reportProviderUnavailable(traceID, messageID, providerID, providerName string, sendErr error) bool {
	if !errors.Is(sendErr, provider.ErrProviderUnavailable) {
		return false
	}
	trace.Log(s.logger, traceID, messageID, "sender.connect", "unreachable").
		Err(sendErr).
		Str("provider_id", providerID).
		Str("provider_name", providerName).
		Msg("provider connection unavailable — surfacing as failed send")
	monitoring.PipelineMessagesProcessed.WithLabelValues("sender", "provider_unreachable").Inc()
	return true
}

// transportFor выбирает транспорт провайдера из реестра по providers.transport
// (system_type — источник совместимости, см. smsc.ResolveTransport). Отдельный
// метод — шов диспетчера для тестов и будущих политик выбора (ADR-0005, Д2).
func (s *Stage) transportFor(p *shared.Provider) (string, provider.Transport, error) {
	name := smsc.ResolveTransport(p)
	tr, err := s.transports.Get(name)
	return name, tr, err
}

// providerConfigFromShared проецирует провайдера из БД в SPI-конфиг
// pkg/module/provider.Config. providers.config (JSONB, миграция 000147)
// передаётся как есть — transporter парсит его по своей схеме.
func providerConfigFromShared(p *shared.Provider) provider.Config {
	return provider.Config{
		ProviderID:       p.ID.String(),
		ProviderName:     p.Name,
		Transport:        p.Transport,
		SystemType:       p.SystemType,
		ConfigJSON:       json.RawMessage(p.Config),
		Host:             p.Host,
		Port:             p.Port,
		SystemID:         p.SystemID,
		Password:         p.Password,
		BindType:         p.BindType,
		BindTON:          p.BindTON,
		BindNPI:          p.BindNPI,
		AddrTON:          p.AddrTON,
		AddrNPI:          p.AddrNPI,
		AddressRange:     p.AddressRange,
		MaxConnections:   p.MaxConnections,
		ThroughputPerSec: p.ThroughputPerSec,
	}
}

// routedToProviderMessage конвертирует pipeline.RoutedMessage в SPI-сообщение
// pkg/module/provider.Message для Transport.Submit.
func routedToProviderMessage(rm *pipeline.RoutedMessage) *provider.Message {
	m := &provider.Message{
		ID:           rm.MessageID.String(),
		Source:       rm.Source,
		Destination:  rm.Destination,
		Text:         rm.Text,
		PriorityFlag: rm.Priority,
	}
	if rm.ClientID != nil {
		m.ClientID = rm.ClientID.String()
	}
	return m
}

// Close выполняет graceful shutdown stage: закрывает consumer, producer и pool.
func (s *Stage) Close() error {
	s.logger.Info().Msg("закрытие sender stage")

	var firstErr error

	if err := s.consumer.Close(); err != nil {
		s.logger.Error().Err(err).Msg("ошибка закрытия consumer")
		firstErr = err
	}

	if err := s.producer.Close(); err != nil {
		s.logger.Error().Err(err).Msg("ошибка закрытия producer")
		if firstErr == nil {
			firstErr = err
		}
	}

	if err := s.pool.Close(); err != nil {
		s.logger.Error().Err(err).Msg("ошибка закрытия SMPP pool")
		if firstErr == nil {
			firstErr = err
		}
	}

	if s.billingConn != nil {
		s.billingConn.Close()
	}
	if s.tarificationConn != nil {
		s.tarificationConn.Close()
	}

	return firstErr
}
