package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/IBM/sarama"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/magomed-gadzhiev/msgswitch/internal/config"
	"github.com/magomed-gadzhiev/msgswitch/internal/module/httptransport"
	"github.com/magomed-gadzhiev/msgswitch/internal/monitoring"
	pipelinepersist "github.com/magomed-gadzhiev/msgswitch/internal/pipeline/persist"
	pipelinerouter "github.com/magomed-gadzhiev/msgswitch/internal/pipeline/router"
	pipelinesender "github.com/magomed-gadzhiev/msgswitch/internal/pipeline/sender"
	pipelinestatus "github.com/magomed-gadzhiev/msgswitch/internal/pipeline/status"
	"github.com/magomed-gadzhiev/msgswitch/internal/queue"
	maintenancesvc "github.com/magomed-gadzhiev/msgswitch/internal/services/maintenance"
	networksvc "github.com/magomed-gadzhiev/msgswitch/internal/services/network"
	"github.com/magomed-gadzhiev/msgswitch/internal/shared"
	"github.com/magomed-gadzhiev/msgswitch/internal/smsc"
	"github.com/magomed-gadzhiev/msgswitch/internal/storage"
	"github.com/magomed-gadzhiev/msgswitch/pkg/module/provider"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog/log"
)

func main() {
	// Parse flags
	stage := flag.String("stage", "", "Pipeline stage: router, sender, status")
	workerID := flag.String("worker-id", "", "Unique worker ID")
	flag.Parse()

	// Load configuration
	cfg, err := config.Load("")
	if err != nil {
		log.Fatal().Err(err).Msg("ошибка загрузки конфигурации")
	}

	// Override stage from flag (flag > env > config)
	if *stage != "" {
		cfg.Pipeline.Stage = *stage
	}
	if cfg.Pipeline.Stage == "" {
		log.Fatal().Msg("не указана стадия pipeline (--stage=router|sender|status|persist)")
	}

	// Validate stage
	switch cfg.Pipeline.Stage {
	case "router", "sender", "status", "persist":
		// ok
	default:
		log.Fatal().Str("stage", cfg.Pipeline.Stage).Msg("неизвестная стадия pipeline")
	}

	// Init logger
	shared.InitLogger(cfg.Service.Env)

	// Determine worker ID
	wID := *workerID
	if wID == "" {
		wID = os.Getenv("SERVICE_NAME")
	}
	if wID == "" {
		hostname, _ := os.Hostname()
		wID = fmt.Sprintf("pipeline-%s-%s", cfg.Pipeline.Stage, hostname)
	}

	log.Info().
		Str("stage", cfg.Pipeline.Stage).
		Str("worker_id", wID).
		Str("version", cfg.Service.Version).
		Msg("запуск pipeline-worker")

	// Connect to database
	db, err := storage.NewDBWithConfig(
		cfg.Database.GetDSN(),
		cfg.Database.MaxOpenConns,
		cfg.Database.MaxIdleConns,
		cfg.Database.ConnMaxLifetime,
		cfg.Database.ConnMaxIdleTime,
	)
	if err != nil {
		log.Fatal().Err(err).Msg("ошибка подключения к базе данных")
	}
	defer db.Close()

	// Create pgx pool for COPY-based persist stage
	pgxConnStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s&default_query_exec_mode=simple_protocol",
		cfg.Database.User, cfg.Database.Password,
		cfg.Database.Host, cfg.Database.Port,
		cfg.Database.Database, cfg.Database.SSLMode)
	pgxPool, err := pgxpool.New(context.Background(), pgxConnStr)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to create pgx pool")
	}
	defer pgxPool.Close()

	// Connect to Redis (for sender stage limits cache + pub/sub)
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.Redis.GetAddr(),
		Password: cfg.Redis.Password,
		DB:       cfg.Redis.DB,
	})

	// Wait for Kafka
	log.Info().Msg("ожидание готовности Kafka брокеров")
	if err := queue.WaitForKafka(&cfg.Kafka, 30, 2*time.Second); err != nil {
		log.Fatal().Err(err).Msg("Kafka брокеры недоступны")
	}

	// Auto-create pipeline Kafka topics
	ensureTopics(&cfg.Kafka)

	// Health checker
	healthChecker := monitoring.NewHealthChecker(wID, cfg.Service.Version)
	healthChecker.SetDatabase(db.DB)

	// Metrics HTTP server
	metricsMux := http.NewServeMux()
	metricsMux.HandleFunc("/health", healthChecker.Handler())
	metricsMux.HandleFunc("/health/live", healthChecker.LivenessHandler())
	metricsMux.HandleFunc("/health/ready", healthChecker.ReadinessHandler())
	if cfg.Monitoring.Prometheus.Enabled {
		metricsMux.Handle(cfg.Monitoring.Prometheus.Path, promhttp.Handler())
	}

	// Generic HTTP-транспорт (ADR-0005, Д3): строится до старта metrics-сервера,
	// чтобы его DLR-вебхук был смонтирован вместе с /health|/metrics. Транспорт
	// передаётся в sender stage, который регистрирует его в реестре как
	// singleton (transport='http'). На остальных стадиях вебхук не монтируется:
	// DLRCallback регистрируется только в sender.
	var httpTransport *httptransport.Transport
	if cfg.Pipeline.Stage == "sender" {
		providerRepo := storage.NewProviderRepository(db)
		httpTransport, err = httptransport.New(httptransport.Options{
			Logger: &log.Logger,
			// Вебхуку нужен конфиг провайдера (секрет auth и маппинг статусов
			// DLR живут в providers.config): резолвим по provider_id из пути.
			ResolveConfig: func(ctx context.Context, providerID string) (provider.Config, error) {
				id, parseErr := uuid.Parse(providerID)
				if parseErr != nil {
					return provider.Config{}, fmt.Errorf("provider_id в пути вебхука не UUID: %w", parseErr)
				}
				p, getErr := providerRepo.GetByID(ctx, id)
				if getErr != nil {
					return provider.Config{}, getErr
				}
				return provider.Config{
					ProviderID:   p.ID.String(),
					ProviderName: p.Name,
					Transport:    p.Transport,
					ConfigJSON:   json.RawMessage(p.Config),
				}, nil
			},
		})
		if err != nil {
			log.Fatal().Err(err).Msg("ошибка создания HTTP-транспорта провайдеров")
		}
		metricsMux.Handle(httptransport.WebhookPathPrefix, httpTransport.WebhookHandler())
		log.Info().
			Str("path", httptransport.WebhookPathPrefix+"{provider_id}").
			Msg("DLR-вебхук HTTP-транспорта смонтирован на metrics-сервере")
	}

	metricsServer := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.Monitoring.MetricsPort),
		Handler:      metricsMux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	go func() {
		log.Info().Str("addr", metricsServer.Addr).Msg("HTTP сервер для metrics запущен")
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error().Err(err).Msg("ошибка запуска HTTP сервера для metrics")
		}
	}()

	// Context for graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start consumer lag monitor for pipeline consumer groups
	monitoring.StartConsumerLagMonitor(ctx, cfg.Kafka.Brokers,
		[]string{"pipeline-router", "pipeline-sender", "pipeline-status", "pipeline-persist"},
		15*time.Second,
	)

	// Background DB-maintenance loops ported from the retired cmd/worker:
	// SRA materialization retries and partition pre-creation. A shared
	// advisory lock elects one runner across all pipeline-worker replicas
	// (stage x N replicas), so the work is not duplicated.
	go runMaintenanceLoops(ctx, pgxPool)

	// Dispatch to selected stage
	go func() {
		var stageErr error
		switch cfg.Pipeline.Stage {
		case "router":
			stageErr = runRouterStage(ctx, cfg, db)
		case "sender":
			stageErr = runSenderStage(ctx, cfg, db, rdb, httpTransport)
		case "status":
			stageErr = runStatusStage(ctx, cfg, db, pgxPool)
		case "persist":
			stageErr = runPersistStage(ctx, cfg, pgxPool)
		}
		if stageErr != nil {
			log.Error().Err(stageErr).Str("stage", cfg.Pipeline.Stage).Msg("ошибка стадии pipeline")
			cancel()
		}
	}()

	// Wait for shutdown signal
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-quit:
		log.Info().Str("signal", sig.String()).Msg("получен сигнал остановки")
	case <-ctx.Done():
		log.Info().Msg("context cancelled, shutting down")
	}

	// Graceful shutdown
	cancel()

	// Drain timeout: allow in-flight messages to complete
	log.Info().Msg("ожидание завершения in-flight сообщений (drain timeout 10s)")
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer drainCancel()

	// Wait for drain timeout or until context expires
	// Stage goroutine will exit because ctx is cancelled;
	// deferred stage.Close() calls will wait for consumer goroutines to finish.
	<-drainCtx.Done()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("ошибка остановки HTTP сервера")
	}

	log.Info().Str("stage", cfg.Pipeline.Stage).Msg("pipeline-worker остановлен")
}

func runRouterStage(ctx context.Context, cfg *config.Config, db *storage.DB) error {
	stage, err := pipelinerouter.NewStage(cfg, db)
	if err != nil {
		return fmt.Errorf("ошибка создания router stage: %w", err)
	}
	defer stage.Close()
	return stage.Run(ctx)
}

func runSenderStage(ctx context.Context, cfg *config.Config, db *storage.DB, rdb *redis.Client, httpTransport *httptransport.Transport) error {
	// Инфраструктура send-пути создаётся в композиционном корне и передаётся
	// и в stage, и в фабрики транспортов.
	pool := smsc.NewPool(&cfg.Worker)
	producer, err := queue.NewAsyncProducer(&cfg.Kafka)
	if err != nil {
		pool.Close()
		return fmt.Errorf("ошибка создания async producer: %w", err)
	}

	// Реестр транспортов провайдеров (ADR-0005, Д2): выбор экземпляра — по
	// providers.transport (миграция 000146). Новые транспорты регистрируются
	// здесь же, рядом со встроенными.
	transports := provider.NewRegistry()
	if err := transports.Register(provider.TransportSMPP, func() (provider.Transport, error) {
		return smsc.NewSMPPTransport(pool), nil
	}); err != nil {
		producer.Close()
		pool.Close()
		return fmt.Errorf("ошибка регистрации транспорта smpp: %w", err)
	}
	if err := transports.Register(provider.TransportSimulator, func() (provider.Transport, error) {
		return smsc.NewSimulatorTransport(pool, storage.NewStubConfigRepository(db), producer, cfg.Kafka.TopicDLR), nil
	}); err != nil {
		producer.Close()
		pool.Close()
		return fmt.Errorf("ошибка регистрации транспорта simulator: %w", err)
	}
	// Generic HTTP-транспорт (ADR-0005, Д3): singleton построен в main до
	// старта metrics-сервера — тот же экземпляр обслуживает DLR-вебхук.
	if httpTransport != nil {
		if err := transports.Register(provider.TransportHTTP, func() (provider.Transport, error) {
			return httpTransport, nil
		}); err != nil {
			producer.Close()
			pool.Close()
			return fmt.Errorf("ошибка регистрации транспорта http: %w", err)
		}
	}

	stage, err := pipelinesender.NewStage(cfg, db, rdb, pool, producer, transports)
	if err != nil {
		return fmt.Errorf("ошибка создания sender stage: %w", err)
	}
	defer stage.Close()
	return stage.Run(ctx)
}

func runStatusStage(ctx context.Context, cfg *config.Config, db *storage.DB, pgxPool *pgxpool.Pool) error {
	stage, err := pipelinestatus.NewStage(cfg, db, pgxPool)
	if err != nil {
		return fmt.Errorf("ошибка создания status stage: %w", err)
	}
	defer stage.Close()
	return stage.Run(ctx)
}

func runPersistStage(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool) error {
	stage, err := pipelinepersist.NewStage(cfg, pool)
	if err != nil {
		return fmt.Errorf("ошибка создания persist stage: %w", err)
	}
	defer stage.Close()
	return stage.Run(ctx)
}

// maintenanceLockKey identifies the DB-maintenance leadership slot shared by
// every pipeline-worker replica (stage x N replicas).
const maintenanceLockKey = 0x534D5301

// runMaintenanceLoops elects a single maintenance leader via a session-level
// Postgres advisory lock and, while holding it, runs the two background loops
// that used to live in cmd/worker:
//
//  1. SRA retry loop — re-applies failed subaccount routing materializations
//     every 60s (Plan 4 Task 6).
//  2. Partition maintenance — ensures monthly partitions exist 6 months
//     ahead for all partitioned tables, daily (Plan 7 Task 6).
//
// Followers poll for the lock every 30s and take over when the current
// holder's session dies, so leadership follows process death without ops
// action. Holding the lock for the process lifetime is intentional: both
// loops are tick-driven and idempotent, and single-runner execution avoids
// duplicate-work log noise (e.g. overlapping-partition alerts).
func runMaintenanceLoops(ctx context.Context, pool *pgxpool.Pool) {
	routeSetItemsRepo := storage.NewResellerRouteSetItemsRepository(pool)
	providerMat := networksvc.NewProviderSetMaterializer(pool)
	routeMat := networksvc.NewRouteSetMaterializer(pool, routeSetItemsRepo)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		conn, err := pool.Acquire(ctx)
		if err != nil {
			log.Warn().Err(err).Msg("maintenance loops: cannot acquire DB connection")
			sleepCtx(ctx, 30*time.Second)
			continue
		}

		var locked bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", maintenanceLockKey).Scan(&locked); err != nil {
			log.Warn().Err(err).Msg("maintenance loops: advisory lock query failed")
			conn.Release()
			sleepCtx(ctx, 30*time.Second)
			continue
		}
		if !locked {
			conn.Release()
			sleepCtx(ctx, 30*time.Second)
			continue
		}

		log.Info().Msg("maintenance loops: leadership acquired")

		loopCtx, cancel := context.WithCancel(ctx)
		go networksvc.RunRetryLoop(loopCtx, pool, providerMat, routeMat, 60*time.Second)
		go maintenancesvc.RunPartitionMaintenanceLoop(loopCtx, pool,
			[]maintenancesvc.PartitionedTable{
				{Name: "audit_log", Naming: maintenancesvc.NamingYMM},
				{Name: "messages", Naming: maintenancesvc.NamingYMM},
				{Name: "lookup_log", Naming: maintenancesvc.NamingYYYYMM},
				{Name: "deliveries", Naming: maintenancesvc.NamingYYYYMM},
				{Name: "delivery_attempts", Naming: maintenancesvc.NamingYYYYMM},
				// click_events: миграция 000047 нарезала партиции только до
				// 2026-05 — без maintenance INSERT падает "no partition found"
				// (обнаружено functional-тестом RecordClick).
				{Name: "click_events", Naming: maintenancesvc.NamingYYYYMM},
			},
			6, 24*time.Hour)

		<-loopCtx.Done()
		cancel()
		conn.Release()
		log.Info().Msg("maintenance loops: leadership released")
		return
	}
}

// sleepCtx waits for d, aborting early on ctx cancellation.
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// ensureTopics creates pipeline Kafka topics on startup if they don't already exist.
func ensureTopics(cfg *config.KafkaConfig) {
	saramaConfig := sarama.NewConfig()
	saramaConfig.Version = sarama.V2_6_0_0

	admin, err := sarama.NewClusterAdmin(cfg.Brokers, saramaConfig)
	if err != nil {
		log.Error().Err(err).Msg("не удалось создать Kafka ClusterAdmin для auto-creation топиков")
		return
	}
	defer admin.Close()

	topics := []struct {
		name       string
		partitions int32
	}{
		{name: cfg.TopicOutgoing, partitions: 32},
		{name: cfg.TopicRouted, partitions: 32},
		{name: cfg.TopicSent, partitions: 16},
		{name: cfg.TopicDLR, partitions: 16},
		{name: cfg.TopicStatus, partitions: 16},
		{name: cfg.TopicFailed, partitions: 8},
	}

	for _, t := range topics {
		log.Info().Str("topic", t.name).Int32("partitions", t.partitions).Msg("создание Kafka топика")

		err := admin.CreateTopic(t.name, &sarama.TopicDetail{
			NumPartitions:     t.partitions,
			ReplicationFactor: 1,
		}, false)
		if err != nil {
			if errors.Is(err, sarama.ErrTopicAlreadyExists) {
				log.Info().Str("topic", t.name).Msg("топик уже существует")
				continue
			}
			log.Error().Err(err).Str("topic", t.name).Msg("ошибка создания Kafka топика")
			continue
		}

		log.Info().Str("topic", t.name).Msg("Kafka топик создан успешно")
	}
}
