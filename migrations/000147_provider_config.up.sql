-- Декларативный конфиг транспорта провайдера (ADR-0005, решение Д3).
-- Для transport = 'http' (generic HTTP-транспорт, internal/module/httptransport)
-- в config живёт вся специфика агрегатора: базовый URL и шаблон запроса,
-- auth, разбор ответа → provider message id, DLR-вебхук (auth-секрет
-- и маппинг статусов провайдера → внутренние DLR-статусы).
-- Nullable: транспортам с кодовой схемой (smpp, simulator) конфиг не нужен.
ALTER TABLE providers
  ADD COLUMN IF NOT EXISTS config JSONB;
