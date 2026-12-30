-- Поле transport выбирает модуль провайдера (транспорт) из реестра на
-- композиционном корне — ADR-0005 (решения Д1/Д2), шаблон — adapter_type у
-- HLR-провайдеров. По умолчанию 'smpp' — весь существующий трафик остаётся
-- на SMPP-транспорте.
ALTER TABLE providers
  ADD COLUMN IF NOT EXISTS transport TEXT NOT NULL DEFAULT 'smpp';

-- Бэкфилл: симуляторы переводятся на симулятор-транспорт там, где
-- совместимость ещё не выражена полем transport (system_type='SIMULATOR').
UPDATE providers
SET transport = 'simulator'
WHERE system_type = 'SIMULATOR'
  AND transport <> 'simulator';

CREATE INDEX IF NOT EXISTS idx_providers_transport ON providers(transport);
