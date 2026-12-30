-- Откат поля transport: индекс и колонка удаляются, легаси-диспатч
-- по system_type='SIMULATOR' снова единственный источник истины.
DROP INDEX IF EXISTS idx_providers_transport;

ALTER TABLE providers
  DROP COLUMN IF EXISTS transport;
