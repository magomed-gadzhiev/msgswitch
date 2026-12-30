-- Add use_subscriber_timezone flag to campaigns.
-- Closes drift D-01 (docs/ac/_DRIFT.md): field was in frontend state and API
-- request body but had no backend persistence — silent data loss.
--
-- Spec: docs/superpowers/specs/2026-04-13-campaign-wizard-redesign.md §"Шаг 3"
-- "Доставить в указанное время по часовому поясу абонента"

-- IF NOT EXISTS: migration 000090 already created the column with
-- IF NOT EXISTS semantics; linear application on a fresh database must
-- not fail here (the CI skip-list for this file predates this guard).
ALTER TABLE campaigns
    ADD COLUMN IF NOT EXISTS use_subscriber_timezone BOOLEAN NOT NULL DEFAULT FALSE;
