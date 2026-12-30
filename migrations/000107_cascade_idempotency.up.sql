-- migrations/000107_cascade_idempotency.up.sql
--
-- delivery_attempts is PARTITIONED by created_at (000069), and PostgreSQL
-- requires partition keys inside UNIQUE constraints on partitioned tables.
-- This migration therefore never applied on PG15+; the real constraint is
-- created by 000115 (UNIQUE including created_at).
--
-- Fresh-install fix: on the partitioned shape this migration is now a
-- guarded no-op, so migrations apply linearly; on a hypothetical
-- non-partitioned table it still applies the original constraint.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public'
          AND c.relname = 'delivery_attempts'
          AND c.relkind = 'p'
    ) THEN
        RAISE NOTICE 'delivery_attempts is partitioned — skipping 000107 (superseded by 000115).';
        RETURN;
    END IF;

    -- Pre-flight: duplicates would abort the constraint creation.
    ALTER TABLE delivery_attempts
        ADD CONSTRAINT uq_delivery_step UNIQUE (delivery_id, step_order);
END $$;
