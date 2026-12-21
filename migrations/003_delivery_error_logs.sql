-- =============================================================================
-- 有赞统一事件网关：只追加投递错误尝试日志表（003_delivery_error_logs.sql）
-- 解决原 gw.deliveries 在重试成功后清空 last_error_* 导致 /admin/errors 丢失瞬时失败的问题。
-- 幂等执行，包含从现有 gw.deliveries 与 gw.alert_outbox 的历史失败记录回填。
-- =============================================================================

BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS gw.delivery_error_logs (
    log_id          BIGSERIAL    PRIMARY KEY,
    delivery_id     BIGINT       REFERENCES gw.deliveries(delivery_id) ON DELETE SET NULL,
    event_id        BIGINT       NOT NULL REFERENCES gw.events(event_id) ON DELETE CASCADE,
    event_key       VARCHAR(64)  NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    msg_id          VARCHAR(128) NOT NULL,
    target_name     VARCHAR(64)  NOT NULL,
    attempt         INTEGER      NOT NULL DEFAULT 1,
    http_status     INTEGER,
    error_code      VARCHAR(64),
    error_message   TEXT         NOT NULL,
    duration_ms     INTEGER,
    retryable       BOOLEAN      NOT NULL DEFAULT TRUE,
    is_dead_letter  BOOLEAN      NOT NULL DEFAULT FALSE,
    source          VARCHAR(32)  NOT NULL DEFAULT 'LIVE_DISPATCH',
    source_ref      VARCHAR(128) UNIQUE,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gw_deliv_err_created
    ON gw.delivery_error_logs (created_at DESC, log_id DESC);
CREATE INDEX IF NOT EXISTS idx_gw_deliv_err_target_created
    ON gw.delivery_error_logs (target_name, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_gw_deliv_err_event
    ON gw.delivery_error_logs (event_id, log_id DESC);
CREATE INDEX IF NOT EXISTS idx_gw_deliv_err_delivery
    ON gw.delivery_error_logs (delivery_id)
    WHERE delivery_id IS NOT NULL;

-- 1. 回填 gw.deliveries 中当前仍保留 last_error_message 的记录（含历史迁移错误）
INSERT INTO gw.delivery_error_logs (
    delivery_id, event_id, event_key, event_type, msg_id, target_name,
    attempt, http_status, error_code, error_message, duration_ms,
    retryable, is_dead_letter, source, source_ref, created_at
)
SELECT
    d.delivery_id, d.event_id, d.event_key, d.event_type, d.msg_id, d.target_name,
    GREATEST(d.attempts, 1), d.last_http_status, d.last_error_code, d.last_error_message, d.last_duration_ms,
    (d.status <> 'DEAD_LETTER'), (d.status = 'DEAD_LETTER'),
    'BACKFILL_DELIVERY', 'delivery:' || d.delivery_id::text, d.updated_at
FROM gw.deliveries d
WHERE d.last_error_message IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM gw.schema_migrations WHERE version='003_delivery_error_logs')
  AND NOT EXISTS (SELECT 1 FROM gw.delivery_error_logs l
                  WHERE l.delivery_id=d.delivery_id AND l.attempt=GREATEST(d.attempts,1))
ON CONFLICT (source_ref) DO NOTHING;

-- 2. 从 gw.alert_outbox 回填历史“首次失败后重试恢复”的投递告警样本（如 #102784 / 投递 #124328）
INSERT INTO gw.delivery_error_logs (
    delivery_id, event_id, event_key, event_type, msg_id, target_name,
    attempt, http_status, error_code, error_message, duration_ms,
    retryable, is_dead_letter, source, source_ref, created_at
)
SELECT
    a.delivery_id, d.event_id, d.event_key, d.event_type, d.msg_id, d.target_name,
    COALESCE(NULLIF(a.payload->>'attempts', '')::int, 1),
    NULLIF(a.payload->>'http_status', '')::int,
    COALESCE(NULLIF(a.payload->>'error_code', ''), 'ALERT_BACKFILL'),
    COALESCE(
        NULLIF(a.payload->>'error_message', ''),
        a.title
          || ' (' || COALESCE(NULLIF(a.payload->>'error_code', ''), 'UNKNOWN')
          || CASE WHEN NULLIF(a.payload->>'duration_ms', '') IS NOT NULL
                  THEN ', ' || (a.payload->>'duration_ms') || ' ms' ELSE '' END
          || ', 聚合 ' || a.occurrence_count::text || ' 次；历史已重试恢复)'
    ),
    NULLIF(a.payload->>'duration_ms', '')::int,
    (a.severity <> 'CRITICAL'),
    (a.severity = 'CRITICAL'),
    'BACKFILL_ALERT',
    'alert:' || a.delivery_id::text || ':' || COALESCE(NULLIF(a.payload->>'attempts', '')::int, 1)::text,
    a.first_seen_at
FROM gw.alert_outbox a
JOIN gw.deliveries d ON d.delivery_id = a.delivery_id
WHERE a.delivery_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM gw.schema_migrations WHERE version='003_delivery_error_logs')
  AND NOT EXISTS (SELECT 1 FROM gw.delivery_error_logs l
                  WHERE l.delivery_id=a.delivery_id
                    AND l.attempt=COALESCE(NULLIF(a.payload->>'attempts', '')::int, 1))
ORDER BY a.first_seen_at, a.id
ON CONFLICT (source_ref) DO NOTHING;

INSERT INTO gw.schema_migrations (version)
VALUES ('003_delivery_error_logs')
ON CONFLICT (version) DO NOTHING;

COMMIT;
