-- Keep operational delivery outbox retention scans index-only.
-- Do NOT index detector_state_snapshots(source_event_id): it breaks HOT updates.
CREATE INDEX IF NOT EXISTS delivery_outbox_delivered_retention_idx
    ON delivery_outbox (delivered_at, outbox_id)
    WHERE status = 'delivered' AND delivered_at IS NOT NULL;
