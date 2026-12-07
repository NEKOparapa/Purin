CREATE TABLE IF NOT EXISTS session_context_failures (
    run_id TEXT PRIMARY KEY REFERENCES dispatch_jobs(job_id),
    read_prefix INTEGER NOT NULL CHECK(read_prefix >= 0)
);

-- Freeze the old raw-history read cursor before later turns advance it. Only
-- conversations with a prior context-budget failure need their transcripts counted.
WITH history AS (
    SELECT h.run_id, h.conversation_id, j.status, j.error,
        json_array_length(j.messages) AS slots,
        COALESCE(SUM(json_array_length(j.messages)) OVER (
            PARTITION BY h.conversation_id ORDER BY h.seq
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0) AS start_slot
    FROM session_history h JOIN dispatch_jobs j ON j.job_id=h.run_id
    WHERE h.conversation_id IN (
        SELECT conversation_id FROM dispatch_jobs
        WHERE status='failed' AND error LIKE 'ContextLimitError:%'
    )
)
INSERT OR IGNORE INTO session_context_failures(run_id,read_prefix)
    SELECT h.run_id, MIN(h.slots, MAX(0, COALESCE(m.read_count, 0) - h.start_slot))
    FROM history h LEFT JOIN session_model_state m ON m.conversation_id=h.conversation_id
    WHERE h.status='failed' AND h.error LIKE 'ContextLimitError:%';
