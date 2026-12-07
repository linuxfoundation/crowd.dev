-- V1788393601's rescore, scoring and counting only live links as competing GitHub links
-- (linuxfoundation/lfx-cdp-insights-ops#1282).

CREATE OR REPLACE PROCEDURE rescore_package_repo_confidence(
    p_repo_ids   bigint[] DEFAULT NULL,
    chunk_size   int      DEFAULT 25000,
    INOUT applied_rows int DEFAULT 0
)
LANGUAGE plpgsql AS $$
DECLARE
    batch_rows   int;
    updated_rows int;
    cursor_id    bigint := 0;
BEGIN
    IF chunk_size IS NULL OR chunk_size <= 0 THEN
        RAISE EXCEPTION 'rescore_package_repo_confidence: chunk_size must be positive, got %', chunk_size;
    END IF;

    -- Session-level: survives the internal COMMITs below.
    IF NOT pg_try_advisory_lock(hashtextextended('rescore_package_repo_confidence', 0)) THEN
        RAISE EXCEPTION 'rescore_package_repo_confidence: another execution is already in progress';
    END IF;

    applied_rows := 0;

    LOOP
            WITH batch AS (
                SELECT pr.id
                  FROM package_repos pr
                 WHERE pr.id > cursor_id
                   AND pr.deleted_at IS NULL
                   AND (p_repo_ids IS NULL OR pr.repo_id = ANY(p_repo_ids))
                   -- deps_dev rows with NULL provenance were ingested before this column existed;
                   -- skip them so the backfill does not downgrade SLSA/attestation links to 0.50.
                   -- They will be rescored correctly once the next ingest populates provenance.
                   AND NOT (pr.source = 'deps_dev' AND pr.provenance IS NULL)
                 ORDER BY pr.id
                 LIMIT chunk_size
                   FOR UPDATE
            ),
            updated AS (
                UPDATE package_repos pr
                   SET confidence = s.confidence,
                       verified_at = GREATEST(clock_timestamp(), cur.verified_at + interval '1 millisecond')
                  FROM batch b
                  JOIN package_repos cur ON cur.id = b.id
                  JOIN packages p ON p.id = cur.package_id
                  JOIN repos r ON r.id = cur.repo_id,
                       LATERAL (
                         SELECT package_repo_confidence(
                           cur.source, p.ecosystem, cur.signal, cur.ownership_match, cur.provenance,
                           r.archived, r.is_fork, r.disabled, r.host,
                           EXISTS (
                             SELECT 1
                               FROM package_repos c
                               JOIN repos cr ON cr.id = c.repo_id
                              WHERE c.package_id = cur.package_id
                                AND c.repo_id <> cur.repo_id
                                AND cr.host = 'github'
                                AND cr.deleted_at IS NULL
                                AND c.deleted_at IS NULL
                           ),
                           cur.repo_id
                         ) AS confidence
                       ) s
                 WHERE pr.id = b.id
                   AND s.confidence IS DISTINCT FROM cur.confidence
                RETURNING pr.id
            )
            SELECT COUNT(*), COALESCE(MAX(b.id), cursor_id),
                   (SELECT COUNT(*) FROM updated)
              INTO batch_rows, cursor_id, updated_rows
              FROM batch b;

            applied_rows := applied_rows + updated_rows;

            COMMIT;

            EXIT WHEN batch_rows < chunk_size;
        END LOOP;

    PERFORM pg_advisory_unlock(hashtextextended('rescore_package_repo_confidence', 0));
END;
$$;
