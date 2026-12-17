SET LOCAL lock_timeout = '5s';

-- NULL provenance blocks every link to the repo.
CREATE TABLE IF NOT EXISTS package_repo_blocks (
    id         bigserial PRIMARY KEY,
    repo_url   text NOT NULL,
    provenance text,
    reason     text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS package_repo_blocks_repo_url_provenance_idx
    ON package_repo_blocks (repo_url, COALESCE(provenance, ''));

INSERT INTO package_repo_blocks (repo_url, provenance, reason) VALUES
    ('https://github.com/micro/go-micro', 'GO_ORIGIN', 'deps.dev GO_ORIGIN maps go-micro.dev vanity paths onto this repo'),
    ('https://github.com/npm/security-holder', NULL, 'npm placeholder for packages removed for security reasons'),
    ('https://github.com/npm/deprecate-holder', NULL, 'npm placeholder for deprecated packages'),
    ('https://github.com/pypa/sampleproject', NULL, 'PyPI packaging template copied into unrelated packages')
ON CONFLICT DO NOTHING;

ALTER TABLE package_repos ADD COLUMN IF NOT EXISTS blocked boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION package_repo_blocked(p_repo_url text, p_provenance text)
RETURNS bool
LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT 1
          FROM package_repo_blocks b
         WHERE b.repo_url = p_repo_url
           AND (b.provenance IS NULL OR b.provenance = p_provenance)
    );
$$;

DROP FUNCTION IF EXISTS package_repo_confidence(
    text, text, text, text, bool, bool, bool, text, bool, bigint
);
DROP FUNCTION IF EXISTS package_repo_confidence(
    text, text, text, text, text, bool, bool, bool, text, bool, bigint
);

CREATE OR REPLACE FUNCTION package_repo_confidence(
    p_source           text,
    p_ecosystem        text,
    p_signal           text,
    p_ownership_match  text,
    p_provenance       text,
    p_archived         bool,
    p_is_fork          bool,
    p_disabled         bool,
    p_host             text,
    p_competing_github bool,
    p_blocked          bool,
    p_repo_id          bigint
)
RETURNS numeric(12, 9)
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    base            numeric;
    source_priority int;
    offset_units    bigint;
BEGIN
    source_priority := CASE p_source
        WHEN 'manual'    THEN 3
        WHEN 'deps_dev'  THEN 2
        WHEN 'declared'  THEN 1
        ELSE 0
    END;

    IF p_blocked IS TRUE THEN
        RETURN 0.05 + (source_priority::bigint * 1000 + COALESCE(p_repo_id, 0) % 1000) * 0.000000001;
    END IF;

    base := CASE p_source
        WHEN 'manual'    THEN 0.99
        WHEN 'heuristic' THEN 0.30
        WHEN 'deps_dev'  THEN CASE p_provenance
            WHEN 'SLSA_ATTESTATION'             THEN 0.99
            WHEN 'RUBYGEMS_PUBLISH_ATTESTATION' THEN 0.95
            WHEN 'PYPI_PUBLISH_ATTESTATION'     THEN 0.95
            WHEN 'GO_ORIGIN'                    THEN 0.90
            ELSE 0.50
        END
        WHEN 'declared' THEN CASE WHEN p_ecosystem = 'maven' THEN 0.80 ELSE 0.85 END
        ELSE 0.30
    END;

    IF p_source = 'declared' THEN
        IF p_signal = 'secondary' THEN
            base := base - 0.10;
        END IF;

        IF p_ownership_match = 'unmatched' THEN
            base := base - 0.25;
        ELSIF p_ownership_match = 'no_evidence' THEN
            base := base - 0.10;
        END IF;
    END IF;

    IF p_disabled IS TRUE THEN
        base := 0.05 + LEAST(base, 0.99) * 0.004;
        offset_units := source_priority::bigint * 1000 + COALESCE(p_repo_id, 0) % 1000;
    ELSE
        IF p_archived IS TRUE THEN
            base := base - 0.20;
        END IF;

        IF p_is_fork IS TRUE THEN
            base := base - 0.10;
        END IF;

        IF p_competing_github IS TRUE AND p_host IS NOT NULL AND p_host <> 'github' THEN
            base := base - 0.05;
        END IF;

        base := GREATEST(base, 0.05);

        offset_units := source_priority::bigint * 1000000 + COALESCE(p_repo_id, 0) % 1000000;
    END IF;

    RETURN LEAST(base + offset_units * 0.000000001, 0.999999999);
END;
$$;

-- Rolling-deploy compat for writers still on 11 args; drop once all pass p_blocked.
CREATE OR REPLACE FUNCTION package_repo_confidence(
    p_source           text,
    p_ecosystem        text,
    p_signal           text,
    p_ownership_match  text,
    p_provenance       text,
    p_archived         bool,
    p_is_fork          bool,
    p_disabled         bool,
    p_host             text,
    p_competing_github bool,
    p_repo_id          bigint
)
RETURNS numeric(12, 9)
LANGUAGE sql IMMUTABLE AS $$
    SELECT package_repo_confidence(
        p_source, p_ecosystem, p_signal, p_ownership_match, p_provenance,
        p_archived, p_is_fork, p_disabled, p_host, p_competing_github, false, p_repo_id
    )
$$;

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
                 ORDER BY pr.id
                 LIMIT chunk_size
                   FOR UPDATE
            ),
            updated AS (
                UPDATE package_repos pr
                   SET confidence = s.confidence,
                       blocked = bl.blocked,
                       verified_at = GREATEST(clock_timestamp(), cur.verified_at + interval '1 millisecond')
                  FROM batch b
                  JOIN package_repos cur ON cur.id = b.id
                  JOIN packages p ON p.id = cur.package_id
                  JOIN repos r ON r.id = cur.repo_id,
                       LATERAL (SELECT package_repo_blocked(r.url, cur.provenance) AS blocked) bl,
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
                                AND c.deleted_at IS NULL
                                AND NOT c.blocked
                           ),
                           bl.blocked,
                           cur.repo_id
                         ) AS confidence
                       ) s
                 WHERE pr.id = b.id
                   AND (bl.blocked OR cur.blocked OR NOT (cur.source = 'deps_dev' AND cur.provenance IS NULL))
                   AND (s.confidence IS DISTINCT FROM cur.confidence OR bl.blocked IS DISTINCT FROM cur.blocked)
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
