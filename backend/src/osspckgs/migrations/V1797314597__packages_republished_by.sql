-- Flag republished Maven packages (WebJars, mvnpm) (linuxfoundation/lfx-cdp-insights-ops#1290).
ALTER TABLE packages
    ADD COLUMN IF NOT EXISTS republished_by text,
    ADD COLUMN IF NOT EXISTS republished_from_purl text;

-- 'webjars' | 'mvnpm', NULL otherwise. org.webjars:webjars-* is WebJars tooling, not a republish.
CREATE OR REPLACE FUNCTION package_republished_by(p_ecosystem text, p_namespace text, p_name text)
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT CASE
        WHEN p_ecosystem IS DISTINCT FROM 'maven' OR p_namespace IS NULL THEN NULL
        WHEN p_namespace = 'org.webjars' AND starts_with(p_name, 'webjars-') THEN NULL
        WHEN p_namespace = 'org.webjars' OR starts_with(p_namespace, 'org.webjars.') THEN 'webjars'
        WHEN p_namespace = 'org.mvnpm' OR starts_with(p_namespace, 'org.mvnpm.') THEN 'mvnpm'
    END
$$;

-- Original npm purl where the Maven coordinates encode it, NULL otherwise.
CREATE OR REPLACE FUNCTION package_republished_from_purl(p_ecosystem text, p_namespace text, p_name text)
RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT lower(CASE
        WHEN p_ecosystem IS DISTINCT FROM 'maven' OR p_namespace IS NULL THEN NULL
        WHEN p_namespace = 'org.webjars.npm' THEN
            CASE
                WHEN starts_with(p_name, 'github-com-') THEN NULL
                WHEN strpos(p_name, '__') > 0 THEN
                    'pkg:npm/%40' || split_part(p_name, '__', 1)
                        || '/' || substr(p_name, strpos(p_name, '__') + 2)
                ELSE 'pkg:npm/' || p_name
            END
        WHEN p_namespace IN ('org.mvnpm', 'org.mvnpm.locked') THEN 'pkg:npm/' || p_name
        WHEN p_namespace ~ '^org\.mvnpm\.(locked\.)?at\.[^.]' THEN
            'pkg:npm/%40' || regexp_replace(p_namespace, '^org\.mvnpm\.(locked\.)?at\.', '')
                || '/' || p_name
    END)
$$;
