ALTER TABLE packages
    ADD COLUMN IF NOT EXISTS republished_by text,
    ADD COLUMN IF NOT EXISTS republished_from_purl text;

-- org.webjars:webjars-* is WebJars' own tooling, not a republished package.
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
