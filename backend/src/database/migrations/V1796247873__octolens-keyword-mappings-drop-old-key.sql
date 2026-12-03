-- Every running worker now writes the workspace, so the old key can go: it would stop two
-- workspaces from mapping the same keyword id to the same project.
ALTER TABLE integration."octolensKeywordMappings"
    DROP CONSTRAINT IF EXISTS "octolensKeywordMappings_integrationId_keywordId_key";
