-- Each Octolens workspace has its own keywords, and keyword ids may repeat across workspaces.
-- Existing rows all come from the Linux Foundation workspace, whose sync unit channel is 'octolens-global'.
ALTER TABLE integration."octolensKeywordMappings"
    ADD COLUMN IF NOT EXISTS workspace TEXT NOT NULL DEFAULT 'octolens-global';

ALTER TABLE integration."octolensKeywordMappings"
    DROP CONSTRAINT IF EXISTS "octolensKeywordMappings_integrationId_keywordId_key";

ALTER TABLE integration."octolensKeywordMappings"
    ADD CONSTRAINT "octolensKeywordMappings_workspace_integrationId_keywordId_key"
    UNIQUE (workspace, "integrationId", "keywordId");
