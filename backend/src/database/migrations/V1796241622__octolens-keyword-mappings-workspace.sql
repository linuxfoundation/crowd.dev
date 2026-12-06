-- Existing rows are the Linux Foundation workspace's (channel 'octolens-global'). The old
-- (integrationId, keywordId) key stays until no running worker writes without a workspace.
ALTER TABLE integration."octolensKeywordMappings"
    ADD COLUMN IF NOT EXISTS workspace TEXT NOT NULL DEFAULT 'octolens-global';

ALTER TABLE integration."octolensKeywordMappings"
    ADD CONSTRAINT "octolensKeywordMappings_workspace_integrationId_keywordId_key"
    UNIQUE (workspace, "integrationId", "keywordId");
