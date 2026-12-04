alter table "organizationProjectMatches"
    add column recommendation text
        check (recommendation in ('block', 'keep', 'unsure')),
    add column "recommendationReason" text,
    add column "recommendationEvidence" jsonb,
    add column "recommendedAt" timestamp with time zone,
    add constraint "organizationProjectMatches_recommendation_complete"
        check ((recommendation is null) = ("recommendedAt" is null));
