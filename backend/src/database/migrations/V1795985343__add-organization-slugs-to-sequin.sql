ALTER PUBLICATION sequin_pub ADD TABLE "organizationSlugs";
ALTER TABLE public."organizationSlugs" REPLICA IDENTITY FULL;
GRANT SELECT ON "organizationSlugs" to sequin;
