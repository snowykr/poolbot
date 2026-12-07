CREATE SEQUENCE IF NOT EXISTS channels_policy_revision_seq;

ALTER TABLE channels
ADD COLUMN IF NOT EXISTS policy_revision BIGINT;

UPDATE channels
SET policy_revision = nextval('channels_policy_revision_seq')
WHERE policy_revision IS NULL;

ALTER TABLE channels
ALTER COLUMN policy_revision SET DEFAULT nextval('channels_policy_revision_seq');

ALTER TABLE channels
ALTER COLUMN policy_revision SET NOT NULL;

ALTER SEQUENCE channels_policy_revision_seq OWNED BY channels.policy_revision;
