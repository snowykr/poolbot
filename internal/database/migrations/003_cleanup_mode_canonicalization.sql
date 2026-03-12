UPDATE channels
SET option = 'inactive'
WHERE option = 'periodic';

ALTER TABLE channels
ALTER COLUMN option SET DEFAULT 'inactive';
