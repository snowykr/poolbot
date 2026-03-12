UPDATE channels
SET option = 'inactive'
WHERE LOWER(TRIM(option)) = 'periodic';

ALTER TABLE channels
ALTER COLUMN option SET DEFAULT 'inactive';
