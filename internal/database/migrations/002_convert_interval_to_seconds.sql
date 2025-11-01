-- Convert interval from minutes to seconds
-- This migration converts existing interval values from minutes to seconds
-- by multiplying them by 60

UPDATE channels SET interval = interval * 60 WHERE interval > 0;

