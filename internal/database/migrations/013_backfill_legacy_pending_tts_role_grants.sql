UPDATE tts_role_grants
SET state = 'unconfirmed'
WHERE state = 'pending';
