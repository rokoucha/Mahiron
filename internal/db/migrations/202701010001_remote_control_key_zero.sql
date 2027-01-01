-- Remote servers report a service without a remote control key as 0, which
-- was stored as a key and sorted such services first.
UPDATE services SET remote_control_key_id = NULL WHERE remote_control_key_id = 0;
