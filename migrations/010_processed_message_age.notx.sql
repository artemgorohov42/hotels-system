-- For the removal of old marks. See 009 about the form of the file.
SET lock_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS processed_message_age;
CREATE INDEX CONCURRENTLY processed_message_age ON processed_message (processed_at);
