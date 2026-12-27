-- Lets the backfill find the rows of version N. Built without blocking bookings, so outside of a transaction.
-- An interrupted build leaves an invalid index: the file starts by removing it and may be run again.
SET lock_timeout = 0; -- waits for old transactions, but nobody waits for it
DROP INDEX CONCURRENTLY IF EXISTS booking_without_packages;
CREATE INDEX CONCURRENTLY booking_without_packages ON booking (id) WHERE packages IS NULL;
