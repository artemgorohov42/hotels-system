-- Lab 6, step 3 "contract", after the backfill and only when version N is gone.
-- THE ROLLBACK BOUNDARY: from here on version N cannot insert bookings.
-- NOT VALID checks new rows only, so the table is locked for a moment, not for a full scan.
ALTER TABLE booking ADD CONSTRAINT booking_packages_required CHECK (packages IS NOT NULL) NOT VALID;
