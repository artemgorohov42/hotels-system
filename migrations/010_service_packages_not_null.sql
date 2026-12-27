-- The scan does not block reads and writes; SET NOT NULL then trusts the validated constraint.
ALTER TABLE booking VALIDATE CONSTRAINT booking_packages_required;
ALTER TABLE booking ALTER COLUMN packages SET NOT NULL;
ALTER TABLE booking DROP CONSTRAINT booking_packages_required;
DROP INDEX booking_without_packages;
