-- Lab 6, step 1 "expand". Version N does not know these objects and keeps working.

CREATE TABLE service_package (
  id          text PRIMARY KEY,
  hotel_id    text    NOT NULL REFERENCES hotel (id),
  name        text    NOT NULL,
  price_minor bigint  NOT NULL CHECK (price_minor > 0),
  per_night   boolean NOT NULL
);
CREATE INDEX service_package_hotel ON service_package (hotel_id);

-- Ordered packages with the prices of that moment: [{"id", "name", "price_minor", "quantity"}].
-- NULL: the row was written by version N, the backfill turns it into [] "without packages".
ALTER TABLE booking ADD COLUMN packages jsonb;
CREATE INDEX booking_without_packages ON booking (id) WHERE packages IS NULL;

-- New behaviour is switched on when no process of version N is left.
CREATE TABLE feature_flag (
  name    text PRIMARY KEY,
  enabled boolean NOT NULL
);
INSERT INTO feature_flag (name, enabled) VALUES ('service_packages', false);

INSERT INTO service_package (id, hotel_id, name, price_minor, per_night) VALUES
  ('kyiv-breakfast', 'kyiv', 'Сніданок', 45000, true),
  ('kyiv-transfer', 'kyiv', 'Трансфер з аеропорту', 90000, false),
  ('lviv-breakfast', 'lviv', 'Сніданок', 35000, true),
  ('bukovel-skipass', 'bukovel', 'Скі-пас', 160000, true),
  ('warsaw-breakfast', 'warsaw', 'Śniadanie', 6000, true);
