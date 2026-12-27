-- Hotels and the shared resource of both channels: rooms of a type left for a night.

CREATE TABLE hotel (
  id       text PRIMARY KEY,
  name     text NOT NULL,
  tz       text NOT NULL,
  currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$')
);

CREATE TABLE room_type (
  id       text PRIMARY KEY,
  hotel_id text    NOT NULL REFERENCES hotel (id),
  name     text    NOT NULL,
  rooms    integer NOT NULL CHECK (rooms > 0),
  -- Experiments without protection are allowed only on sandbox types.
  sandbox  boolean NOT NULL DEFAULT false
);
CREATE INDEX room_type_hotel ON room_type (hotel_id);

CREATE TABLE room (
  id           text PRIMARY KEY,
  room_type_id text    NOT NULL REFERENCES room_type (id),
  number       integer NOT NULL,
  in_service   boolean NOT NULL DEFAULT true,
  UNIQUE (room_type_id, number)
);

CREATE TABLE room_night (
  room_type_id text    NOT NULL REFERENCES room_type (id),
  night        date    NOT NULL,
  available    integer NOT NULL CHECK (available >= 0),
  price_minor  bigint  NOT NULL CHECK (price_minor > 0),
  closed       boolean NOT NULL DEFAULT false,
  PRIMARY KEY (room_type_id, night)
);
