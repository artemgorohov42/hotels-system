CREATE TABLE app_user (
  id            text PRIMARY KEY,
  login         text NOT NULL UNIQUE,
  name          text NOT NULL,
  password_hash text NOT NULL,
  role          text NOT NULL CHECK (role IN ('user', 'staff'))
);

-- Only a hash of the token is stored: a leaked table does not open sessions.
CREATE TABLE session (
  id         uuid PRIMARY KEY,
  token_hash bytea       NOT NULL UNIQUE,
  user_id    text        NOT NULL REFERENCES app_user (id),
  created_at timestamptz NOT NULL DEFAULT now(),
  expires_at timestamptz NOT NULL
);
CREATE INDEX session_owner ON session (user_id);
CREATE INDEX session_expiry ON session (expires_at);

-- Bookings of both channels live in one table, so the occupancy of a night has one source.
CREATE TABLE booking (
  id               uuid PRIMARY KEY,
  source           text        NOT NULL CHECK (source IN ('web', 'channel')),
  user_id          text        REFERENCES app_user (id),
  room_type_id     text        NOT NULL REFERENCES room_type (id),
  check_in         date        NOT NULL,
  nights           integer     NOT NULL CHECK (nights BETWEEN 1 AND 30),
  guest_name       text,
  total_minor      bigint      NOT NULL CHECK (total_minor > 0),
  prepayment_minor bigint      NOT NULL CHECK (prepayment_minor > 0),
  currency         text        NOT NULL,
  status           text        NOT NULL CHECK (status IN ('held', 'confirmed', 'expired', 'cancelled')),
  version          bigint      NOT NULL DEFAULT 1,
  created_at       timestamptz NOT NULL DEFAULT now(),
  expires_at       timestamptz,
  CHECK ((source = 'web') = (user_id IS NOT NULL)),
  CHECK (status <> 'held' OR expires_at IS NOT NULL)
);
-- Keyset pagination of "my bookings".
CREATE INDEX booking_user_feed ON booking (user_id, created_at DESC, id DESC) WHERE user_id IS NOT NULL;
CREATE INDEX booking_active_stays ON booking (room_type_id, check_in) WHERE status IN ('held', 'confirmed');
CREATE INDEX booking_due_holds ON booking (expires_at) WHERE status = 'held';

CREATE TABLE idempotency_key (
  user_id         text        NOT NULL REFERENCES app_user (id),
  operation       text        NOT NULL,
  key             text        NOT NULL,
  fingerprint     bytea       NOT NULL,
  state           text        NOT NULL CHECK (state IN ('processing', 'completed')),
  response_status integer,
  response_body   json,
  location        text,
  expires_at      timestamptz NOT NULL,
  PRIMARY KEY (user_id, operation, key),
  CHECK (state = 'processing' OR (response_status IS NOT NULL AND response_body IS NOT NULL))
);
CREATE INDEX idempotency_key_expiry ON idempotency_key (expires_at);
