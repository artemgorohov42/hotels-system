CREATE TABLE operation (
  id           uuid PRIMARY KEY,
  kind         text        NOT NULL CHECK (kind IN ('prepayment')),
  user_id      text        NOT NULL REFERENCES app_user (id),
  booking_id   uuid        NOT NULL REFERENCES booking (id),
  amount_minor bigint      NOT NULL CHECK (amount_minor > 0),
  currency     text        NOT NULL,
  status       text        NOT NULL CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
  version      bigint      NOT NULL DEFAULT 1,
  result       jsonb,
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX operation_booking ON operation (booking_id);
-- A guest cannot pay twice for one booking, whatever keys the client sends.
CREATE UNIQUE INDEX operation_one_open_per_booking ON operation (booking_id)
  WHERE status IN ('pending', 'running', 'succeeded');

-- Transactional outbox. `seq` gives the publishing order, `event_id` stays the same in every retry.
CREATE TABLE outbox (
  seq            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id       uuid        NOT NULL UNIQUE,
  topic          text        NOT NULL,
  message_key    text        NOT NULL,
  type           text        NOT NULL,
  entity_id      text        NOT NULL,
  entity_version bigint      NOT NULL,
  schema_version integer     NOT NULL DEFAULT 1,
  payload        jsonb       NOT NULL,
  occurred_at    timestamptz NOT NULL DEFAULT now(),
  published_at   timestamptz
);
CREATE INDEX outbox_unpublished ON outbox (seq) WHERE published_at IS NULL;

CREATE TABLE processed_message (
  handler      text        NOT NULL,
  event_id     uuid        NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (handler, event_id)
);

-- `head` is incremented under a row lock held until commit: positions of a user have no gaps and
-- become visible in order, so a reader never skips a notification committed later.
CREATE TABLE notification_feed (
  user_id text PRIMARY KEY REFERENCES app_user (id),
  head    bigint NOT NULL DEFAULT 0
);
CREATE TABLE notification (
  user_id    text        NOT NULL REFERENCES notification_feed (user_id),
  position   bigint      NOT NULL,
  id         uuid        NOT NULL UNIQUE,
  kind       text        NOT NULL,
  payload    jsonb       NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, position)
);

CREATE TABLE ws_ticket (
  ticket_hash bytea PRIMARY KEY,
  session_id  uuid        NOT NULL REFERENCES session (id) ON DELETE CASCADE,
  expires_at  timestamptz NOT NULL
);
CREATE INDEX ws_ticket_session ON ws_ticket (session_id);
