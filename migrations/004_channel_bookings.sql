-- Requests of partner channels: the state of a request and the effect applied exactly once.

CREATE TABLE channel_request (
  id           text PRIMARY KEY,
  room_type_id text        NOT NULL REFERENCES room_type (id),
  check_in     date        NOT NULL,
  nights       integer     NOT NULL CHECK (nights BETWEEN 1 AND 30),
  state        text        NOT NULL CHECK (state IN ('queued', 'processing', 'done', 'rejected', 'failed')),
  reason       text,
  arrived_at   timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz
);
CREATE INDEX channel_request_unfinished ON channel_request (state) WHERE state IN ('queued', 'processing');

-- The primary key is the effect key: a repeated delivery finds the saved decision.
CREATE TABLE booking_effect (
  request_id text PRIMARY KEY REFERENCES channel_request (id),
  decision   text        NOT NULL CHECK (decision IN ('confirmed', 'rejected')),
  reason     text,
  booking_id uuid        UNIQUE REFERENCES booking (id),
  decided_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((decision = 'confirmed') = (booking_id IS NOT NULL))
);
