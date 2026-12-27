-- Rooms are assigned only by the current owner of the "room allocator" role (fencing).
CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE role_generation (
  role          text PRIMARY KEY,
  generation    bigint NOT NULL,
  owner         text   NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE room_assignment (
  booking_id uuid PRIMARY KEY REFERENCES booking (id),
  room_id    text      NOT NULL REFERENCES room (id),
  stay       daterange NOT NULL,
  generation bigint    NOT NULL,
  -- false: written in the experiment with fencing off, sandbox types only.
  fenced     boolean   NOT NULL DEFAULT true,
  -- Second line of defence behind the generation check.
  CONSTRAINT room_assignment_no_overlap EXCLUDE USING gist (room_id WITH =, stay WITH &&) WHERE (fenced)
);
CREATE INDEX room_assignment_room ON room_assignment (room_id);

-- The order in which the allocator serves bookings: it takes the first one and stops.
CREATE INDEX booking_waiting_for_room ON booking (check_in, nights DESC, id) WHERE status = 'confirmed';

CREATE TABLE allocation_history (
  id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  role       text        NOT NULL,
  operation  text        NOT NULL CHECK (operation IN ('register', 'assign')),
  owner      text        NOT NULL,
  generation bigint      NOT NULL,
  booking_id uuid,
  room_id    text,
  accepted   boolean     NOT NULL,
  reason     text,
  at         timestamptz NOT NULL DEFAULT now()
);
