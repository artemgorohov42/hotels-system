-- Finalized windows of the stream. `panel` separates experiments with their own topic and checkpoint.
CREATE TABLE panel_window (
  panel        text        NOT NULL,
  hotel_id     text        NOT NULL,
  window_start timestamptz NOT NULL,
  window_end   timestamptz NOT NULL,
  check_ins    bigint      NOT NULL,
  batch_id     bigint      NOT NULL,
  written_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (panel, hotel_id, window_start)
);
