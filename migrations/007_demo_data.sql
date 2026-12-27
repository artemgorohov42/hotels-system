-- Demo data used by the examples of contracts/*.yaml and by the experiments.
-- Logins: guest1 / guest-pass, guest2 / guest-pass, admin / admin-pass (role staff).

INSERT INTO hotel (id, name, tz, currency) VALUES
  ('kyiv', 'Готель «Дніпро», Київ', 'Europe/Kyiv', 'UAH'),
  ('lviv', 'Готель «Ратуша», Львів', 'Europe/Kyiv', 'UAH'),
  ('bukovel', 'Шале «Говерла», Буковель', 'Europe/Kyiv', 'UAH'),
  ('warsaw', 'Hotel Wisła, Warszawa', 'Europe/Warsaw', 'PLN'),
  ('sandbox', 'Тестовий готель для дослідів', 'Europe/Kyiv', 'UAH');

INSERT INTO room_type (id, hotel_id, name, rooms, sandbox) VALUES
  ('kyiv-standard', 'kyiv', 'Стандарт', 3000, false),
  ('kyiv-suite', 'kyiv', 'Президентський люкс', 1, false),
  ('lviv-standard', 'lviv', 'Стандарт', 20, false),
  ('lviv-attic', 'lviv', 'Мансарда', 3, false),
  ('bukovel-chalet', 'bukovel', 'Шале', 10, false),
  ('warsaw-standard', 'warsaw', 'Standard', 15, false),
  ('sandbox-race', 'sandbox', 'Дослід конкурентності', 5, true),
  ('sandbox-fence', 'sandbox', 'Дослід перевірки покоління', 2, true);

INSERT INTO room (id, room_type_id, number)
SELECT t.id || '-' || n, t.id, n FROM room_type t, generate_series(1, t.rooms) AS n;

-- Prices are in minor units; weekends cost 20 % more.
INSERT INTO room_night (room_type_id, night, available, price_minor)
SELECT t.id, d::date, t.rooms, p.base * CASE WHEN extract(isodow FROM d) IN (5, 6) THEN 120 ELSE 100 END / 100
FROM room_type t
JOIN (VALUES
  ('kyiv-standard', 250000), ('kyiv-suite', 1500000), ('lviv-standard', 180000), ('lviv-attic', 220000),
  ('bukovel-chalet', 600000), ('warsaw-standard', 45000), ('sandbox-race', 100000), ('sandbox-fence', 100000)
) AS p (room_type_id, base) ON p.room_type_id = t.id
CROSS JOIN generate_series(date '2026-10-01', date '2028-12-31', interval '1 day') AS d;

INSERT INTO app_user (id, login, name, password_hash, role) VALUES
  ('u-guest1', 'guest1', 'Олена Коваль', 'scrypt$16384$8$1$686f74656c732d677565737431$df4092bf1379d2fc73aee9b6a7801d0ba14b874c396f2c283145ce09baa838af84327b251ddba824f2b48fde039423673cad0778518cb3c8466af5c1ac186286', 'user'),
  ('u-guest2', 'guest2', 'Андрій Мельник', 'scrypt$16384$8$1$686f74656c732d677565737432$87a5f758df2bcd34eeb49681f57d56f486b6bd0de4468dfacd2aa623a08b75c50c1df80997d8ff14d072930101004f356e4f2b3a006cc5ec9e3dc75c40553555', 'user'),
  ('u-admin', 'admin', 'Оксана Бондар', 'scrypt$16384$8$1$686f74656c732d61646d696e$a3fc37e0d36936d85192056d809f4876f7f0cab226cc5f511652166792b83cd012a07f38be1cec96d2338d10de30c74e2dc44963f9a5ce8c4b378d95db0c554b', 'staff');

INSERT INTO notification_feed (user_id) SELECT id FROM app_user;

ANALYZE;
