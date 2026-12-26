-- C14: a quarter-hour spine for 2025-03-01.
select q from generate_series(timestamp '2025-03-01 00:00:00', timestamp '2025-03-01 23:45:00', interval 15 minute) t(q)
