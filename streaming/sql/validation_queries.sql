--num of registries on each table
SELECT 'listening_events' AS tabla, COUNT(*) FROM listening_events
UNION ALL SELECT 'songs', COUNT(*) FROM songs
UNION ALL SELECT 'genre_minute_stats', COUNT(*) FROM genre_minute_stats
UNION ALL SELECT 'song_minute_stats', COUNT(*) FROM song_minute_stats;

--events by type and suscrp. plan
SELECT subscription_plan,
       COUNT(*) FILTER (WHERE event_type = 'play') AS plays,
       COUNT(*) FILTER (WHERE event_type = 'skip') AS skips,
       COUNT(*) FILTER (WHERE event_type = 'like') AS likes,
       ROUND(AVG(listened_sec), 1)                 AS avg_listened_sec
FROM listening_events
GROUP BY subscription_plan
ORDER BY plays DESC;

--top 5 most played songs
SELECT s.title, s.artist, s.genre,
       COUNT(*) AS plays
FROM listening_events e
JOIN songs s ON s.song_id = e.song_id
WHERE e.event_type = 'play'
GROUP BY s.title, s.artist, s.genre
ORDER BY plays DESC
LIMIT 5;

--latest 1 min windows by genre
SELECT window_start, genre, plays, skips, likes,
       unique_listeners, avg_listened_sec, skip_rate, updated_at
FROM genre_minute_stats
ORDER BY window_start DESC, plays DESC
LIMIT 16;

-- genre with most skips
SELECT genre,
       SUM(plays) AS plays,
       SUM(skips) AS skips,
       ROUND(SUM(skips)::numeric / NULLIF(SUM(plays) + SUM(skips) + SUM(likes), 0), 3) AS skip_rate
FROM genre_minute_stats
GROUP BY genre
ORDER BY skip_rate DESC;

--checkpoint of updates rows
SELECT window_start, genre, COUNT(*) AS filas_por_llave
FROM genre_minute_stats
GROUP BY window_start, genre
HAVING COUNT(*) > 1;   -- debe regresar 0 filas
