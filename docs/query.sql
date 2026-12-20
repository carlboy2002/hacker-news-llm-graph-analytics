-- Source filters for the two reads. Scans can incur BigQuery charges.
SELECT id, type, parent, timestamp, title, descendants
FROM `bigquery-public-data.hacker_news.full`
WHERE timestamp >= TIMESTAMP '2023-01-01' AND timestamp < TIMESTAMP '2024-01-01'
  AND type IN ('story', 'comment');

SELECT id, text
FROM `bigquery-public-data.hacker_news.full`
WHERE timestamp >= TIMESTAMP '2023-01-01' AND timestamp < TIMESTAMP '2024-01-01'
  AND type = 'comment';
