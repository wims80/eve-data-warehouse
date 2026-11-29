-- Dropped and destroyed items for every source_date in the range, inclusive.
-- param date_from: date required
-- param date_to: date required
SELECT *
FROM items
WHERE source_date BETWEEN $date_from AND $date_to
-- Each container before what it holds, in the merged layer's own order.
ORDER BY source_date, killmail_id, parent_ordinal NULLS FIRST, ordinal
