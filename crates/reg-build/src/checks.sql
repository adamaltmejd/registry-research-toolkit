-- Post-write checks of the catalog file (schema v4): each returns no rows.
-- PRAGMA integrity_check runs separately (it returns 'ok').
PRAGMA foreign_key_check;

-- (1) namespace consistency
SELECT pid FROM register EXCEPT SELECT pid FROM ident WHERE kind='register';
-- The implicit table takes its register's id, held in ident as the register's.
SELECT pid FROM tbl WHERE implicit = 0 EXCEPT SELECT pid FROM ident WHERE kind='table';
SELECT pid FROM variable EXCEPT SELECT pid FROM ident WHERE kind='variable';
SELECT pid FROM var_set WHERE kind='set' EXCEPT SELECT pid FROM ident WHERE kind='set';
SELECT pid FROM ident INTERSECT SELECT pid FROM ident_retired;
SELECT pid FROM var_set INTERSECT SELECT pid FROM ident_retired;
-- Picking units contain at least two distinct final variables, all in their register.
SELECT s.pid FROM var_set s LEFT JOIN var_set_member m ON m.set_id = s.id
WHERE s.kind = 'set' GROUP BY s.id HAVING COUNT(DISTINCT m.variable_id) < 2;
SELECT s.pid FROM var_set s JOIN var_set_member m ON m.set_id = s.id
JOIN variable v ON v.id = m.variable_id
WHERE s.kind = 'set' AND s.register_id <> v.register_id;
-- Presentation axes belong to picking units and retain a dense authored order.
SELECT a.set_id FROM var_set_axis a JOIN var_set s ON s.id = a.set_id WHERE s.kind <> 'set';
SELECT set_id FROM var_set_axis GROUP BY set_id HAVING MIN(ord) <> 0 OR MAX(ord) + 1 <> COUNT(*);
-- A register's bare-name key is its public name (the pid's last segment), not its handle.
-- Public names are lowercase slugs, so SQL lower() agrees with fold_identity.
SELECT pid FROM ident WHERE kind = 'register'
  AND name_fold <> lower(substr(pid, length(rtrim(pid, replace(pid, '/', ''))) + 1));

-- (4) no overlap within (variable, table, release): one folded spelling at a time in
-- one delivery (a NULL release is one group)
SELECT id FROM (
  SELECT id, start, LAG(end) OVER (
    PARTITION BY variable_id, table_id, release_id ORDER BY start) AS prev_end
  FROM segment) WHERE start < prev_end;
-- (4b) a segment's release is a primary of its table that covers it, and only a table
-- whose primaries share a day holds segments per release
SELECT s.id FROM segment s JOIN release r ON r.id = s.release_id
WHERE r.table_id <> s.table_id OR r.is_primary IS NOT 1 OR s.start < r.start OR s.end > r.end;
SELECT DISTINCT s.table_id FROM segment s WHERE s.release_id IS NOT NULL AND NOT EXISTS (
  SELECT 1 FROM release a JOIN release b ON b.table_id = a.table_id AND b.id <> a.id
  WHERE a.table_id = s.table_id AND a.is_primary = 1 AND b.is_primary = 1
    AND a.start < b.end AND b.start < a.end);
-- and there an occurrence of a release never sits in a segment of no release
SELECT o.id FROM occurrence o JOIN segment s ON s.id = o.segment_id
WHERE o.release_id IS NOT NULL AND s.release_id IS NULL AND EXISTS (
  SELECT 1 FROM release a JOIN release b ON b.table_id = a.table_id AND b.id <> a.id
  WHERE a.table_id = s.table_id AND a.is_primary = 1 AND b.is_primary = 1
    AND a.start < b.end AND b.start < a.end);

-- (5) ambiguity is marked and symmetric, within one release: two releases' segments do
-- not contest, a segment of no release contests every release
SELECT a.id FROM segment a JOIN segment b
  ON b.table_id = a.table_id AND b.fold_id = a.fold_id AND b.variable_id <> a.variable_id
 AND a.start < b.end AND b.start < a.end
 AND (a.release_id IS NULL OR b.release_id IS NULL OR a.release_id = b.release_id)
WHERE a.state <> 'ambiguous';

-- (6) segment inside table coverage
SELECT s.id FROM segment s WHERE NOT EXISTS (
  SELECT 1 FROM tbl_span t WHERE t.table_id = s.table_id AND t.start <= s.start AND s.end <= t.end);

-- (7) used occurrences sit inside their segment
SELECT o.id FROM occurrence o
  JOIN segment s ON s.id = o.segment_id
  JOIN spelling sp ON sp.id = o.spelling_id
WHERE o.variable_id <> s.variable_id OR o.table_id <> s.table_id OR sp.fold_id <> s.fold_id
   OR o.start < s.start OR o.end > s.end
   -- an occurrence of a release sits in its release's segment, or its period's primary's
   OR (o.release_id IS NOT NULL AND s.release_id IS NOT NULL AND s.release_id <> o.release_id
       AND NOT EXISTS (SELECT 1 FROM release r JOIN release p ON p.id = s.release_id
         WHERE r.id = o.release_id AND p.table_id = r.table_id AND p.start = r.start
           AND p.end = r.end AND p.qualifier = r.qualifier))
   OR (s.state <> 'ambiguous' AND (
         (s.valueset_id IS NOT NULL AND o.valueset_id IS NOT s.valueset_id)
      OR (s.class_version_id IS NOT NULL AND o.class_version_id IS NOT s.class_version_id)
      -- a blank field is one the segment's occurrences disagree on
      OR (s.valueset_id IS NULL AND o.valueset_id IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM occurrence p WHERE p.segment_id = s.id AND p.valueset_id IS NOT o.valueset_id))
      OR (s.class_version_id IS NULL AND o.class_version_id IS NOT NULL AND NOT EXISTS (
           SELECT 1 FROM occurrence p WHERE p.segment_id = s.id
             AND p.class_version_id IS NOT o.class_version_id))));
-- Type agreement uses reg-frame's family map in verify.rs.

-- A segment's date encoding is the one its occurrences that state one agree on.
SELECT s.id FROM segment s
  JOIN occurrence o ON o.segment_id = s.id AND o.date_encoding IS NOT NULL
GROUP BY s.id
HAVING CASE WHEN count(DISTINCT o.date_encoding) = 1
       THEN s.date_encoding IS NOT min(o.date_encoding) ELSE s.date_encoding IS NOT NULL END;
SELECT s.id FROM segment s WHERE s.date_encoding IS NOT NULL AND NOT EXISTS (
  SELECT 1 FROM occurrence o WHERE o.segment_id = s.id AND o.date_encoding IS NOT NULL);

-- A column-year states each text on the occurrence or in its row list, never both,
-- unless curation set the occurrence's.
SELECT t.occurrence_id FROM occurrence_row_text t JOIN occurrence o ON o.id = t.occurrence_id
WHERE t.opdef_text IS NOT NULL AND o.opdef_text IS NOT NULL AND NOT EXISTS (
  SELECT 1 FROM override x WHERE x.subject_kind = 'occurrence' AND x.subject_id = o.id
    AND x.field = 'operational_definition');
SELECT t.occurrence_id FROM occurrence_row_text t JOIN occurrence o ON o.id = t.occurrence_id
WHERE t.unit_text IS NOT NULL AND o.unit_text IS NOT NULL AND NOT EXISTS (
  SELECT 1 FROM override x WHERE x.subject_kind = 'occurrence' AND x.subject_id = o.id
    AND x.field = 'unit');

-- Special values only on a variable with a date column.
SELECT v.variable_id FROM variable_special_value v WHERE NOT EXISTS (
  SELECT 1 FROM occurrence o WHERE o.variable_id = v.variable_id AND o.status = 'used'
    AND (o.dtype IN ('date','datetime') OR o.date_encoding IS NOT NULL));

-- (8) variables have segments; hull matches
SELECT v.id FROM variable v LEFT JOIN (
  SELECT variable_id, MIN(start) s, MAX(end) e FROM segment GROUP BY variable_id) g
  ON g.variable_id = v.id
WHERE g.variable_id IS NULL OR g.s <> v.start OR g.e <> v.end;

-- (9) one primary per parsed (table, period, qualifier)
SELECT table_id, start, end, qualifier FROM release WHERE parse_state <> 'unparsed'
GROUP BY table_id, start, end, qualifier HAVING SUM(is_primary) <> 1;
-- (9c) primary releases of one table have distinct names: an order names a primary by
-- it. An edition collision (F8) may repeat a name: only one of the pair is primary.
SELECT r.table_id, n.body FROM release r JOIN text n ON n.id = r.name_text
WHERE r.is_primary = 1 GROUP BY r.table_id, n.body HAVING COUNT(*) > 1;

-- (10) value-set structure (the hash is re-verified by `catalog verify`, not SQL)
SELECT valueset_id FROM vs_item GROUP BY valueset_id HAVING MAX(ord) + 1 <> COUNT(*);
SELECT v.id FROM valueset v JOIN (SELECT valueset_id, COUNT(*) n FROM vs_item GROUP BY valueset_id) c
  ON c.valueset_id = v.id WHERE c.n <> v.n_items;
SELECT i.valueset_id, i.ord FROM vs_item i WHERE i.parent_ord IS NOT NULL AND NOT EXISTS (
  SELECT 1 FROM vs_item p WHERE p.valueset_id = i.valueset_id AND p.ord = i.parent_ord);
-- a value set's classification link: equal is the version's content; subset has no
-- code outside the version but its sentinels. A set anti-join: vs_item has no index on
-- code, and SQLite indexes the NOT IN subquery itself (0.23 s at 0.80.0 scale; a
-- correlated NOT EXISTS scans the version's items per code). Both columns are NOT NULL.
SELECT v.id FROM valueset v JOIN class_version c ON c.id = v.class_version_id
WHERE v.class_match = 'equal' AND c.valueset_id <> v.id;
SELECT DISTINCT v.id FROM valueset v
  JOIN class_version c ON c.id = v.class_version_id
  JOIN vs_item i ON i.valueset_id = v.id
WHERE v.class_match = 'subset' AND i.sentinel = 0
  AND (c.valueset_id, i.code_text) NOT IN (
    SELECT valueset_id, code_text FROM vs_item
    WHERE valueset_id IN (SELECT valueset_id FROM class_version));

-- A classification states a part on every version or on none: its page groups the
-- versions by part, and a version without one would belong to no line.
SELECT f.pid FROM class_family f JOIN class_version c ON c.family_id = f.id
GROUP BY f.id HAVING COUNT(c.part_text) NOT IN (0, COUNT(*));

-- Class-version periods describe book existence. Same-family overlaps are allowed;
-- applicability belongs to exact-version occurrence bindings.

-- (12) continues is acyclic (variables and tables)
WITH RECURSIVE walk(k, origin, node, depth) AS (
  SELECT subject_kind, subject_id, object_id, 1 FROM relation WHERE kind = 'continues'
  UNION ALL
  SELECT w.k, w.origin, r.object_id, w.depth + 1 FROM walk w JOIN relation r
    ON r.kind = 'continues' AND r.subject_kind = w.k AND r.subject_id = w.node
  WHERE w.depth < 64)
SELECT k, origin FROM walk WHERE origin = node;

-- (13) successors of one table start on distinct days
SELECT object_id, at_start FROM relation
WHERE kind = 'continues' AND subject_kind = 'table'
GROUP BY object_id, at_start HAVING COUNT(*) > 1;

-- unplaced occurrences belong to unparsed releases
SELECT o.id FROM occurrence o LEFT JOIN release r ON r.id = o.release_id
WHERE o.status = 'unplaced' AND (r.id IS NULL OR r.parse_state <> 'unparsed');

-- search rows and FTS rows agree (contentless index: compare counts)
SELECT 1 WHERE (SELECT COUNT(*) FROM search_item) <> (SELECT COUNT(*) FROM search_docsize);

-- supplementary FTS rows use the primary search rowid of a variable
SELECT d.id FROM search_description_docsize d LEFT JOIN search_item s ON s.id = d.id
WHERE s.kind IS NOT 'variable';

-- every code row has a value set, and its value sets are exactly the segment-referenced
-- sets that hold its (code, label) pair
SELECT id FROM search_item s WHERE kind = 'code' AND NOT EXISTS (
  SELECT 1 FROM search_code_valueset c WHERE c.item_id = s.id);
SELECT 1 WHERE EXISTS (
  SELECT s.id, v.valueset_id FROM vs_item v
    JOIN search_item s ON s.kind = 'code' AND s.code_text = v.code_text
      AND s.label_text IS v.label_text
  WHERE EXISTS (SELECT 1 FROM segment g WHERE g.valueset_id = v.valueset_id)
  EXCEPT SELECT item_id, valueset_id FROM search_code_valueset
) OR EXISTS (
  SELECT item_id, valueset_id FROM search_code_valueset
  EXCEPT SELECT s.id, v.valueset_id FROM vs_item v
    JOIN search_item s ON s.kind = 'code' AND s.code_text = v.code_text
      AND s.label_text IS v.label_text
  WHERE EXISTS (SELECT 1 FROM segment g WHERE g.valueset_id = v.valueset_id)
);

-- meta has its required keys
SELECT column1 FROM (VALUES ('schema_version'),('generation_id'),('catalog_version'),
  ('builder_version'),('sqlite_version'),('open_start'),('open_end'),
  ('curation_digest'),('period_grammar'),('delivery_name_grammar'))
EXCEPT SELECT key FROM meta;

-- a stored pdf is the size its row states (verify.rs re-hashes it)
SELECT id FROM doc WHERE kind = 'pdf' AND bytes <> length(content);

-- every document has its search row
SELECT d.id FROM doc d WHERE NOT EXISTS (
  SELECT 1 FROM search_item s WHERE s.kind = 'document' AND s.entity_id = d.id);

-- a series break's subject exists, and a release subject is placed (its scope is its period)
SELECT b.id FROM series_break b WHERE NOT CASE b.subject_kind
  WHEN 'register' THEN EXISTS (SELECT 1 FROM register r WHERE r.id = b.subject_id)
  WHEN 'table' THEN EXISTS (SELECT 1 FROM tbl t WHERE t.id = b.subject_id)
  WHEN 'release' THEN EXISTS (SELECT 1 FROM release x WHERE x.id = b.subject_id AND x.start IS NOT NULL)
  WHEN 'variable' THEN EXISTS (SELECT 1 FROM variable v WHERE v.id = b.subject_id)
END;
