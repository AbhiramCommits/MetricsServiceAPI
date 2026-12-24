-- Turns every change after :watermark into customer versions (SCD type 2).
-- Several changes to one customer give several versions. A change that leaves region
-- and segment as they were gives none. The steps run in one transaction.

-- step: work out the versions
CREATE TEMP TABLE dim_customer_steps ON COMMIT DROP AS
WITH changes AS (
    SELECT change_id, op, committed_at, customer_id, region, segment
    FROM staging.stg_customers
    WHERE change_id > :watermark AND change_id <= :upper
),
-- The current version takes part too, as the row before the first change.
timeline AS (
    SELECT change_id, op, committed_at, customer_id, region, segment, false AS existing
    FROM changes
    UNION ALL
    SELECT d.from_change_id, 'I', d.valid_from, d.customer_id, d.region, d.segment, true
    FROM warehouse.dim_customer d
    WHERE d.to_change_id IS NULL
      AND d.customer_id IN (SELECT customer_id FROM changes)
),
compared AS (
    SELECT *,
           lag(op) OVER w AS previous_op,
           lag(region) OVER w AS previous_region,
           lag(segment) OVER w AS previous_segment
    FROM timeline
    WINDOW w AS (PARTITION BY customer_id ORDER BY change_id)
),
steps AS (
    SELECT *
    FROM compared
    WHERE existing
       OR (op = 'D' AND previous_op <> 'D')
       OR (op <> 'D' AND (previous_op IS NULL OR previous_op = 'D'
                          OR (region, segment) IS DISTINCT FROM (previous_region, previous_segment)))
),
versions AS (
    SELECT *,
           lead(change_id) OVER w AS next_change_id,
           lead(committed_at) OVER w AS next_committed_at
    FROM steps
    WINDOW w AS (PARTITION BY customer_id ORDER BY change_id)
)
SELECT customer_id, region, segment, op, existing, change_id, committed_at,
       next_change_id, next_committed_at
FROM versions;

-- step: close the versions that end
UPDATE warehouse.dim_customer d
SET to_change_id = s.next_change_id, valid_to = s.next_committed_at
FROM dim_customer_steps s
WHERE s.existing AND s.next_change_id IS NOT NULL
  AND d.customer_id = s.customer_id AND d.to_change_id IS NULL;

-- step: add the new ones
INSERT INTO warehouse.dim_customer
    (customer_id, region, segment, valid_from, valid_to, from_change_id, to_change_id)
SELECT customer_id, region, segment, committed_at, next_committed_at, change_id, next_change_id
FROM dim_customer_steps
WHERE NOT existing AND op <> 'D';

-- step: count
SELECT count(*) FILTER (WHERE NOT existing AND op <> 'D') AS inserted,
       count(*) FILTER (WHERE existing AND next_change_id IS NOT NULL) AS updated,
       count(*) FILTER (WHERE NOT existing AND op = 'D') AS deleted
FROM dim_customer_steps;
