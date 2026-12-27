-- The due check as a T-SQL view over watermark tables, for the lakehouse SQL analytics endpoint. ILLUSTRATIVE.
--
-- This is the shape we ran in production: every layer writes a high-water mark (`watermarks.last_event_ts`) after it
-- succeeds, and one view answers "which layers have work?" in a single Lookup. This repo's engines checkpoint Delta table
-- *versions* instead, which a SQL endpoint cannot see, so the repo computes the same flags in `nb_due_flags` and stores
-- them in `pipeline_due`. The decisions below are identical; only where the state lives differs.
--
-- Tricks worth copying:
--   * COALESCE(watermark, <old date>): a layer that never ran is due, and the view never returns NULL.
--   * `event_ts <= SYSUTCDATETIME()`: an event dated in the future must not make a layer permanently due.
--   * "Downstream is due when its feeder is due": one Lookup after Bronze decides the whole chain, so no second
--     lookup is needed after Silver has run.
--   * The feed gate opens on material events only, or on a failed delivery that must be retried.
--   * One unconditional pass per day (hour 3 UTC) is the safety net for any bug in the gates above.

CREATE OR ALTER VIEW dbo.vw_pipeline_due AS
WITH wm AS (SELECT pipeline_key, last_event_ts FROM dbo.watermarks),
f AS (
  SELECT
    -- Silver: Bronze newer than the Silver watermark
    CASE WHEN EXISTS (SELECT 1 FROM dbo.bronze_materials b
                      WHERE b.event_ts <= SYSUTCDATETIME()
                        AND b.event_ts > COALESCE((SELECT last_event_ts FROM wm WHERE pipeline_key = 'silver_materials'),
                                                  CAST('2026-01-01' AS datetime2(6)))) THEN 1 ELSE 0 END AS s_materials,
    CASE WHEN EXISTS (SELECT 1 FROM dbo.bronze_products b
                      WHERE b.event_ts <= SYSUTCDATETIME()
                        AND b.event_ts > COALESCE((SELECT last_event_ts FROM wm WHERE pipeline_key = 'silver_products'),
                                                  CAST('2026-01-01' AS datetime2(6)))) THEN 1 ELSE 0 END AS s_products,
    -- Generic Gold: Silver newer than this entity's own Gold watermark (key = layer::entity)
    CASE WHEN EXISTS (SELECT 1 FROM dbo.silver_materials s
                      WHERE s.event_ts > COALESCE((SELECT last_event_ts FROM wm WHERE pipeline_key = 'gold::materials'),
                                                  CAST('1900-01-01' AS datetime2(6)))) THEN 1 ELSE 0 END AS g_materials,
    CASE WHEN EXISTS (SELECT 1 FROM dbo.silver_products s
                      WHERE s.event_ts > COALESCE((SELECT last_event_ts FROM wm WHERE pipeline_key = 'gold::products'),
                                                  CAST('1900-01-01' AS datetime2(6)))) THEN 1 ELSE 0 END AS g_products,
    -- Feed: new material events past the feed watermark, or a delivery that failed and must be retried
    CASE WHEN EXISTS (SELECT 1 FROM dbo.silver_materials s
                      WHERE s.event_ts > COALESCE((SELECT last_event_ts FROM wm WHERE pipeline_key = 'feed'),
                                                  CAST('1900-01-01' AS datetime2(6))))
           OR EXISTS (SELECT 1 FROM dbo.feed_pending p WHERE p.reasons LIKE '%UPLOAD_FAILED%' AND p.resolved_at IS NULL)
         THEN 1 ELSE 0 END AS f_state,
    CASE WHEN DATEPART(hour, SYSUTCDATETIME()) = 3 THEN 1 ELSE 0 END AS daily_pass
)
SELECT
  s_materials | s_products | daily_pass                                           AS silver_due,
  g_materials | g_products | s_materials | s_products | daily_pass                 AS generic_gold_due,
  g_materials | s_materials | daily_pass                                           AS assembly_due,
  f_state | g_materials | s_materials | daily_pass                                 AS data_product_due
FROM f;
