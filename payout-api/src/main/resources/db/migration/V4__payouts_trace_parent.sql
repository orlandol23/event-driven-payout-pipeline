-- The trace a payout belongs to, so it survives the hop through this table.
--
-- A Kafka record carries its trace in a header. A payout picked up by the claim
-- scan has no record: its event was lost, or it is a retry coming due half an
-- hour later. Without this column each of those would start a trace of its own
-- and the request that caused it could only be found by searching logs.
--
-- 55 characters is the exact length of a version 00 W3C traceparent. NULL when
-- the request was not sampled, and on every row written before this migration.
-- Adding a nullable column with no default rewrites nothing.
ALTER TABLE payouts
    ADD COLUMN trace_parent varchar(55);

COMMENT ON COLUMN payouts.trace_parent IS
    'W3C traceparent of the request that created this payout. NULL when it was not sampled';
