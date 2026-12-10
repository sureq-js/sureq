-- sureq:additive
-- sureq:no-transaction
CREATE TABLE IF NOT EXISTS nt_a (id int);
CREATE INDEX CONCURRENTLY IF NOT EXISTS nt_a_idx ON nt_a (id);
