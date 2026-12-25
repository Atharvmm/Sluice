-- SL-N4. One committed ledger entry covers exactly 100 mutations.
BEGIN;
INSERT INTO benchmark_ledger DEFAULT VALUES RETURNING id AS batch \gset
INSERT INTO orders SELECT :batch*100+i,'new' FROM generate_series(1,40) i;
UPDATE orders SET value='changed' WHERE id BETWEEN :batch*100+1 AND :batch*100+30;
DELETE FROM orders WHERE id BETWEEN :batch*100+1 AND :batch*100+30;
COMMIT;
