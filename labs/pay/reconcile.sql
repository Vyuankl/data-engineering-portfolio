CREATE MATERIALIZED VIEW payments AS
SELECT order_id, seq, method, (amount*100)::bigint AS amount FROM raw_payments;
CREATE MATERIALIZED VIEW items AS
SELECT order_id, line, (price*100)::bigint AS price, (freight*100)::bigint AS freight FROM raw_items;

CREATE MATERIALIZED VIEW recon AS
WITH paid_by_order AS (
    SELECT order_id, sum(amount) paid, count(*) parts FROM payments GROUP BY order_id
), due_by_order AS (
    SELECT order_id, sum(price+freight) due, count(*) lines FROM items GROUP BY order_id
)
SELECT order_id, status, parts, lines, paid, due, paid-due AS delta,
       CASE WHEN status IS NULL THEN 'no_header' WHEN paid IS NULL THEN 'items_only'
            WHEN due IS NULL THEN 'payments_only' WHEN paid<>due THEN 'amount_gap'
            ELSE 'matched' END AS issue
FROM paid_by_order FULL JOIN due_by_order USING (order_id) LEFT JOIN orders USING (order_id);
CREATE UNIQUE INDEX one_recon ON recon(order_id);
CREATE TABLE work AS
SELECT row_number() OVER (ORDER BY order_id COLLATE "C",seq) AS pos,
       order_id||':'||seq AS wallet, amount FROM payments WHERE amount>0;
ALTER TABLE work ADD PRIMARY KEY(pos);
ANALYZE work;

INSERT INTO settlements VALUES ('a',500,'2026-01-01'),('b',300,'2026-01-02'),
                               ('c',500,'2026-01-01'),('d',200,'2026-01-01');
INSERT INTO bank VALUES ('a',500,'2026-01-01'),('b',300,'2026-01-03'),
                        ('d',201,'2026-01-01'),('e',500,'2026-01-02');
