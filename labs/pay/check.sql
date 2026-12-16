\set ON_ERROR_STOP on
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM recon WHERE issue = 'matched') OR
       (SELECT count(*) FROM recon) <> (SELECT count(*) FROM (SELECT order_id FROM payments UNION SELECT order_id FROM items) keys) OR
       (SELECT sum(paid) FROM recon) <> (SELECT sum(amount) FROM payments) OR
       (SELECT sum(due) FROM recon) <> (SELECT sum(price + freight) FROM items) THEN
        RAISE EXCEPTION 'order-level totals do not conserve the input';
    END IF;
    IF EXISTS (SELECT FROM journal GROUP BY event_id HAVING count(*) <> 2 OR sum(delta) <> 0) OR
       EXISTS (SELECT FROM transfers t LEFT JOIN journal j ON t.id=j.event_id AND j.account='merchant'
               WHERE j.delta IS DISTINCT FROM CASE WHEN t.kind='capture' THEN t.amount ELSE -t.amount END) OR
       EXISTS (
           SELECT FROM wallets w LEFT JOIN (
               SELECT t.wallet, sum(j.delta) AS net FROM transfers t
               JOIN journal j ON t.id=j.event_id WHERE j.account='merchant' GROUP BY t.wallet
           ) balances ON balances.wallet=w.id
           WHERE w.refunded>w.captured OR w.captured-w.refunded IS DISTINCT FROM balances.net
       ) THEN
        RAISE EXCEPTION 'invalid journal';
    END IF;
    IF (SELECT count(*) FROM transfers WHERE wallet='race') <> 3 OR
       (SELECT refunded FROM wallets WHERE id='race') IS DISTINCT FROM 9000 OR
       (SELECT count(*) FROM wallets) <> 1 + (SELECT count(*) FROM payments WHERE amount > 0) OR
       EXISTS (SELECT FROM payments p LEFT JOIN wallets w ON w.id=p.order_id||':'||p.seq
               WHERE p.amount>0 AND w.captured IS DISTINCT FROM p.amount) THEN
        RAISE EXCEPTION 'restart or concurrent refunds violated invariant';
    END IF;
    IF (SELECT array_agg(state ORDER BY name) FROM bank_status(date '2026-01-02')) IS DISTINCT FROM
       ARRAY['matched','pending','overdue','amount_gap','bank_only'] OR
       (SELECT state FROM bank_status(date '2026-01-03') WHERE name='b') IS DISTINCT FROM 'matched' THEN
        RAISE EXCEPTION 'wrong as-of matching';
    END IF;
END $$;
