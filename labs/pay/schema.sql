CREATE TABLE raw_payments (
    order_id text NOT NULL, seq integer CHECK (seq > 0), method text NOT NULL,
    installments integer, amount numeric NOT NULL CHECK (amount >= 0 AND amount = round(amount,2)),
    PRIMARY KEY (order_id,seq)
);
CREATE TABLE raw_items (
    order_id text NOT NULL, line integer, product text, seller text, ship_by timestamp,
    price numeric NOT NULL CHECK (price >= 0 AND price = round(price,2)),
    freight numeric NOT NULL CHECK (freight >= 0 AND freight = round(freight,2)),
    PRIMARY KEY (order_id,line)
);
CREATE TABLE orders (
    order_id text PRIMARY KEY, customer text, status text NOT NULL, purchased timestamp,
    approved timestamp, shipped timestamp, delivered timestamp, estimated timestamp
);
CREATE TABLE wallets (
    id text PRIMARY KEY, captured bigint NOT NULL CHECK (captured > 0),
    refunded bigint NOT NULL DEFAULT 0 CHECK (refunded BETWEEN 0 AND captured)
);
CREATE TABLE transfers (
    id text PRIMARY KEY, wallet text NOT NULL REFERENCES wallets,
    kind text NOT NULL CHECK (kind IN ('capture','refund')), amount bigint NOT NULL CHECK (amount > 0)
);
CREATE UNIQUE INDEX one_capture ON transfers (wallet) WHERE kind='capture';
CREATE TABLE journal (
    event_id text REFERENCES transfers, account text CHECK (account IN ('merchant','channel')),
    delta bigint NOT NULL CHECK (delta <> 0), PRIMARY KEY (event_id,account)
);
CREATE TABLE progress (job text PRIMARY KEY, cursor_id bigint NOT NULL);
INSERT INTO progress VALUES ('capture',0);

CREATE FUNCTION post_refund(request text, target text, cents bigint) RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM wallets WHERE id=target FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'missing capture'; END IF;
    INSERT INTO transfers VALUES (request,target,'refund',cents) ON CONFLICT (id) DO NOTHING;
    IF NOT FOUND THEN
        IF EXISTS (SELECT FROM transfers WHERE id=request AND wallet=target AND amount=cents AND kind='refund') THEN
            RETURN 'replay';
        END IF;
        RAISE EXCEPTION 'conflicting event' USING ERRCODE='P1001';
    END IF;
    UPDATE wallets SET refunded=refunded+cents WHERE id=target AND captured-refunded>=cents;
    IF NOT FOUND THEN RAISE EXCEPTION 'insufficient balance' USING ERRCODE='P1002'; END IF;
    INSERT INTO journal VALUES (request,'merchant',-cents),(request,'channel',cents);
    RETURN 'posted';
END $$;

CREATE TABLE settlements (name text PRIMARY KEY, amount bigint NOT NULL, due date NOT NULL);
CREATE TABLE bank (name text PRIMARY KEY, amount bigint NOT NULL, seen date NOT NULL);
CREATE FUNCTION bank_status(cutoff date) RETURNS TABLE(name text,state text) LANGUAGE sql AS $$
    SELECT coalesce(expected.name,actual.name), CASE
        WHEN expected.name IS NULL THEN 'bank_only'
        WHEN actual.name IS NULL AND cutoff<=expected.due THEN 'pending'
        WHEN actual.name IS NULL THEN 'overdue'
        WHEN expected.amount<>actual.amount THEN 'amount_gap'
        ELSE 'matched' END
    FROM settlements expected FULL JOIN (SELECT * FROM bank WHERE seen<=cutoff) actual USING (name)
$$;
