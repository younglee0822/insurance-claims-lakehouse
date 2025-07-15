-- Optional Postgres source mirroring claim payments extract
CREATE TABLE IF NOT EXISTS claim_payments (
    payment_id     TEXT PRIMARY KEY,
    claim_id       TEXT NOT NULL,
    payment_date   DATE NOT NULL,
    paid_amount    NUMERIC(12,2) NOT NULL,
    payment_method TEXT
);
