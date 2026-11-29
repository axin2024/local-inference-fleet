ALTER TABLE inference_reservations
    ADD COLUMN retry_of CHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    ADD KEY reservation_ledger (tenant,created_at,id),
    ADD FOREIGN KEY (tenant,retry_of) REFERENCES inference_reservations(tenant,id);
