CREATE TABLE classification_pool_policy (
    tenant VARCHAR(63) NOT NULL,
    pool VARCHAR(63) NOT NULL,
    online_reserved INT UNSIGNED NOT NULL,
    batch_concurrency INT UNSIGNED NOT NULL,
    borrow_idle BOOLEAN NOT NULL,
    PRIMARY KEY (tenant,pool),
    FOREIGN KEY (tenant,pool) REFERENCES capacity_pools(tenant,name)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

CREATE TABLE classification_attempts (
    tenant VARCHAR(63) NOT NULL,
    job CHAR(32) NOT NULL,
    line_number INT UNSIGNED NOT NULL,
    attempt INT UNSIGNED NOT NULL,
    request_id CHAR(32),
    started_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    finished_at DATETIME(6),
    failure VARCHAR(128),
    PRIMARY KEY (tenant,job,line_number,attempt),
    UNIQUE KEY inference_receipt (tenant,request_id),
    FOREIGN KEY (tenant,job,line_number) REFERENCES classification_rows(tenant,job,line_number),
    FOREIGN KEY (tenant,request_id) REFERENCES inference_requests(tenant,id)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;
