CREATE TABLE classification_jobs (
    tenant VARCHAR(63) NOT NULL,
    id CHAR(32) NOT NULL,
    app VARCHAR(63) NOT NULL,
    key_id CHAR(32) NOT NULL,
    request_key VARCHAR(96) NOT NULL,
    input_digest CHAR(64) NOT NULL,
    pool VARCHAR(63) NOT NULL,
    pool_revision BIGINT UNSIGNED NOT NULL,
    labels JSON NOT NULL,
    max_output_tokens INT UNSIGNED NOT NULL,
    preview JSON NOT NULL,
    state ENUM('queued','paused','complete') NOT NULL DEFAULT 'queued',
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,id),
    UNIQUE KEY submit_once (tenant,app,request_key),
    FOREIGN KEY (tenant,app,key_id) REFERENCES fleet_app_keys(tenant,app,id),
    FOREIGN KEY (tenant,pool,pool_revision) REFERENCES capacity_pool_versions(tenant,pool,revision)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;

CREATE TABLE classification_rows (
    tenant VARCHAR(63) NOT NULL,
    job CHAR(32) NOT NULL,
    line_number INT UNSIGNED NOT NULL,
    row_key VARCHAR(96) NOT NULL,
    input_text MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    reference_label VARCHAR(96) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin,
    state ENUM('pending','running','succeeded','failed') NOT NULL DEFAULT 'pending',
    attempt INT UNSIGNED NOT NULL DEFAULT 0,
    lease_until DATETIME(6),
    result JSON,
    first_error VARCHAR(128),
    PRIMARY KEY (tenant,job,line_number),
    UNIQUE KEY row_identity (tenant,job,row_key),
    KEY next_row (tenant,job,state,line_number),
    FOREIGN KEY (tenant,job) REFERENCES classification_jobs(tenant,id)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;
