CREATE TABLE model_imports (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    model VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    version VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    license VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    imported_by VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    lock_connection BIGINT UNSIGNED NOT NULL,
    reused_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    fetched_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    remaining_bytes BIGINT UNSIGNED NOT NULL,
    failed BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,digest),
    KEY import_order (tenant,updated_at,digest),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;
