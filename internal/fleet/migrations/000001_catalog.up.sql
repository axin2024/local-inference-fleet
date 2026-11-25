CREATE TABLE tenants (
    id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    max_active INT UNSIGNED NOT NULL DEFAULT 8,
    max_queued INT UNSIGNED NOT NULL DEFAULT 64,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
) ENGINE=InnoDB;

CREATE TABLE credentials (
    digest BINARY(32) PRIMARY KEY,
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    role ENUM('admin','operator','application','node') NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    revoked_at DATETIME(6),
    KEY credential_owner (tenant,actor),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;

CREATE TABLE nodes (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    epoch BIGINT UNSIGNED NOT NULL,
    retired BOOLEAN NOT NULL DEFAULT FALSE,
    endpoint VARCHAR(512) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    engine VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    device VARCHAR(160) NOT NULL,
    cuda BOOLEAN NOT NULL DEFAULT FALSE,
    ram_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    vram_bytes BIGINT UNSIGNED NOT NULL DEFAULT 0,
    disk_free BIGINT UNSIGNED NOT NULL DEFAULT 0,
    device_usage_ppm INT UNSIGNED,
    agent_session CHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    last_heartbeat DATETIME(6),
    PRIMARY KEY (tenant,id),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;

CREATE TABLE packs (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    model VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    version VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    license VARCHAR(80) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    manifest JSON NOT NULL,
    accepted_by VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,digest),
    UNIQUE KEY model_version (tenant,model,version),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;

CREATE TABLE instances (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    node VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    node_epoch BIGINT UNSIGNED NOT NULL,
    pack CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    state ENUM('pending','fetching','loading','ready','failed','draining','evicting','evicted') NOT NULL,
    execution ENUM('cpu','cuda') NOT NULL,
    base_ram BIGINT UNSIGNED NOT NULL,
    base_vram BIGINT UNSIGNED NOT NULL,
    max_context INT UNSIGNED NOT NULL,
    kv_per_token BIGINT UNSIGNED NOT NULL,
    slots INT UNSIGNED NOT NULL,
    used_slots INT UNSIGNED NOT NULL DEFAULT 0,
    active_kv BIGINT UNSIGNED NOT NULL DEFAULT 0,
    engine_ref VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin,
    probe_ms INT UNSIGNED,
    bytes_reused BIGINT UNSIGNED NOT NULL DEFAULT 0,
    bytes_fetched BIGINT UNSIGNED NOT NULL DEFAULT 0,
    failure VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,id),
    KEY instance_node (tenant,node,node_epoch,state,created_at),
    KEY instance_pack (tenant,pack,state),
    FOREIGN KEY (tenant,node) REFERENCES nodes(tenant,id),
    FOREIGN KEY (tenant,pack) REFERENCES packs(tenant,digest)
) ENGINE=InnoDB;

CREATE TABLE routes (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    model VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (tenant,model),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;

CREATE TABLE route_versions (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    model VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    weights JSON NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    rollback_of BIGINT UNSIGNED,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,model,revision),
    FOREIGN KEY (tenant,model) REFERENCES routes(tenant,model)
) ENGINE=InnoDB;

CREATE TABLE audit (
    sequence BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    action VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    object_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    detail JSON NOT NULL,
    happened_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    KEY audit_tenant (tenant,sequence),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;
