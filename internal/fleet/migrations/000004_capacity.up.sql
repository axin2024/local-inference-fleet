CREATE TABLE capacity_pools (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    name VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (tenant,name),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;

ALTER TABLE inference_requests ADD COLUMN usage_source VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin;
ALTER TABLE instances ADD COLUMN ready_at DATETIME(6);

CREATE TABLE capacity_pool_versions (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    pack CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    specification JSON NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,pool,revision),
    FOREIGN KEY (tenant,pool) REFERENCES capacity_pools(tenant,name),
    FOREIGN KEY (tenant,pack) REFERENCES packs(tenant,digest)
) ENGINE=InnoDB;

CREATE TABLE capacity_profiles (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pack CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    engine VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    device VARCHAR(160) NOT NULL,
    source ENUM('measured','estimated') NOT NULL,
    report JSON NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,id),
    KEY capacity_profile_lookup (tenant,pack,engine,created_at),
    FOREIGN KEY (tenant,pack) REFERENCES packs(tenant,digest)
) ENGINE=InnoDB;

CREATE TABLE service_classes (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    name VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (tenant,name),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;

CREATE TABLE service_class_versions (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service_class VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    specification JSON NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,service_class,revision),
    FOREIGN KEY (tenant,service_class) REFERENCES service_classes(tenant,name)
) ENGINE=InnoDB;

CREATE TABLE substitution_evaluations (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    primary_pack CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    alternate_pack CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    report JSON NOT NULL,
    approved_by VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    approved_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    revoked_at DATETIME(6),
    PRIMARY KEY (tenant,id),
    FOREIGN KEY (tenant,primary_pack) REFERENCES packs(tenant,digest),
    FOREIGN KEY (tenant,alternate_pack) REFERENCES packs(tenant,digest)
) ENGINE=InnoDB;

CREATE TABLE scheduler_groups (
    id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    dispatch_limit INT UNSIGNED NOT NULL,
    window_started DATETIME(6),
    window_sequence BIGINT UNSIGNED NOT NULL DEFAULT 0
) ENGINE=InnoDB;

CREATE TABLE scheduler_members (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    group_id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    weight INT UNSIGNED NOT NULL,
    KEY scheduler_group_members (group_id,tenant),
    FOREIGN KEY (tenant) REFERENCES tenants(id),
    FOREIGN KEY (group_id) REFERENCES scheduler_groups(id)
) ENGINE=InnoDB;

CREATE TABLE scheduler_windows (
    group_id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    sequence BIGINT UNSIGNED NOT NULL,
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    admitted INT UNSIGNED NOT NULL DEFAULT 0,
    weight INT UNSIGNED NOT NULL,
    PRIMARY KEY (group_id,sequence,tenant),
    FOREIGN KEY (group_id) REFERENCES scheduler_groups(id)
) ENGINE=InnoDB;

CREATE TABLE inference_reservations (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_key VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    input_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service_class VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    class_revision BIGINT UNSIGNED NOT NULL,
    pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pool_revision BIGINT UNSIGNED NOT NULL,
    model VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    task VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    input_tokens INT UNSIGNED NOT NULL,
    output_tokens INT UNSIGNED NOT NULL,
    state ENUM('reserved','queued','running','released','cancelled','expired','rejected') NOT NULL,
    queue_reason VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    alternatives JSON NOT NULL,
    actual_pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin,
    actual_revision BIGINT UNSIGNED,
    evaluation CHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    request_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    switch_after DATETIME(6) NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    released_at DATETIME(6),
    PRIMARY KEY (tenant,id),
    UNIQUE KEY reservation_idempotency (tenant,actor,request_key),
    UNIQUE KEY reservation_request (tenant,request_id),
    KEY reservation_budget (tenant,service_class,state,expires_at),
    KEY reservation_expiry (state,expires_at,tenant),
    KEY reservation_pool (tenant,pool,state,created_at),
    FOREIGN KEY (tenant,service_class,class_revision) REFERENCES service_class_versions(tenant,service_class,revision),
    FOREIGN KEY (tenant,pool,pool_revision) REFERENCES capacity_pool_versions(tenant,pool,revision),
    FOREIGN KEY (tenant,actual_pool,actual_revision) REFERENCES capacity_pool_versions(tenant,pool,revision),
    FOREIGN KEY (tenant,evaluation) REFERENCES substitution_evaluations(tenant,id),
    FOREIGN KEY (tenant,request_id) REFERENCES inference_requests(tenant,id)
) ENGINE=InnoDB;

CREATE TABLE capacity_usage (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    reservation CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actual_pack CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    tariff_revision BIGINT UNSIGNED NOT NULL,
    input_rate BIGINT UNSIGNED NOT NULL,
    output_rate BIGINT UNSIGNED NOT NULL,
    prompt_tokens INT UNSIGNED,
    generated_tokens INT UNSIGNED,
    usage_source VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    charge_micros BIGINT UNSIGNED,
    settled_at DATETIME(6),
    PRIMARY KEY (tenant,reservation),
    FOREIGN KEY (tenant,reservation) REFERENCES inference_reservations(tenant,id),
    FOREIGN KEY (tenant,actual_pack) REFERENCES packs(tenant,digest)
) ENGINE=InnoDB;

CREATE TABLE scaling_state (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    last_window DATETIME(6),
    next_change DATETIME(6),
    overload_windows INT UNSIGNED NOT NULL DEFAULT 0,
    idle_windows INT UNSIGNED NOT NULL DEFAULT 0,
    sequence BIGINT UNSIGNED NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant,pool),
    FOREIGN KEY (tenant,pool) REFERENCES capacity_pools(tenant,name)
) ENGINE=InnoDB;

CREATE TABLE scaling_actions (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    sequence BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    instance CHAR(32) CHARACTER SET ascii COLLATE ascii_bin,
    action ENUM('expand','drain','backoff') NOT NULL,
    reason VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    snapshot JSON NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,pool,sequence),
    FOREIGN KEY (tenant,pool,revision) REFERENCES capacity_pool_versions(tenant,pool,revision),
    FOREIGN KEY (tenant,instance) REFERENCES instances(tenant,id)
) ENGINE=InnoDB;

CREATE TABLE scaling_windows (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    window_start DATETIME(6) NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    ready_replicas INT UNSIGNED NOT NULL,
    warming_replicas INT UNSIGNED NOT NULL,
    pending INT UNSIGNED NOT NULL,
    active INT UNSIGNED NOT NULL,
    target_ttft_ms INT UNSIGNED,
    observed_ttft_ms INT UNSIGNED,
    PRIMARY KEY (tenant,pool,window_start),
    FOREIGN KEY (tenant,pool,revision) REFERENCES capacity_pool_versions(tenant,pool,revision)
) ENGINE=InnoDB;

CREATE TABLE pool_instances (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    instance CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    pool VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    revision BIGINT UNSIGNED NOT NULL,
    PRIMARY KEY (tenant,instance),
    KEY pool_instance_list (tenant,pool,instance),
    FOREIGN KEY (tenant,pool,revision) REFERENCES capacity_pool_versions(tenant,pool,revision),
    FOREIGN KEY (tenant,instance) REFERENCES instances(tenant,id)
) ENGINE=InnoDB;
