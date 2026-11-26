CREATE TABLE inference_attempts (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    model_version VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    execution ENUM('cpu','cuda') NOT NULL,
    engine_ref VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin,
    PRIMARY KEY (tenant,request_id),
    FOREIGN KEY (tenant,request_id) REFERENCES inference_requests(tenant,id)
) ENGINE=InnoDB;

INSERT INTO inference_attempts (tenant,request_id,model_version,execution)
SELECT r.tenant,r.id,p.version,x.execution FROM inference_requests r
JOIN packs p ON (p.tenant,p.digest)=(r.tenant,r.pack)
JOIN instances x ON (x.tenant,x.id)=(r.tenant,r.instance);

CREATE INDEX audit_object ON audit (tenant,object_id,sequence);
CREATE INDEX request_time_page ON inference_requests (tenant,enqueued_at,id);

ALTER TABLE instances
    ADD COLUMN required_engine VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT '',
    ADD COLUMN disk_shortfall_bytes BIGINT UNSIGNED;

ALTER TABLE nodes ADD COLUMN disk_budget_bytes BIGINT UNSIGNED;
ALTER TABLE device_samples ADD COLUMN disk_budget_bytes BIGINT UNSIGNED;

ALTER TABLE route_versions
    ADD COLUMN request_key VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin,
    ADD COLUMN change_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
    ADD UNIQUE KEY route_request_key (tenant,model,actor,request_key);

CREATE TABLE deployment_batches (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_key VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    input_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    receipt JSON NOT NULL,
    PRIMARY KEY (tenant,id),
    UNIQUE KEY deployment_batch_key (tenant,actor,request_key),
    FOREIGN KEY (tenant) REFERENCES tenants(id)
) ENGINE=InnoDB;
