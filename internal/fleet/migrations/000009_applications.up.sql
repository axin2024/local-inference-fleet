CREATE TABLE fleet_applications (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    app VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    actor VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    owner VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    service_class VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    allowed_models JSON NOT NULL,
    requests_per_minute INT UNSIGNED NOT NULL,
    monthly_tokens BIGINT UNSIGNED NOT NULL,
    revision BIGINT UNSIGNED NOT NULL DEFAULT 1,
    PRIMARY KEY (tenant,app),
    UNIQUE KEY application_actor (tenant,actor),
    KEY application_owner (tenant,owner,app),
    FOREIGN KEY (tenant,service_class) REFERENCES service_classes(tenant,name)
) ENGINE=InnoDB;

CREATE TABLE fleet_app_keys (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    app VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    digest BINARY(32) NOT NULL,
    tail CHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    revoked_at DATETIME(6),
    last_used_at DATETIME(6),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (tenant,app,id),
    UNIQUE KEY application_key_digest (digest),
    FOREIGN KEY (tenant,app) REFERENCES fleet_applications(tenant,app)
) ENGINE=InnoDB;

CREATE TABLE fleet_app_requests (
    tenant VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    app VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    request_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    key_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    period DATE NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    reserved_tokens INT UNSIGNED NOT NULL,
    charged_tokens BIGINT UNSIGNED NOT NULL DEFAULT 0,
    admitted BOOLEAN NOT NULL,
    settled_at DATETIME(6),
    PRIMARY KEY (tenant,request_id),
    KEY application_requests (tenant,app,created_at,request_id),
    KEY application_cycle (tenant,app,period,key_id),
    FOREIGN KEY (tenant,app,key_id) REFERENCES fleet_app_keys(tenant,app,id),
    FOREIGN KEY (tenant,request_id) REFERENCES inference_requests(tenant,id)
) ENGINE=InnoDB;
