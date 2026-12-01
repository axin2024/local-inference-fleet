CREATE TABLE classification_samples (
    tenant VARCHAR(63) NOT NULL,
    job CHAR(32) NOT NULL,
    line_number INT UNSIGNED NOT NULL,
    expected VARCHAR(96) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    PRIMARY KEY (tenant,job,line_number),
    FOREIGN KEY (tenant,job,line_number) REFERENCES classification_rows(tenant,job,line_number)
) ENGINE=InnoDB DEFAULT CHARSET=ascii COLLATE=ascii_bin;
