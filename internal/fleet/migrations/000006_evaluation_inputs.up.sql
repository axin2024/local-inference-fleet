ALTER TABLE inference_requests
    ADD COLUMN evaluation_input_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL;
