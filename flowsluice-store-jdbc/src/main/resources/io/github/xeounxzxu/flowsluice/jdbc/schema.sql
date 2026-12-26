CREATE TABLE IF NOT EXISTS ${table} (
    consumer_group VARCHAR(255)  NOT NULL,
    destination    VARCHAR(255)  NOT NULL,
    desired_state  VARCHAR(16)   NOT NULL,
    version        BIGINT        NOT NULL,
    updated_at     TIMESTAMP     NOT NULL,
    updated_by     VARCHAR(255),
    reason         VARCHAR(1024),
    PRIMARY KEY (consumer_group, destination)
)
