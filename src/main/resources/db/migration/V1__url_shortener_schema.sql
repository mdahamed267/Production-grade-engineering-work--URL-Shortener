-- URL shortener core schema

CREATE TABLE api_clients (
    id          BIGSERIAL PRIMARY KEY,
    api_key     VARCHAR(64)  NOT NULL,
    name        VARCHAR(255) NOT NULL,
    created_at  TIMESTAMP    NOT NULL DEFAULT now(),
    CONSTRAINT uq_api_clients_api_key UNIQUE (api_key)
);

-- short_code is nullable at the schema level even though every row has one
-- in practice: it is assigned via a second UPDATE statement, once the
-- BIGSERIAL id is known, so the auto-generated code can be a Base62
-- encoding of that id (see ShortUrlService). The brief transient nullable
-- window is confined to a single request's transaction. NULLs never
-- conflict with the uq_short_urls_short_code unique constraint (standard
-- SQL NULL semantics), so this is safe under concurrency.
CREATE TABLE short_urls (
    id              BIGSERIAL PRIMARY KEY,
    short_code      VARCHAR(64),
    original_url    TEXT         NOT NULL,
    custom_alias    BOOLEAN      NOT NULL DEFAULT FALSE,
    owner_api_key   VARCHAR(64),
    active          BOOLEAN      NOT NULL DEFAULT TRUE,
    click_count     BIGINT       NOT NULL DEFAULT 0,
    expires_at      TIMESTAMP,
    created_at      TIMESTAMP    NOT NULL DEFAULT now(),
    updated_at      TIMESTAMP    NOT NULL DEFAULT now(),
    CONSTRAINT uq_short_urls_short_code UNIQUE (short_code)
);

CREATE INDEX idx_short_urls_owner ON short_urls (owner_api_key);

CREATE TABLE click_events (
    id              BIGSERIAL PRIMARY KEY,
    short_url_id    BIGINT       NOT NULL REFERENCES short_urls (id),
    clicked_at      TIMESTAMP    NOT NULL DEFAULT now(),
    referrer        VARCHAR(512),
    user_agent      VARCHAR(512),
    ip_hash         VARCHAR(128)
);

CREATE INDEX idx_click_events_short_url_id ON click_events (short_url_id);
CREATE INDEX idx_click_events_clicked_at ON click_events (clicked_at);

CREATE TABLE idempotency_records (
    id                  BIGSERIAL PRIMARY KEY,
    idempotency_key     VARCHAR(255) NOT NULL,
    request_hash        VARCHAR(128) NOT NULL,
    response_body       TEXT,
    response_status     INT,
    created_at          TIMESTAMP    NOT NULL DEFAULT now(),
    CONSTRAINT uq_idempotency_key UNIQUE (idempotency_key)
);
