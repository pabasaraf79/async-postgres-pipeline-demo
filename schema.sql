DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS jobs;

-- Deliberately created WITHOUT secondary indexes so the benchmark can show
-- the before/after effect of indexing.
CREATE TABLE events (
    id         BIGINT PRIMARY KEY,
    source_id  INT          NOT NULL,
    ts         TIMESTAMPTZ  NOT NULL,
    score      DOUBLE PRECISION NOT NULL,
    payload    JSONB        NOT NULL
);

CREATE TABLE jobs (
    id         BIGSERIAL PRIMARY KEY,
    status     TEXT NOT NULL DEFAULT 'pending',  -- pending | running | done
    payload    JSONB NOT NULL,
    locked_at  TIMESTAMPTZ,
    done_at    TIMESTAMPTZ
);
