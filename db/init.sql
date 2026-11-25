-- 스키마 정의. 시간은 모두 UTC로 저장한다.
SET NAMES utf8mb4;

CREATE TABLE IF NOT EXISTS candle_1m (
    code         VARCHAR(20)    NOT NULL,
    bucket_start DATETIME       NOT NULL COMMENT 'UTC, 분 단위',
    open         DECIMAL(20,8)  NOT NULL,
    high         DECIMAL(20,8)  NOT NULL,
    low          DECIMAL(20,8)  NOT NULL,
    close        DECIMAL(20,8)  NOT NULL,
    volume       DECIMAL(28,8)  NOT NULL,
    trade_count  INT            NOT NULL,
    open_ts      BIGINT         NOT NULL COMMENT 'open을 정한 체결의 trade_timestamp(ms)',
    open_sid     BIGINT         NOT NULL COMMENT '동시각 동률 깨기용 sequential_id',
    close_ts     BIGINT         NOT NULL COMMENT 'close를 정한 체결의 trade_timestamp(ms)',
    close_sid    BIGINT         NOT NULL COMMENT '동시각 동률 깨기용 sequential_id',
    PRIMARY KEY (code, bucket_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS processor_offset (
    stream_name VARCHAR(50) PRIMARY KEY,
    last_id     VARCHAR(30) NOT NULL COMMENT '마지막으로 DB에 반영한 stream ID'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS api_client (
    id                 INT AUTO_INCREMENT PRIMARY KEY,
    name               VARCHAR(50) NOT NULL,
    api_key_hash       CHAR(128)   NOT NULL UNIQUE COMMENT 'SHA-512 hex. 원문은 저장하지 않는다',
    rate_limit_per_min INT         NOT NULL DEFAULT 60,
    active             TINYINT(1)  NOT NULL DEFAULT 1,
    created_at         DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
