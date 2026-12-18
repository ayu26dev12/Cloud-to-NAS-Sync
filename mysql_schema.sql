CREATE DATABASE IF NOT EXISTS r2_nas_sync CHARACTER SET utf8mb4;
USE r2_nas_sync;

CREATE TABLE IF NOT EXISTS sync_files (
    id                BIGINT UNSIGNED  NOT NULL AUTO_INCREMENT PRIMARY KEY,
    
    -- The exact path sent by RabbitMQ (e.g. 'hotdata/video.mp4')
    file_key          VARCHAR(500)     NOT NULL,
    
    total_size        BIGINT UNSIGNED  NOT NULL DEFAULT 0,
    downloaded_bytes  BIGINT UNSIGNED  NOT NULL DEFAULT 0,
    
    status            ENUM('PENDING', 'DOWNLOADING', 'COMPLETED', 'FAILED') NOT NULL DEFAULT 'PENDING',
                      
    attempt_count     INT UNSIGNED     NOT NULL DEFAULT 0,
    error_msg         TEXT             DEFAULT NULL,
    
    first_seen_at     DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at        DATETIME         NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,

    -- Physically prevents 2 workers from duplicating the exact same file job
    UNIQUE KEY uq_file_key (file_key),
    INDEX idx_status (status)
);
