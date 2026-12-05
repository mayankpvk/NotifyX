-- Create table

CREATE TABLE notifications (
    id UUID PRIMARY KEY,
    user_id INTEGER NOT NULL,
    channel VARCHAR(20) NOT NULL,
    recipient VARCHAR(255) NOT NULL,
    message TEXT NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- --------------------------------------------------
-- Get All Notif
SELECT * FROM notifications ORDER BY created_at;

-- --------------------------------------------------
-- USER_ID Index
CREATE INDEX idx_notifications_user_id
ON notifications(user_id);

-- --------------------------------------------------
-- Check Seq/Index Scan
EXPLAIN ANALYZE
SELECT *
FROM notifications
WHERE user_id = 101;

-- --------------------------------------------------
-- STATUS Index
CREATE INDEX idx_notifications_status
ON notifications(status);

-- --------------------------------------------------