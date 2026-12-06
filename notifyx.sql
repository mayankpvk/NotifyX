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
WHERE user_id = 201;

-- --------------------------------------------------
-- STATUS Index
CREATE INDEX idx_notifications_status
ON notifications(status);

-- --------------------------------------------------
-- USER ID & STATUS Index
CREATE INDEX idx_notifications_user_status
ON notifications(user_id, status);

-----------------------------------------------------
EXPLAIN ANALYZE
SELECT *
FROM notifications
WHERE user_id = 101
AND status = 'PENDING';
-----------------------------------------------------
CREATE INDEX idx_pending_notifications
ON notifications(created_at)
WHERE status = 'PENDING';
-----------------------------------------------------
SELECT indexname, indexdef
FROM pg_indexes
WHERE tablename = 'notifications';
-----------------------------------------------------
CREATE INDEX idx_notifications_user_covering
ON notifications(user_id)
INCLUDE (status, channel);
-----------------------------------------------------
EXPLAIN ANALYZE
SELECT user_id, status, channel
FROM notifications
WHERE user_id = 101;
-----------------------------------------------------
-- Size of Index
SELECT
    indexrelname,
    pg_size_pretty(
        pg_relation_size(indexrelid)
    ) AS index_size
FROM pg_stat_user_indexes;
------------------------------------------------------
VACUUM ANALYZE notifications;
WHERE relname = 'notifications';

------------------------------------------------------
-- Constraints
ALTER TABLE notifications
ADD CONSTRAINT check_valid_channel
CHECK (channel IN ('email', 'sms', 'push'));

ALTER TABLE notifications
ADD CONSTRAINT check_valid_status
CHECK (status IN ('PENDING', 'SENT', 'FAILED'));

ALTER TABLE notifications
ADD CONSTRAINT check_valid_user_id
CHECK (user_id > 0);

-------------------------------------------------------
-- Constraint testing
UPDATE notifications
SET channel = 'whatsapp'
WHERE id = (SELECT id FROM notifications LIMIT 1);

-------------------------------------------------------
-- User Table
CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    phone VARCHAR(15),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
-------------------------------------------------------
-- Insert Users
INSERT INTO users (name, email, phone)
VALUES
('Alice', 'alice@example.com', '9876543210'),
('Bob', 'bob@example.com', '9876543211'),
('Charlie', 'charlie@example.com', '9876543212');

SELECT * FROM users;

-------------------------------------------------------
-- Add foreign key to notification table
ALTER TABLE notifications
ADD CONSTRAINT fk_notifications_user
FOREIGN KEY (user_id)
REFERENCES users(id);

-------------------------------------------------------
-- Using join idk why
SELECT
    n.id,
    n.channel,
    n.recipient,
    n.message,
    n.status,
    n.created_at
FROM notifications n
WHERE n.user_id = 1
ORDER BY n.created_at DESC;
-------------------------------------------------------
-- Row Locking
BEGIN;

SELECT *
FROM notifications
WHERE user_id = 1
LIMIT 1
FOR UPDATE;

COMMIT;
--------------------------------------------------------
-- Idempotency key
ALTER TABLE notifications
ADD COLUMN idempotency_key VARCHAR(255);

CREATE UNIQUE INDEX idx_notifications_idempotency_key
ON notifications(idempotency_key)
WHERE idempotency_key IS NOT NULL

SELECT column_name, data_type
FROM information_schema.columns
WHERE table_name = 'notifications'
AND column_name = 'idempotency_key';

SELECT
    id,
    idempotency_key,
    message
FROM notifications;

SELECT id, idempotency_key, recipient, message
FROM notifications
WHERE idempotency_key = 'notifyx-concur-001';