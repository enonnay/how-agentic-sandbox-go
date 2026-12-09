PRAGMA foreign_keys = ON;
BEGIN IMMEDIATE;
CREATE TABLE statuses (
    id INTEGER PRIMARY KEY,
    code TEXT NOT NULL UNIQUE CHECK (code <> '')
);
INSERT INTO statuses(code)
SELECT DISTINCT replace(lower(trim(status_text, ' ')), '-', '_')
FROM tasks ORDER BY 1;
CREATE TABLE tasks_v2 (
    id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    status_id INTEGER NOT NULL REFERENCES statuses(id),
    created_at TEXT NOT NULL
);
INSERT INTO tasks_v2(id, title, status_id, created_at)
SELECT tasks.id, title, statuses.id, created_at
FROM tasks JOIN statuses
ON statuses.code = replace(lower(trim(tasks.status_text, ' ')), '-', '_');
DROP TABLE tasks;
ALTER TABLE tasks_v2 RENAME TO tasks;
PRAGMA user_version = 2;
COMMIT;
