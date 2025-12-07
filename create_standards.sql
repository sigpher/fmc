CREATE TABLE IF NOT EXISTS standards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    standard_number TEXT NOT NULL UNIQUE,
    chinese_name TEXT NOT NULL,
    english_name TEXT,
    publish_date TEXT,
    implementation_date TEXT,
    download_link TEXT,
    category TEXT DEFAULT '食品标准',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)