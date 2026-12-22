CREATE TABLE IF NOT EXISTS material_files (
    id TEXT PRIMARY KEY,
    material_id TEXT NOT NULL REFERENCES user_materials(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    name TEXT NOT NULL,
    size INTEGER NOT NULL CHECK(size >= 0),
    sha256 TEXT NOT NULL,
    UNIQUE(material_id, position)
);
CREATE INDEX IF NOT EXISTS material_files_content ON material_files(sha256);
