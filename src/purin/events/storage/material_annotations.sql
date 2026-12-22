CREATE TABLE IF NOT EXISTS material_annotations (
    id TEXT PRIMARY KEY,
    material_id TEXT NOT NULL REFERENCES user_materials(id) ON DELETE CASCADE,
    material_version INTEGER NOT NULL,
    quote TEXT NOT NULL,
    text TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS material_annotations_by_material
    ON material_annotations(material_id, updated_at DESC, id);
