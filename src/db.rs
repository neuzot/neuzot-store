use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OptionalExtension, params};

use crate::model::{Space, StoreObject};

pub struct StoreDb {
    conn: Connection,
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn default_db_path() -> PathBuf {
    let state_dir = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/state")))
        .unwrap_or_else(std::env::temp_dir)
        .join("neuzot");
    let _ = fs::create_dir_all(&state_dir);
    state_dir.join("store.db")
}

fn guess_mime(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("md" | "markdown") => "text/markdown",
        Some("txt" | "log") => "text/plain",
        Some("rs") => "text/x-rust",
        Some("toml") => "application/toml",
        Some("json") => "application/json",
        Some("pdf") => "application/pdf",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        Some("mp4" | "mkv" | "webm") => "video/mp4",
        Some("mp3" | "flac" | "ogg") => "audio/mpeg",
        _ => "application/octet-stream",
    }
}

impl StoreDb {
    pub fn open_default() -> Result<Self, String> {
        let path = default_db_path();
        let conn = Connection::open(&path)
            .map_err(|e| format!("failed to open {}: {e}", path.display()))?;
        let db = Self { conn };
        db.init_schema()?;
        Ok(db)
    }

    #[cfg(test)]
    pub fn open_in_memory() -> Result<Self, String> {
        let conn = Connection::open_in_memory().map_err(|e| e.to_string())?;
        let db = Self { conn };
        db.init_schema()?;
        Ok(db)
    }

    fn init_schema(&self) -> Result<(), String> {
        self.conn
            .execute_batch(
                "PRAGMA foreign_keys = ON;
                 PRAGMA journal_mode = WAL;
                 PRAGMA synchronous = NORMAL;
                 CREATE TABLE IF NOT EXISTS meta (
                     key TEXT PRIMARY KEY,
                     value TEXT NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS spaces (
                     id INTEGER PRIMARY KEY,
                     name TEXT UNIQUE NOT NULL,
                     intent TEXT NOT NULL DEFAULT '',
                     created_at INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS flows (
                     id INTEGER PRIMARY KEY,
                     space_id INTEGER NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
                     name TEXT NOT NULL,
                     position INTEGER NOT NULL DEFAULT 0
                 );
                 CREATE TABLE IF NOT EXISTS objects (
                     id INTEGER PRIMARY KEY,
                     title TEXT NOT NULL,
                     backing_path TEXT UNIQUE NOT NULL,
                     mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
                     created_at INTEGER NOT NULL,
                     updated_at INTEGER NOT NULL,
                     last_used_at INTEGER NOT NULL
                 );
                 CREATE TABLE IF NOT EXISTS space_objects (
                     space_id INTEGER NOT NULL REFERENCES spaces(id) ON DELETE CASCADE,
                     object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
                     flow_id INTEGER REFERENCES flows(id) ON DELETE SET NULL,
                     pinned INTEGER NOT NULL DEFAULT 0,
                     PRIMARY KEY (space_id, object_id)
                 );
                 CREATE TABLE IF NOT EXISTS object_tags (
                     object_id INTEGER NOT NULL REFERENCES objects(id) ON DELETE CASCADE,
                     tag TEXT NOT NULL,
                     PRIMARY KEY (object_id, tag)
                 );
                 CREATE VIRTUAL TABLE IF NOT EXISTS objects_fts USING fts5(
                     title, backing_path, tags
                 );",
            )
            .map_err(|e| format!("schema init failed: {e}"))?;

        self.ensure_space("Inbox", "Default landing space for uncategorized objects")?;
        self.conn
            .execute(
                "INSERT OR IGNORE INTO meta (key, value) VALUES ('active_space', 'Inbox')",
                [],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn get_active_space(&self) -> Result<String, String> {
        self.conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'active_space'",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())
            .map(|v| v.unwrap_or_else(|| "Inbox".to_string()))
    }

    pub fn set_active_space(&self, name: &str) -> Result<String, String> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err("space name cannot be empty".to_string());
        }
        self.ensure_space(trimmed, "")?;
        self.conn
            .execute(
                "INSERT INTO meta (key, value) VALUES ('active_space', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![trimmed],
            )
            .map_err(|e| e.to_string())?;
        Ok(trimmed.to_string())
    }

    /// Remove objects whose `backing_path` no longer exists on disk (phantom object GC).
    pub fn gc_missing_objects(&self) -> Result<usize, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, backing_path FROM objects")
            .map_err(|e| e.to_string())?;
        let all: Vec<(i64, String)> = stmt
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;

        let mut removed = 0usize;
        for (id, path) in all {
            if !Path::new(&path).exists() {
                self.conn
                    .execute("DELETE FROM objects WHERE id = ?1", params![id])
                    .map_err(|e| e.to_string())?;
                self.conn
                    .execute("DELETE FROM objects_fts WHERE rowid = ?1", params![id])
                    .map_err(|e| e.to_string())?;
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub fn export_snapshot_json(&self) -> Result<String, String> {
        let spaces = self.list_spaces()?;
        let objects = self.list_objects(None, 100_000)?;
        let active_space = self.get_active_space()?;
        let payload = serde_json::json!({
            "version": 1,
            "exported_at": now_unix(),
            "active_space": active_space,
            "spaces": spaces,
            "objects": objects,
        });
        serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())
    }

    fn ensure_space(&self, name: &str, intent: &str) -> Result<i64, String> {
        let now = now_unix();
        self.conn
            .execute(
                "INSERT OR IGNORE INTO spaces (name, intent, created_at) VALUES (?1, ?2, ?3)",
                params![name, intent, now],
            )
            .map_err(|e| e.to_string())?;
        self.conn
            .query_row(
                "SELECT id FROM spaces WHERE name = ?1",
                params![name],
                |row| row.get(0),
            )
            .map_err(|e| e.to_string())
    }

    pub fn create_space(&self, name: &str, intent: &str) -> Result<Space, String> {
        let now = now_unix();
        self.conn
            .execute(
                "INSERT INTO spaces (name, intent, created_at) VALUES (?1, ?2, ?3)
                 ON CONFLICT(name) DO UPDATE SET intent = excluded.intent",
                params![name, intent, now],
            )
            .map_err(|e| e.to_string())?;
        self.conn
            .query_row(
                "SELECT id, name, intent, created_at FROM spaces WHERE name = ?1",
                params![name],
                |r| {
                    Ok(Space {
                        id: r.get(0)?,
                        name: r.get(1)?,
                        intent: r.get(2)?,
                        created_at: r.get(3)?,
                    })
                },
            )
            .map_err(|e| e.to_string())
    }

    pub fn list_spaces(&self) -> Result<Vec<Space>, String> {
        let mut stmt = self
            .conn
            .prepare("SELECT id, name, intent, created_at FROM spaces ORDER BY id ASC")
            .map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map([], |r| {
                Ok(Space {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    intent: r.get(2)?,
                    created_at: r.get(3)?,
                })
            })
            .map_err(|e| e.to_string())?;
        rows.collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())
    }

    pub fn upsert_object(
        &self,
        title: &str,
        backing_path: &str,
        mime_type: &str,
        tags: &[String],
        space_name: &str,
    ) -> Result<StoreObject, String> {
        let now = now_unix();
        let active;
        let space = if space_name.trim().is_empty() {
            active = self.get_active_space()?;
            active.as_str()
        } else {
            space_name.trim()
        };
        let space_id = self.ensure_space(space, "")?;

        let existing_id: Option<i64> = self
            .conn
            .query_row(
                "SELECT id FROM objects WHERE backing_path = ?1",
                params![backing_path],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| e.to_string())?;

        let obj_id = if let Some(id) = existing_id {
            self.conn
                .execute(
                    "UPDATE objects SET title = ?1, mime_type = ?2, updated_at = ?3 WHERE id = ?4",
                    params![title, mime_type, now, id],
                )
                .map_err(|e| e.to_string())?;
            id
        } else {
            self.conn
                .execute(
                    "INSERT INTO objects (title, backing_path, mime_type, created_at, updated_at, last_used_at)
                     VALUES (?1, ?2, ?3, ?4, ?4, ?4)",
                    params![title, backing_path, mime_type, now],
                )
                .map_err(|e| e.to_string())?;
            self.conn.last_insert_rowid()
        };

        self.conn
            .execute(
                "INSERT OR IGNORE INTO space_objects (space_id, object_id) VALUES (?1, ?2)",
                params![space_id, obj_id],
            )
            .map_err(|e| e.to_string())?;

        for tag in tags {
            let t = tag.trim();
            if !t.is_empty() {
                self.conn
                    .execute(
                        "INSERT OR IGNORE INTO object_tags (object_id, tag) VALUES (?1, ?2)",
                        params![obj_id, t],
                    )
                    .map_err(|e| e.to_string())?;
            }
        }

        self.sync_fts(obj_id)?;
        self.get_object(obj_id)
    }

    pub fn mirror_object(&self, object_id: i64, space_name: &str) -> Result<(), String> {
        let space_id = self.ensure_space(space_name.trim(), "")?;
        self.conn
            .execute(
                "INSERT OR IGNORE INTO space_objects (space_id, object_id) VALUES (?1, ?2)",
                params![space_id, object_id],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn touch_object(&self, object_id: i64) -> Result<(), String> {
        self.touch_object_at(object_id, now_unix())
    }

    fn touch_object_at(&self, object_id: i64, ts: i64) -> Result<(), String> {
        self.conn
            .execute(
                "UPDATE objects SET last_used_at = ?1 WHERE id = ?2",
                params![ts, object_id],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn sync_fts(&self, object_id: i64) -> Result<(), String> {
        let obj = self.get_object(object_id)?;
        let tags_joined = obj.tags.join(" ");
        self.conn
            .execute("DELETE FROM objects_fts WHERE rowid = ?1", params![object_id])
            .map_err(|e| e.to_string())?;
        self.conn
            .execute(
                "INSERT INTO objects_fts (rowid, title, backing_path, tags) VALUES (?1, ?2, ?3, ?4)",
                params![object_id, obj.title, obj.backing_path, tags_joined],
            )
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    fn get_object(&self, object_id: i64) -> Result<StoreObject, String> {
        let (title, backing_path, mime_type, last_used_at): (String, String, String, i64) = self
            .conn
            .query_row(
                "SELECT title, backing_path, mime_type, last_used_at FROM objects WHERE id = ?1",
                params![object_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .map_err(|e| e.to_string())?;

        let mut tag_stmt = self
            .conn
            .prepare("SELECT tag FROM object_tags WHERE object_id = ?1 ORDER BY tag ASC")
            .map_err(|e| e.to_string())?;
        let tags: Vec<String> = tag_stmt
            .query_map(params![object_id], |r| r.get(0))
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;

        let mut sp_stmt = self
            .conn
            .prepare(
                "SELECT s.name FROM spaces s
                 JOIN space_objects so ON so.space_id = s.id
                 WHERE so.object_id = ?1
                 ORDER BY s.name ASC",
            )
            .map_err(|e| e.to_string())?;
        let spaces: Vec<String> = sp_stmt
            .query_map(params![object_id], |r| r.get(0))
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;

        Ok(StoreObject {
            id: object_id,
            title,
            backing_path,
            mime_type,
            tags,
            spaces,
            last_used_at,
        })
    }

    pub fn list_objects(
        &self,
        space_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoreObject>, String> {
        let ids: Vec<i64> = if let Some(space) = space_filter.filter(|s| !s.trim().is_empty()) {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT o.id FROM objects o
                     JOIN space_objects so ON so.object_id = o.id
                     JOIN spaces s ON s.id = so.space_id
                     WHERE s.name = ?1
                     ORDER BY o.last_used_at DESC, o.id DESC
                     LIMIT ?2",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![space.trim(), limit as i64], |r| r.get(0))
                .map_err(|e| e.to_string())?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?
        } else {
            let mut stmt = self
                .conn
                .prepare(
                    "SELECT id FROM objects ORDER BY last_used_at DESC, id DESC LIMIT ?1",
                )
                .map_err(|e| e.to_string())?;
            let rows = stmt
                .query_map(params![limit as i64], |r| r.get(0))
                .map_err(|e| e.to_string())?;
            rows.collect::<Result<Vec<_>, _>>()
                .map_err(|e| e.to_string())?
        };

        ids.into_iter().map(|id| self.get_object(id)).collect()
    }

    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<StoreObject>, String> {
        let q = query.trim();
        if q.is_empty() {
            return self.list_objects(None, limit);
        }

        let mut seen = BTreeSet::new();
        let mut ordered_ids = Vec::new();

        // 1) FTS5 prefix match (best-effort; syntax errors fall through cleanly)
        let fts_query = q
            .split_whitespace()
            .map(|tok| format!("\"{}\"*", tok.replace('"', "")))
            .collect::<Vec<_>>()
            .join(" ");
        if let Ok(mut stmt) = self
            .conn
            .prepare("SELECT rowid FROM objects_fts WHERE objects_fts MATCH ?1 LIMIT ?2")
            && let Ok(rows) = stmt.query_map(params![fts_query, limit as i64], |r| r.get::<_, i64>(0))
        {
            for id in rows.flatten() {
                if seen.insert(id) {
                    ordered_ids.push(id);
                }
            }
        }

        // 2) Substring LIKE fallback (handles Korean & partial filenames reliably)
        let like_pat = format!("%{q}%");
        let mut like_stmt = self
            .conn
            .prepare(
                "SELECT DISTINCT o.id FROM objects o
                 LEFT JOIN object_tags t ON t.object_id = o.id
                 WHERE o.title LIKE ?1 OR o.backing_path LIKE ?1 OR t.tag LIKE ?1
                 ORDER BY o.last_used_at DESC, o.id DESC
                 LIMIT ?2",
            )
            .map_err(|e| e.to_string())?;
        let like_rows = like_stmt
            .query_map(params![like_pat, limit as i64], |r| r.get::<_, i64>(0))
            .map_err(|e| e.to_string())?;
        for id in like_rows.flatten() {
            if seen.insert(id) {
                ordered_ids.push(id);
            }
        }

        ordered_ids.truncate(limit);
        ordered_ids.into_iter().map(|id| self.get_object(id)).collect()
    }

    pub fn ingest_dir(
        &self,
        dir: &Path,
        space_name: &str,
        max_depth: usize,
    ) -> Result<usize, String> {
        let mut count = 0usize;
        self.ingest_walk(dir, space_name, 0, max_depth, &mut count)?;
        Ok(count)
    }

    fn ingest_walk(
        &self,
        dir: &Path,
        space_name: &str,
        depth: usize,
        max_depth: usize,
        count: &mut usize,
    ) -> Result<(), String> {
        if depth > max_depth {
            return Ok(());
        }
        let entries = fs::read_dir(dir)
            .map_err(|e| format!("failed to read {}: {e}", dir.display()))?;
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') || matches!(name.as_str(), "target" | "node_modules") {
                continue;
            }
            let path = entry.path();
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_dir() {
                let _ = self.ingest_walk(&path, space_name, depth + 1, max_depth, count);
            } else if ft.is_file() {
                let abs = path.canonicalize().unwrap_or(path);
                let mime = guess_mime(&abs);
                let ext_tag = abs
                    .extension()
                    .and_then(|e| e.to_str())
                    .map(|s| vec![s.to_ascii_lowercase()])
                    .unwrap_or_default();
                self.upsert_object(
                    &name,
                    &abs.to_string_lossy(),
                    mime,
                    &ext_tag,
                    space_name,
                )?;
                *count += 1;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mirroring_projects_single_object_into_multiple_spaces() {
        let db = StoreDb::open_in_memory().unwrap();
        db.create_space("Devlog", "Engineering documentation").unwrap();
        db.create_space("Portfolio", "Public showcase").unwrap();

        let obj = db
            .upsert_object(
                "roadmap.md",
                "/tmp/roadmap.md",
                "text/markdown",
                &["neuzot".into(), "roadmap".into()],
                "Devlog",
            )
            .unwrap();
        db.mirror_object(obj.id, "Portfolio").unwrap();

        let devlog = db.list_objects(Some("Devlog"), 10).unwrap();
        let portfolio = db.list_objects(Some("Portfolio"), 10).unwrap();
        assert_eq!(devlog.len(), 1);
        assert_eq!(portfolio.len(), 1);
        assert_eq!(devlog[0].id, portfolio[0].id);
        assert_eq!(devlog[0].spaces, vec!["Devlog", "Portfolio"]);
    }

    #[test]
    fn search_matches_english_and_korean_substrings() {
        let db = StoreDb::open_in_memory().unwrap();
        db.upsert_object(
            "2026-12-02 개발일지.md",
            "/tmp/devlog-kr.md",
            "text/markdown",
            &["네이티브".into(), "wayland".into()],
            "Inbox",
        )
        .unwrap();

        assert_eq!(db.search("개발일지", 10).unwrap().len(), 1);
        assert_eq!(db.search("wayland", 10).unwrap().len(), 1);
        assert_eq!(db.search("네이티브", 10).unwrap().len(), 1);
        assert_eq!(db.search("nonexistent", 10).unwrap().len(), 0);
    }

    #[test]
    fn upsert_by_backing_path_does_not_duplicate_objects() {
        let db = StoreDb::open_in_memory().unwrap();
        let a = db
            .upsert_object("v1", "/tmp/same.txt", "text/plain", &[], "Inbox")
            .unwrap();
        let b = db
            .upsert_object("v2", "/tmp/same.txt", "text/plain", &["updated".into()], "Inbox")
            .unwrap();
        assert_eq!(a.id, b.id);
        assert_eq!(b.title, "v2");
        assert_eq!(db.list_objects(None, 10).unwrap().len(), 1);
    }

    #[test]
    fn touch_object_updates_recency_order() {
        let db = StoreDb::open_in_memory().unwrap();
        let first = db
            .upsert_object("first.txt", "/tmp/first.txt", "text/plain", &[], "Inbox")
            .unwrap();
        let second = db
            .upsert_object("second.txt", "/tmp/second.txt", "text/plain", &[], "Inbox")
            .unwrap();
        db.touch_object_at(first.id, first.last_used_at + 100).unwrap();

        let listed = db.list_objects(None, 10).unwrap();
        assert_eq!(listed[0].id, first.id);
        assert_eq!(listed[1].id, second.id);
    }

    #[test]
    fn active_space_auto_assigns_when_space_empty() {
        let db = StoreDb::open_in_memory().unwrap();
        db.set_active_space("Research").unwrap();
        assert_eq!(db.get_active_space().unwrap(), "Research");

        let obj = db
            .upsert_object("paper.pdf", "/tmp/paper.pdf", "application/pdf", &[], "")
            .unwrap();
        assert_eq!(obj.spaces, vec!["Research"]);
    }

    #[test]
    fn gc_removes_phantom_objects_whose_files_disappeared() {
        let db = StoreDb::open_in_memory().unwrap();
        db.upsert_object(
            "ghost.txt",
            "/tmp/definitely-does-not-exist-neuzot-99999.txt",
            "text/plain",
            &[],
            "Inbox",
        )
        .unwrap();
        assert_eq!(db.list_objects(None, 10).unwrap().len(), 1);
        let removed = db.gc_missing_objects().unwrap();
        assert_eq!(removed, 1);
        assert_eq!(db.list_objects(None, 10).unwrap().len(), 0);
    }
}
