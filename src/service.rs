use std::sync::Arc;
use tokio::sync::Mutex;
use zbus::{fdo, interface};

use crate::db::StoreDb;

pub struct NeuzotStoreService {
    db: Arc<Mutex<StoreDb>>,
}

impl NeuzotStoreService {
    pub fn new(db: Arc<Mutex<StoreDb>>) -> Self {
        Self { db }
    }
}

#[interface(name = "org.neuzot.Store")]
impl NeuzotStoreService {
    async fn list_spaces(&self) -> String {
        let db = self.db.lock().await;
        match db.list_spaces() {
            Ok(list) => serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string()),
            Err(_) => "[]".to_string(),
        }
    }

    async fn create_space(&self, name: &str, intent: &str) -> fdo::Result<String> {
        let db = self.db.lock().await;
        let space = db.create_space(name, intent).map_err(fdo::Error::Failed)?;
        serde_json::to_string(&space).map_err(|e| fdo::Error::Failed(e.to_string()))
    }

    async fn list_objects(&self, space: &str, limit: u32) -> String {
        let db = self.db.lock().await;
        let filter = if space.trim().is_empty() {
            None
        } else {
            Some(space)
        };
        match db.list_objects(filter, limit as usize) {
            Ok(list) => serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string()),
            Err(_) => "[]".to_string(),
        }
    }

    async fn search(&self, query: &str, limit: u32) -> String {
        let db = self.db.lock().await;
        match db.search(query, limit as usize) {
            Ok(list) => serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string()),
            Err(_) => "[]".to_string(),
        }
    }

    async fn register_object(
        &self,
        title: &str,
        backing_path: &str,
        mime_type: &str,
        tags: Vec<String>,
        space: &str,
    ) -> fdo::Result<String> {
        let db = self.db.lock().await;
        let obj = db
            .upsert_object(title, backing_path, mime_type, &tags, space)
            .map_err(fdo::Error::Failed)?;
        serde_json::to_string(&obj).map_err(|e| fdo::Error::Failed(e.to_string()))
    }

    async fn mirror_object(&self, object_id: i64, space: &str) -> fdo::Result<()> {
        let db = self.db.lock().await;
        db.mirror_object(object_id, space).map_err(fdo::Error::Failed)
    }

    async fn touch_object(&self, object_id: i64) -> fdo::Result<()> {
        let db = self.db.lock().await;
        db.touch_object(object_id).map_err(fdo::Error::Failed)
    }

    async fn get_active_space(&self) -> String {
        let db = self.db.lock().await;
        db.get_active_space().unwrap_or_else(|_| "Inbox".to_string())
    }

    async fn set_active_space(&self, name: &str) -> fdo::Result<String> {
        let db = self.db.lock().await;
        db.set_active_space(name).map_err(fdo::Error::Failed)
    }

    async fn garbage_collect(&self) -> fdo::Result<u32> {
        let db = self.db.lock().await;
        db.gc_missing_objects()
            .map(|n| n as u32)
            .map_err(fdo::Error::Failed)
    }
}
