use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Space {
    pub id: i64,
    pub name: String,
    pub intent: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoreObject {
    pub id: i64,
    pub title: String,
    pub backing_path: String,
    pub mime_type: String,
    pub tags: Vec<String>,
    pub spaces: Vec<String>,
    pub last_used_at: i64,
}
