mod db;
mod model;
mod service;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Mutex;

use db::StoreDb;
use service::NeuzotStoreService;

const BUS_NAME: &str = "org.neuzot.Store";
const OBJECT_PATH: &str = "/org/neuzot/Store";

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("serve") => match serve_daemon().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("[neuzot-store] fatal: {e}");
                ExitCode::from(1)
            }
        },
        Some(_) => match run_cli(&args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("[neuzot-store] {e}");
                ExitCode::from(1)
            }
        },
    }
}

async fn serve_daemon() -> Result<(), String> {
    let db = Arc::new(Mutex::new(StoreDb::open_default()?));
    let _conn = zbus::connection::Builder::session()
        .map_err(|e| e.to_string())?
        .name(BUS_NAME)
        .map_err(|e| e.to_string())?
        .serve_at(OBJECT_PATH, NeuzotStoreService::new(db))
        .map_err(|e| e.to_string())?
        .build()
        .await
        .map_err(|e| e.to_string())?;

    eprintln!("[neuzot-store] serving {BUS_NAME} at {OBJECT_PATH}");
    let mut sigterm = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }
    Ok(())
}

fn run_cli(args: &[String]) -> Result<(), String> {
    let db = StoreDb::open_default()?;
    match args[0].as_str() {
        "space" => match args.get(1).map(String::as_str) {
            Some("create") => {
                let name = args.get(2).ok_or("usage: neuzot-store space create <name> [intent]")?;
                let intent = args.get(3).map(String::as_str).unwrap_or("");
                let sp = db.create_space(name, intent)?;
                println!("space #{}: {} ({})", sp.id, sp.name, sp.intent);
            }
            Some("use") => {
                let name = args.get(2).ok_or("usage: neuzot-store space use <name>")?;
                let active = db.set_active_space(name)?;
                println!("active space -> {active}");
            }
            Some("list") | None => {
                let active = db.get_active_space().unwrap_or_default();
                for sp in db.list_spaces()? {
                    let marker = if sp.name == active { "*" } else { " " };
                    println!("{marker} #{}  {}  — {}", sp.id, sp.name, sp.intent);
                }
            }
            Some(other) => return Err(format!("unknown space subcommand: {other}")),
        },
        "ingest" => {
            let dir = args
                .get(1)
                .map(PathBuf::from)
                .ok_or("usage: neuzot-store ingest <dir> [--space <name>]")?;
            let mut space = "Inbox".to_string();
            if args.get(2).map(String::as_str) == Some("--space")
                && let Some(s) = args.get(3)
            {
                space = s.clone();
            }
            let n = db.ingest_dir(&dir, &space, 4)?;
            println!("ingested {n} objects into space '{space}'");
        }
        "mirror" => {
            let id: i64 = args
                .get(1)
                .ok_or("usage: neuzot-store mirror <object_id> <space>")?
                .parse()
                .map_err(|_| "invalid object_id")?;
            let space = args
                .get(2)
                .ok_or("usage: neuzot-store mirror <object_id> <space>")?;
            db.mirror_object(id, space)?;
            println!("mirrored object #{id} -> space '{space}'");
        }
        "search" => {
            let q = args[1..].join(" ");
            for obj in db.search(&q, 30)? {
                println!(
                    "#{}  {}  [{}]  ({})",
                    obj.id,
                    obj.title,
                    obj.spaces.join(", "),
                    obj.backing_path
                );
            }
        }
        "list" => {
            let space = args.get(1).map(String::as_str);
            for obj in db.list_objects(space, 30)? {
                println!(
                    "#{}  {}  [{}]  ({})",
                    obj.id,
                    obj.title,
                    obj.spaces.join(", "),
                    obj.backing_path
                );
            }
        }
        "gc" => {
            let removed = db.gc_missing_objects()?;
            println!("removed {removed} phantom objects");
        }
        "backup" => {
            let json = db.export_snapshot_json()?;
            if let Some(out) = args.get(1) {
                std::fs::write(out, &json).map_err(|e| e.to_string())?;
                println!("snapshot written to {out} ({} bytes)", json.len());
            } else {
                println!("{json}");
            }
        }
        other => {
            return Err(format!(
                "unknown command: {other}\nusage: neuzot-store [serve | space | ingest | mirror | search | list | gc | backup]"
            ));
        }
    }
    Ok(())
}
