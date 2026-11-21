//! Synthetic development fixture only. Never called by the addon or loader.
use om_core::{admission::*, records::ScopeIdentity, store::MemoryStore};
use rusqlite::Connection;
use std::{
    io::{self, BufRead, Write},
    path::Path,
};

fn scope(generation: Option<&str>) -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "fixture-host".into(),
        persistence_domain: "fixture-domain".into(),
        agent_id: "fixture-agent".into(),
        native_store_id: "fixture-store".into(),
        session_key: "fixture-key".into(),
        session_id: "fixture-session".into(),
        lineage_id: "fixture-lineage".into(),
        native_generation: generation.map(str::to_owned),
        plugin_scope_epoch: "fixture-epoch".into(),
    }
}
fn target(s: &ScopeIdentity, full: bool) -> AdmissionTarget {
    let a = AdmissionAnchor {
        agent_id: s.agent_id.clone(),
        native_store_id: s.native_store_id.clone(),
        session_key: s.session_key.clone(),
        session_id: s.session_id.clone(),
        native_generation: s.native_generation.clone(),
        entry_id: "user-entry".into(),
        sequence: full.then_some(0),
        effective_parent_id: full.then(|| "prior-entry".into()),
        message_position: full.then_some(0),
        idempotency_key: full.then(|| "user-key".into()),
    };
    AdmissionTarget {
        advancement_id: if full { "full" } else { "nullable" }.into(),
        owner: AdmissionOwner {
            engine_id: "fixture-engine".into(),
            plugin_id: full.then(|| "fixture-plugin".into()),
        },
        admission: UserAdmission {
            anchor: a.clone(),
            logical_turn_id: "logical-turn".into(),
            role: AdmissionRole::User,
        },
        terminal: AdmissionAnchor {
            entry_id: "terminal-entry".into(),
            sequence: full.then_some(u64::MAX),
            message_position: full.then_some(9_007_199_254_740_993),
            effective_parent_id: full.then(|| "user-entry".into()),
            idempotency_key: full.then(|| "terminal-key".into()),
            ..a
        },
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: "0123456789abcdef".repeat(4),
        },
    }
}
fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        return Err("arguments".into());
    }
    let path = Path::new(&args[2]);
    if !path.is_absolute() {
        return Err("path".into());
    }
    match args[1].as_str() {
        "seed" => {
            // Exclusive creation refuses overwrite, including an existing empty file.
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)?;
            for generation in [Some("fixture-generation"), None] {
                let s = scope(generation);
                let mut store = MemoryStore::open(path, s.clone())?;
                Connection::open(path)?.execute(
                    "UPDATE scopes SET revision=?1 WHERE identity=?2",
                    rusqlite::params![9_007_199_254_740_992_i64, serde_json::to_string(&s)?],
                )?;
                store.record_admission(9_007_199_254_740_992, &target(&s, true))?;
                store.record_admission(9_007_199_254_740_993, &target(&s, false))?;
            }
            println!("SEEDED");
        }
        "lock" | "reserved" | "shared" => {
            let db = Connection::open_with_flags(
                path,
                if args[1] == "shared" {
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                } else {
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                },
            )?;
            db.execute_batch(match args[1].as_str() {
                "lock" => "BEGIN EXCLUSIVE",
                "reserved" => "BEGIN IMMEDIATE",
                _ => "BEGIN DEFERRED",
            })?;
            if args[1] == "shared" {
                // BEGIN alone holds no read lock. Read real existing storage
                // before announcing readiness, retaining the transaction below.
                let _: i64 = db.query_row("SELECT count(*) FROM scopes", [], |row| row.get(0))?;
            }
            println!("LOCKED");
            io::stdout().flush()?;
            let mut line = String::new();
            io::stdin().lock().read_line(&mut line)?;
            if !line.is_empty() && line.trim_end() != "release" {
                return Err("release".into());
            }
            db.execute_batch("COMMIT")?;
            println!("RELEASED");
        }
        _ => return Err("command".into()),
    }
    Ok(())
}
fn main() {
    if run().is_err() {
        eprintln!("FIXTURE_FAILURE");
        std::process::exit(1);
    }
}
