//! persistence.rs – **Project-scoped event, branch & snapshot storage**
//! ===================================================================
//! Robust, _framework-free_ persistence for a local-first DAW.
//!
//! | Port            | Responsibility                                        |
//! |-----------------|--------------------------------------------------------|
//! | `EventLedger`   | Append → `Pending`, mark `Acked`, list pending, GC.    |
//! | `BranchRepo`    | CRUD branch metadata (kind, state, base_vv).           |
//! | `SnapshotRepo`  | Latest / save snapshots per **project & branch**.      |
//! | `ProjectStore`  | Blanket trait = implements all three ports.            |
//!
//! Concrete impl: **`SqlxProjectStore`** (SQLite ▸ `sqlite://` / Postgres ▸ `postgres://`).
//! Uses *sqlx migrations* – see `/migrations` for DDL.
//!
//! -----------------------------------------------------------------------------

use async_trait::async_trait;
use chrono::Utc;
use loro::VersionVector;
use serde::{Deserialize, Serialize};
use sqlx::{Any, AnyPool, Row};
use uuid::Uuid;

/* ───── DTOs ──────────────────────────────────────────────────────────── */

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateBytes(pub Vec<u8>);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateBatch {
    pub project_id: Uuid,
    pub branch: String,
    pub batch_id: u64,
    pub actor_id: Uuid,
    pub vv_after: VersionVector,
    pub bytes: UpdateBytes,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BranchMeta {
    pub project_id: Uuid,
    pub branch: String,
    pub base_vv: VersionVector,
    pub kind: String,  // main | draft | ai
    pub state: String, // open | merged | discarded
    pub created_ts: i64,
    pub merged_ts: Option<i64>,
}

/* ───── Ports ─────────────────────────────────────────────────────────── */

#[async_trait]
pub trait EventLedger {
    async fn ensure_project(&self, project: Uuid) -> anyhow::Result<()>;
    async fn append(&self, batch: &UpdateBatch) -> anyhow::Result<()>;
    async fn mark_acked(&self, project: Uuid, branch: &str, batch_id: u64) -> anyhow::Result<()>;
    async fn pending(&self, project: Uuid, branch: &str) -> anyhow::Result<Vec<(u64, Vec<u8>)>>;
    async fn gc_acked(
        &self,
        project: Uuid,
        branch: &str,
        frontier: &VersionVector,
    ) -> anyhow::Result<()>;
}

#[async_trait]
pub trait BranchRepo {
    async fn upsert_branch(&self, meta: &BranchMeta) -> anyhow::Result<()>;
    async fn set_state(
        &self,
        project: Uuid,
        branch: &str,
        state: &str,
        merged_ts: Option<i64>,
    ) -> anyhow::Result<()>;
    async fn list_branches(&self, project: Uuid) -> anyhow::Result<Vec<BranchMeta>>;
}

#[async_trait]
pub trait SnapshotRepo {
    async fn save(
        &self,
        project: Uuid,
        branch: &str,
        vv: &VersionVector,
        blob: &[u8],
    ) -> anyhow::Result<()>;
    async fn latest(
        &self,
        project: Uuid,
        branch: &str,
    ) -> anyhow::Result<Option<(VersionVector, Vec<u8>)>>;
}

#[async_trait]
pub trait ProjectStore: EventLedger + BranchRepo + SnapshotRepo {}
impl<T: EventLedger + BranchRepo + SnapshotRepo + Send + Sync> ProjectStore for T {}

/* ───── sqlx implementation ───────────────────────────────────────────── */

pub struct SqlxProjectStore {
    pool: AnyPool,
}

impl SqlxProjectStore {
    pub async fn connect(url: &str) -> anyhow::Result<Self> {
        let pool = AnyPool::connect(url).await?;
        sqlx::migrate!().run(&pool).await?;
        Ok(Self { pool })
    }
}

/* ---- EventLedger impl ------------------------------------------------- */

#[async_trait]
impl EventLedger for SqlxProjectStore {
    async fn ensure_project(&self, id: Uuid) -> anyhow::Result<()> {
        sqlx::query("INSERT OR IGNORE INTO projects (project_id) VALUES (?)")
            .bind(id.to_string())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn append(&self, b: &UpdateBatch) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO events (project_id,branch,batch_id,actor_id,vv_after,bytes,status,ts)
                      VALUES (?1,?2,?3,?4,?5,?6,'Pending',?7)",
        )
        .bind(b.project_id.to_string())
        .bind(&b.branch)
        .bind(b.batch_id as i64)
        .bind(b.actor_id.to_string())
        .bind(bincode::serialize(&b.vv_after)?)
        .bind(&b.bytes.0)
        .bind(Utc::now().timestamp_millis())
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn mark_acked(&self, project: Uuid, branch: &str, id: u64) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE events SET status='Acked' WHERE project_id=? AND branch=? AND batch_id=?",
        )
        .bind(project.to_string())
        .bind(branch)
        .bind(id as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn pending(&self, project: Uuid, branch: &str) -> anyhow::Result<Vec<(u64, Vec<u8>)>> {
        let rows = sqlx::query("SELECT batch_id,bytes FROM events WHERE project_id=? AND branch=? AND status='Pending' ORDER BY batch_id")
            .bind(project.to_string())
            .bind(branch)
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (r.get::<i64, _>(0) as u64, r.get::<Vec<u8>, _>(1)))
            .collect())
    }

    async fn gc_acked(
        &self,
        project: Uuid,
        branch: &str,
        frontier: &VersionVector,
    ) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM events WHERE project_id=? AND branch=? AND status='Acked' AND vv_after <= ?")
            .bind(project.to_string())
            .bind(branch)
            .bind(bincode::serialize(frontier)?)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

/* ---- BranchRepo impl -------------------------------------------------- */

#[async_trait]
impl BranchRepo for SqlxProjectStore {
    async fn upsert_branch(&self, m: &BranchMeta) -> anyhow::Result<()> {
        sqlx::query("INSERT INTO branches (project_id,branch,base_vv,kind,state,created_ts) VALUES (?1,?2,?3,?4,?5,?6)
                     ON CONFLICT(project_id,branch) DO UPDATE SET kind=excluded.kind")
            .bind(m.project_id.to_string())
            .bind(&m.branch)
            .bind(bincode::serialize(&m.base_vv)?)
            .bind(&m.kind)
            .bind(&m.state)
            .bind(m.created_ts)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn set_state(
        &self,
        project: Uuid,
        branch: &str,
        state: &str,
        merged_ts: Option<i64>,
    ) -> anyhow::Result<()> {
        sqlx::query("UPDATE branches SET state=?, merged_ts=? WHERE project_id=? AND branch=?")
            .bind(state)
            .bind(merged_ts)
            .bind(project.to_string())
            .bind(branch)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn list_branches(&self, project: Uuid) -> anyhow::Result<Vec<BranchMeta>> {
        let rows = sqlx::query("SELECT branch,base_vv,kind,state,created_ts,merged_ts FROM branches WHERE project_id=?")
            .bind(project.to_string())
            .fetch_all(&self.pool)
            .await?;
        let mut v = Vec::with_capacity(rows.len());
        for r in rows {
            v.push(BranchMeta {
                project_id: project,
                branch: r.get::<String, _>(0),
                base_vv: bincode::deserialize(r.get::<Vec<u8>, _>(1).as_slice())?,
                kind: r.get::<String, _>(2),
                state: r.get::<String, _>(3),
                created_ts: r.get::<i64, _>(4),
                merged_ts: r.get::<Option<i64>, _>(5),
            });
        }
        Ok(v)
    }
}

/* ----- SnapshotRepo impl ------------------------------------------------ */

#[async_trait]
impl SnapshotRepo for SqlxProjectStore {
    async fn save(
        &self,
        project: Uuid,
        branch: &str,
        vv: &VersionVector,
        blob: &[u8],
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        tx.execute("DELETE FROM snapshot WHERE project_id=? AND branch=?")
            .bind(project.to_string())
            .bind(branch)
            .await?;
        tx.execute(
            "INSERT INTO snapshot (project_id, branch, vv, blob, ts) VALUES (?1, ?2, ?3, ?4, ?5)",
        )
        .bind(project.to_string())
        .bind(branch)
        .bind(bincode::serialize(vv)?)
        .bind(blob)
        .bind(Utc::now().timestamp_millis())
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn latest(
        &self,
        project: Uuid,
        branch: &str,
    ) -> anyhow::Result<Option<(VersionVector, Vec<u8>)>> {
        if let Some(row) =
            sqlx::query("SELECT vv, blob FROM snapshot WHERE project_id=? AND branch=?")
                .bind(project.to_string())
                .bind(branch)
                .fetch_optional(&self.pool)
                .await?
        {
            let vv = bincode::deserialize(row.get::<Vec<u8>, _>(0).as_slice())?;
            let blob = row.get::<Vec<u8>, _>(1);
            Ok(Some((vv, blob)))
        } else {
            Ok(None)
        }
    }
}

/* ───── Outbox – no idle polling, back‑pressure safe ───────────────────── */

pub struct Outbox<'a, L: EventLedger> {
    ledger: &'a L,
    ws_tx: &'a tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    project: Uuid,
    branch: String,
    bound: usize, // max frames per flush; prevents starvation
}

impl<'a, L: EventLedger> Outbox<'a, L> {
    pub fn new(
        ledger: &'a L,
        ws_tx: &'a tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
        project: Uuid,
        branch: &str,
    ) -> Self {
        Self {
            ledger,
            ws_tx,
            project,
            branch: branch.to_string(),
            bound: 1024,
        }
    }

    /// Call after every *Connected* event. Stops on back‑pressure.
    pub async fn flush(&self) -> anyhow::Result<()> {
        let rows = self.ledger.pending(self.project, &self.branch).await?;
        for (sent, (_id, bytes)) in rows.into_iter().enumerate() {
            if sent >= self.bound {
                break;
            }
            if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) = self.ws_tx.try_send(bytes)
            {
                break; // socket saturated; flush next time
            }
        }
        Ok(())
    }
}
