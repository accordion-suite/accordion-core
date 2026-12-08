//! The server's time zone: the one Accordion's own schedules run in, such
//! as the hour nightly backups start.
//!
//! The owner chooses it during setup, and admins can change it in Settings.
//! It's Accordion's own, kept in the database, so choosing it needs no root
//! and works the same in a container. The computer's time zone is used
//! only until one is chosen: a server installed from a default image is
//! often on UTC, which put a 3 a.m. backup in the middle of the day.

use std::sync::Arc;

use jiff::tz::TimeZone;
use rusqlite::OptionalExtension;
use tokio::sync::watch;

use crate::db::{self, Database, Migration};

const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "server time zone",
    sql: "
    -- One row, made when someone chooses a time zone. Without it, the
    -- computer's time zone is used.
    CREATE TABLE server_time_zone (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        -- A name from the time zone database, such as Australia/Perth.
        name TEXT NOT NULL,
        changed_at TEXT NOT NULL
    ) STRICT;
    ",
}];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Accordion doesn't know the time zone {0}. Choose one from the list.")]
    Unknown(String),
    #[error(transparent)]
    Database(#[from] db::Error),
}

/// The time zone in use.
#[derive(Clone)]
struct Current {
    /// The name someone chose, or `None` while the computer's is used.
    chosen: Option<String>,
    zone: TimeZone,
}

impl Current {
    fn system() -> Self {
        Self {
            chosen: None,
            zone: TimeZone::system(),
        }
    }
}

/// Where the time zone is kept. Cloning it is cheap, and every clone sees
/// a change at once.
#[derive(Clone)]
pub struct TimeZones {
    db: Database,
    current: Arc<watch::Sender<Current>>,
}

impl TimeZones {
    pub async fn open(db: Database) -> Result<Self, db::Error> {
        db.migrate("time_zone", MIGRATIONS).await?;
        let kept: Option<String> = db
            .read(|conn| {
                Ok::<_, db::Error>(
                    conn.query_row("SELECT name FROM server_time_zone", [], |row| row.get(0))
                        .optional()?,
                )
            })
            .await?;
        let current = match kept {
            Some(name) => match TimeZone::get(&name) {
                Ok(zone) => Current {
                    chosen: Some(name),
                    zone,
                },
                // The choice stays in the database, in case the time zone
                // database on this computer gets the name back.
                Err(err) => {
                    tracing::warn!(
                        %name, %err,
                        "the chosen time zone isn't known here, so the computer's is used"
                    );
                    Current::system()
                }
            },
            None => Current::system(),
        };
        Ok(Self {
            db,
            current: Arc::new(watch::Sender::new(current)),
        })
    }

    /// The time zone schedules run in.
    pub fn zone(&self) -> TimeZone {
        self.current.borrow().zone.clone()
    }

    /// The name someone chose, or `None` while the computer's time zone is
    /// used.
    pub fn chosen(&self) -> Option<String> {
        self.current.borrow().chosen.clone()
    }

    /// The name of the time zone in use, such as `Australia/Perth`. A
    /// computer whose own time zone has no name gets `UTC`, which is what
    /// its schedules then follow closely enough to show.
    pub fn name(&self) -> String {
        let current = self.current.borrow();
        current
            .chosen
            .clone()
            .or_else(|| current.zone.iana_name().map(str::to_owned))
            .unwrap_or_else(|| "UTC".to_owned())
    }

    /// Chooses the time zone named `name`, and returns the name it
    /// replaced, if one had been chosen.
    pub async fn set(&self, name: &str) -> Result<Option<String>, Error> {
        let name = name.trim();
        // A name is short and has no spaces. Anything else isn't worth
        // looking up, or repeating in full in the error.
        if name.is_empty() || name.len() > 64 || name.chars().any(char::is_whitespace) {
            return Err(Error::Unknown(name.chars().take(64).collect()));
        }
        let zone = TimeZone::get(name).map_err(|_| Error::Unknown(name.to_owned()))?;
        // As the database spells it, so "australia/perth" is kept properly.
        let name = zone.iana_name().unwrap_or(name).to_owned();
        let kept = name.clone();
        let before = self
            .db
            .write(move |tx| {
                let before: Option<String> = tx
                    .query_row("SELECT name FROM server_time_zone", [], |row| row.get(0))
                    .optional()?;
                tx.execute(
                    concat!(
                        "INSERT INTO server_time_zone (id, name, changed_at)
                         VALUES (1, ?1, ",
                        crate::sql_now!(),
                        ")
                         ON CONFLICT (id) DO UPDATE
                         SET name = excluded.name, changed_at = excluded.changed_at"
                    ),
                    [&kept],
                )?;
                Ok::<_, db::Error>(before)
            })
            .await?;
        self.current.send_replace(Current {
            chosen: Some(name),
            zone,
        });
        Ok(before)
    }

    /// Follows changes, for a schedule that has to be worked out again
    /// when the time zone changes.
    pub fn changes(&self) -> Changes {
        Changes(self.current.subscribe())
    }
}

/// Changes to the time zone, from [`TimeZones::changes`].
pub struct Changes(watch::Receiver<Current>);

impl Changes {
    /// Waits for the next change. It never finishes once every
    /// [`TimeZones`] is gone, since nothing can change then.
    pub async fn changed(&mut self) {
        if self.0.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn open(dir: &std::path::Path) -> TimeZones {
        let db = Database::open(&dir.join("accordion.db")).unwrap();
        TimeZones::open(db).await.unwrap()
    }

    #[tokio::test]
    async fn uses_the_computers_time_zone_until_one_is_chosen() {
        let dir = tempfile::tempdir().unwrap();
        let zones = open(dir.path()).await;
        assert_eq!(zones.chosen(), None);
        assert_eq!(zones.zone(), TimeZone::system());
        assert!(!zones.name().is_empty());
    }

    #[tokio::test]
    async fn keeps_the_choice_and_says_what_it_replaced() {
        let dir = tempfile::tempdir().unwrap();
        let zones = open(dir.path()).await;
        assert_eq!(zones.set("Australia/Perth").await.unwrap(), None);
        assert_eq!(zones.name(), "Australia/Perth");
        assert_eq!(
            zones.set(" america/new_york ").await.unwrap().as_deref(),
            Some("Australia/Perth")
        );
        assert_eq!(zones.chosen().as_deref(), Some("America/New_York"));
        assert_eq!(zones.zone(), TimeZone::get("America/New_York").unwrap());

        // It's still chosen after a restart.
        drop(zones);
        let zones = open(dir.path()).await;
        assert_eq!(zones.chosen().as_deref(), Some("America/New_York"));
        assert_eq!(zones.zone(), TimeZone::get("America/New_York").unwrap());
    }

    #[tokio::test]
    async fn refuses_a_name_it_doesnt_know_and_keeps_the_choice() {
        let dir = tempfile::tempdir().unwrap();
        let zones = open(dir.path()).await;
        zones.set("Europe/Lisbon").await.unwrap();
        for name in ["", "Mars/Olympus_Mons", "Europe/Lisbon; DROP", "+08:00"] {
            assert!(
                matches!(zones.set(name).await, Err(Error::Unknown(_))),
                "{name:?} was accepted"
            );
        }
        assert_eq!(zones.name(), "Europe/Lisbon");
    }

    #[tokio::test]
    async fn every_clone_hears_a_change() {
        let dir = tempfile::tempdir().unwrap();
        let zones = open(dir.path()).await;
        let mut changes = zones.clone().changes();
        zones.set("Asia/Tokyo").await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), changes.changed())
            .await
            .expect("the change wasn't heard");
        assert_eq!(zones.clone().name(), "Asia/Tokyo");
    }
}
