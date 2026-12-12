//! Packs: files a feature downloads once an admin turns it on, such as
//! Docs' font pack (decision 43 in the `accordion` repo's
//! `docs/decisions`).
//!
//! A pack is a release of the `accordion` repo whose files are tar
//! archives, in parts an admin chooses, such as one part for each script
//! of the font pack. A module describes its pack, with each archive's size
//! and SHA-256, and registers it with [`Packs::register`]. Core keeps the
//! admin's choice, downloads the chosen parts through the server's
//! [`Download`], since core makes no connections of its own, checks each
//! archive against its hash, and unpacks it into `cache/packs/<pack>/`
//! in the data folder, which backups leave out. Turning a part off removes
//! its files.
//!
//! An archive holds only regular files and folders with plain names, and
//! nothing else is unpacked from it: no links, no paths outside the part's
//! folder, and no more than [`MAX_ENTRIES`] entries.

use std::collections::HashMap;
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use rusqlite::OptionalExtension;
use tokio::sync::{Mutex, watch};

use crate::db::{self, Database, Migration};
use crate::transcripts::Download;

const OWNER: &str = "packs";

static MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "Create the pack settings",
    sql: "
    -- The parts of each pack an admin turned on. Without a row, the pack
    -- is off.
    CREATE TABLE packs_chosen (
        pack TEXT PRIMARY KEY,
        -- The parts' IDs, separated by commas.
        parts TEXT NOT NULL
    ) STRICT;
",
}];

/// The most entries an archive may hold.
pub const MAX_ENTRIES: usize = 100_000;

/// A pack a module offers, such as Docs' fonts.
#[derive(Debug)]
pub struct Pack {
    /// Its name, such as `fonts`: letters, digits, and dashes. It names its
    /// folder in `cache/packs/` and its setting.
    pub id: &'static str,
    /// The web address of the release its archives are in, without a
    /// trailing `/`.
    pub url: &'static str,
    pub parts: &'static [Part],
}

/// A part of a pack an admin chooses, such as the font pack's Cyrillic.
#[derive(Debug)]
pub struct Part {
    /// Its name, such as `cyrillic`: letters, digits, and dashes.
    pub id: &'static str,
    /// Whether it comes with the pack whatever the admin chooses, such as
    /// the font pack's Latin.
    pub always: bool,
    pub archives: &'static [Archive],
}

impl Part {
    /// How much it downloads, in bytes.
    pub fn size(&self) -> u64 {
        self.archives.iter().map(|archive| archive.size).sum()
    }

    /// What its archives are, as a part's folder records it, so a part
    /// that changes in a later release is downloaded again.
    fn version(&self) -> String {
        self.archives
            .iter()
            .map(|archive| archive.sha256)
            .collect::<Vec<_>>()
            .join("\n")
    }
}

/// An archive in a pack's release.
#[derive(Debug)]
pub struct Archive {
    /// Its file name in the release, such as `fonts-latin-1.tar`.
    pub name: &'static str,
    pub size: u64,
    /// Its SHA-256, in hex.
    pub sha256: &'static str,
}

impl Pack {
    /// The part named `id`.
    pub fn part(&self, id: &str) -> Option<&'static Part> {
        self.parts.iter().find(|part| part.id == id)
    }
}

/// Where a pack's chosen parts are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum State {
    /// The pack is off.
    Off,
    /// Parts are downloading or unpacking, with how many bytes of how
    /// many have come.
    Preparing {
        done: u64,
        total: u64,
    },
    Ready,
    /// A part couldn't be had, and why. Parts that were ready stay.
    Failed(String),
}

/// A pack's setting, and how it's doing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// The chosen parts, in the pack's order, or none while it's off.
    pub parts: Vec<&'static str>,
    pub state: State,
    /// The parts whose files are here, whole, which may be used now.
    pub ready: Vec<&'static str>,
}

impl Status {
    pub fn is_on(&self) -> bool {
        !self.parts.is_empty()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Db(#[from] db::Error),
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
    /// No module registered a pack by this name.
    #[error("there's no pack named {0}")]
    UnknownPack(String),
    /// The pack has no part by this name.
    #[error("the pack has no part named {0}")]
    UnknownPart(String),
}

/// Downloads and keeps packs. Cloning it is cheap.
#[derive(Clone)]
pub struct Packs {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    /// `cache/packs/` in the data folder.
    dir: PathBuf,
    download: Option<Arc<dyn Download>>,
    /// Folders to download a pack from in place of its release, by the
    /// pack's ID, for trying a pack on a test machine.
    urls: HashMap<String, String>,
    packs: StdMutex<HashMap<&'static str, Arc<Entry>>>,
    /// For modules' tests: a part whose folder is there is whole.
    canned: bool,
}

struct Entry {
    pack: &'static Pack,
    status: watch::Sender<Status>,
    /// Counts changes to the setting, so a download for parts no longer
    /// chosen doesn't finish as if they were.
    choice: AtomicU64,
    /// One change to the setting at a time.
    choosing: Mutex<()>,
    /// One preparation at a time. A change to the setting doesn't wait for
    /// it: the preparation stops after the archive it's downloading.
    preparing: Mutex<()>,
}

impl Packs {
    /// `download` fetches archives. Without it, as in tests, a part can be
    /// had only if its files are already here. `urls` gives a folder to
    /// download a pack from in place of its release, by the pack's ID.
    pub async fn open(
        db: Database,
        data_dir: &Path,
        download: Option<Arc<dyn Download>>,
        urls: HashMap<String, String>,
    ) -> Result<Self, Error> {
        db.migrate(OWNER, MIGRATIONS).await?;
        let dir = data_dir.join("cache").join("packs");
        std::fs::create_dir_all(&dir)?;
        Ok(Self {
            inner: Arc::new(Inner {
                db,
                dir,
                download,
                urls: urls
                    .into_iter()
                    .map(|(pack, url)| (pack, url.trim_end_matches('/').to_owned()))
                    .collect(),
                packs: StdMutex::new(HashMap::new()),
                canned: false,
            }),
        })
    }

    /// For modules' tests: a pack is on with the parts whose folders are
    /// in `cache/packs/<pack>/` when it's registered, and they're whole,
    /// so a test puts a part's files there instead of downloading it.
    /// Nothing downloads.
    pub async fn canned(db: Database, data_dir: &Path) -> Result<Self, Error> {
        let open = Self::open(db, data_dir, None, HashMap::new()).await?;
        let inner = Arc::into_inner(open.inner).expect("nothing else has it yet");
        Ok(Self {
            inner: Arc::new(Inner {
                canned: true,
                ..inner
            }),
        })
    }

    /// Adds a module's pack, reads its setting, and gets any chosen part
    /// that isn't here in the background. Registering a pack again, as a
    /// module does each time it starts, keeps the first.
    pub async fn register(&self, pack: &'static Pack) -> Result<watch::Receiver<Status>, Error> {
        if let Some(entry) = self.entry(pack.id) {
            return Ok(entry.status.subscribe());
        }
        let id = pack.id;
        let kept = self
            .inner
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT parts FROM packs_chosen WHERE pack = ?1",
                    [id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(Error::from)
            })
            .await?;
        // A part a later release dropped is left out.
        let parts = if self.inner.canned {
            let folder = self.inner.dir.join(pack.id);
            chosen(
                pack,
                pack.parts
                    .iter()
                    .filter(|part| folder.join(part.id).is_dir()),
            )
        } else {
            kept.map(|kept| chosen(pack, kept.split(',').filter_map(|id| pack.part(id))))
                .unwrap_or_default()
        };
        let ready = parts
            .iter()
            .copied()
            .filter(|id| self.is_whole(pack, pack.part(id).expect("a chosen part")))
            .collect::<Vec<_>>();
        let state = if parts.is_empty() {
            State::Off
        } else if ready.len() == parts.len() {
            State::Ready
        } else {
            State::Preparing { done: 0, total: 0 }
        };
        let (status, receiver) = watch::channel(Status {
            parts,
            state,
            ready,
        });
        let entry = Arc::new(Entry {
            pack,
            status,
            choice: AtomicU64::new(0),
            choosing: Mutex::new(()),
            preparing: Mutex::new(()),
        });
        let entry = {
            let mut packs = self.inner.packs.lock().expect("packs lock");
            packs.entry(pack.id).or_insert(entry).clone()
        };
        let this = self.clone();
        let prepared = entry.clone();
        tokio::spawn(async move { this.prepare(&prepared, 0).await });
        Ok(receiver)
    }

    fn entry(&self, pack: &str) -> Option<Arc<Entry>> {
        self.inner
            .packs
            .lock()
            .expect("packs lock")
            .get(pack)
            .cloned()
    }

    /// A registered pack's setting and how it's doing, which changes as
    /// parts download.
    pub fn status(&self, pack: &str) -> Option<watch::Receiver<Status>> {
        self.entry(pack).map(|entry| entry.status.subscribe())
    }

    /// The registered packs, by ID.
    pub fn registered(&self) -> Vec<&'static Pack> {
        let packs = self.inner.packs.lock().expect("packs lock");
        let mut registered: Vec<_> = packs.values().map(|entry| entry.pack).collect();
        registered.sort_by_key(|pack| pack.id);
        registered
    }

    /// Where a pack's archives come from: its release, or the folder given
    /// for it in its place.
    pub fn url(&self, pack: &Pack) -> String {
        self.inner
            .urls
            .get(pack.id)
            .cloned()
            .unwrap_or_else(|| pack.url.to_owned())
    }

    /// The folder of a part's files, while the part is ready.
    pub fn folder(&self, pack: &str, part: &str) -> Option<PathBuf> {
        if self.inner.canned {
            // A test may add a part's files at any time.
            let folder = self.inner.dir.join(pack).join(part);
            return folder.is_dir().then_some(folder);
        }
        let entry = self.entry(pack)?;
        let ready = entry.status.borrow().ready.contains(&part);
        ready.then(|| self.inner.dir.join(pack).join(part))
    }

    /// Turns a pack on with `parts` and the parts that always come, or off
    /// with none. New parts download in the background; parts no longer
    /// chosen are removed.
    pub async fn set(&self, pack: &str, parts: Option<&[&str]>) -> Result<(), Error> {
        let entry = self
            .entry(pack)
            .ok_or_else(|| Error::UnknownPack(pack.to_owned()))?;
        let mut picked = Vec::new();
        for id in parts.unwrap_or_default() {
            picked.push(
                entry
                    .pack
                    .part(id)
                    .ok_or_else(|| Error::UnknownPart((*id).to_owned()))?,
            );
        }
        let parts = if parts.is_some() {
            chosen(entry.pack, picked.into_iter())
        } else {
            Vec::new()
        };
        let _choosing = entry.choosing.lock().await;
        let choice = entry.choice.fetch_add(1, Ordering::SeqCst) + 1;
        let id = entry.pack.id;
        let kept = parts.join(",");
        let on = !parts.is_empty();
        self.inner
            .db
            .write(move |tx| {
                if on {
                    tx.execute(
                        "INSERT INTO packs_chosen (pack, parts) VALUES (?1, ?2)
                         ON CONFLICT (pack) DO UPDATE SET parts = excluded.parts",
                        (id, &kept),
                    )?;
                } else {
                    tx.execute("DELETE FROM packs_chosen WHERE pack = ?1", [id])?;
                }
                Ok::<_, Error>(())
            })
            .await?;
        entry.status.send_modify(|status| {
            status.ready.retain(|ready| parts.contains(ready));
            status.state = if parts.is_empty() {
                State::Off
            } else if status.ready.len() == parts.len() {
                State::Ready
            } else {
                State::Preparing { done: 0, total: 0 }
            };
            status.parts = parts;
        });
        // Parts no longer chosen go now, not after a download under way.
        let keep: Vec<&'static Part> = entry
            .status
            .borrow()
            .parts
            .iter()
            .filter_map(|id| entry.pack.part(id))
            .collect();
        self.keep_only(entry.pack, &keep);
        drop(_choosing);
        let this = self.clone();
        tokio::spawn(async move { this.prepare(&entry, choice).await });
        Ok(())
    }

    /// Gets every chosen part that isn't here, whole, then removes the
    /// parts that aren't chosen.
    async fn prepare(&self, entry: &Entry, choice: u64) {
        let _preparing = entry.preparing.lock().await;
        if entry.choice.load(Ordering::SeqCst) != choice {
            return;
        }
        let pack = entry.pack;
        let parts: Vec<&'static Part> = entry
            .status
            .borrow()
            .parts
            .iter()
            .filter_map(|id| pack.part(id))
            .collect();
        self.keep_only(pack, &parts);
        let missing: Vec<&'static Part> = parts
            .iter()
            .copied()
            .filter(|part| !self.is_whole(pack, part))
            .collect();
        let total = missing.iter().map(|part| part.size()).sum();
        let mut done = 0;
        for part in missing {
            if let Err(problem) = self.fetch(entry, part, choice, done, total).await {
                tracing::warn!(pack = pack.id, part = part.id, %problem, "couldn't get a pack's part");
                update(entry, choice, |status| {
                    status.state = State::Failed(problem);
                });
                return;
            }
            done += part.size();
            update(entry, choice, |status| {
                if !status.ready.contains(&part.id) {
                    status.ready.push(part.id);
                }
            });
        }
        update(entry, choice, |status| {
            status.state = if status.parts.is_empty() {
                State::Off
            } else {
                State::Ready
            };
        });
    }

    /// Downloads a part's archives, checks them, and unpacks them into a
    /// folder beside the part's, which takes its place once they're all
    /// there.
    async fn fetch(
        &self,
        entry: &Entry,
        part: &'static Part,
        choice: u64,
        before: u64,
        total: u64,
    ) -> Result<(), String> {
        let pack = entry.pack;
        let folder = self.inner.dir.join(pack.id);
        let unpacking = folder.join(format!("{}.unpacking", part.id));
        let _ = std::fs::remove_dir_all(&unpacking);
        std::fs::create_dir_all(&unpacking)
            .map_err(|err| format!("Accordion couldn't make a folder for the pack ({err})"))?;
        let Some(download) = &self.inner.download else {
            return Err(format!("this server can't download the {} pack", pack.id));
        };
        let url = self.url(pack);
        let mut done = before;
        for archive in part.archives {
            let file = folder.join(format!("{}.part", archive.name));
            let progress = |bytes: u64| {
                update(entry, choice, |status| {
                    status.state = State::Preparing {
                        done: done + bytes,
                        total,
                    };
                });
            };
            let hash = download
                .download(
                    &format!("{url}/{}", archive.name),
                    &file,
                    archive.size,
                    &progress,
                )
                .await;
            let checked = match hash {
                Ok(hash) if hex(&hash) == archive.sha256 => Ok(()),
                Ok(_) => Err(format!(
                    "the downloaded {} isn't the file Accordion expects, so it wasn't used",
                    archive.name
                )),
                Err(problem) => Err(problem),
            };
            let unpacked = match checked {
                Ok(()) => {
                    let (file, into) = (file.clone(), unpacking.clone());
                    tokio::task::spawn_blocking(move || unpack(&file, &into))
                        .await
                        .map_err(|err| err.to_string())
                        .and_then(|unpacked| unpacked)
                        .map_err(|problem| {
                            format!("Accordion couldn't unpack {} ({problem})", archive.name)
                        })
                }
                Err(problem) => Err(problem),
            };
            let _ = std::fs::remove_file(&file);
            if let Err(problem) = unpacked {
                let _ = std::fs::remove_dir_all(&unpacking);
                return Err(problem);
            }
            done += archive.size;
            if entry.choice.load(Ordering::SeqCst) != choice {
                let _ = std::fs::remove_dir_all(&unpacking);
                return Err("the setting changed".to_owned());
            }
        }
        let keep = || -> io::Result<()> {
            std::fs::write(unpacking.join(VERSION), part.version())?;
            let to = folder.join(part.id);
            if to.exists() {
                std::fs::remove_dir_all(&to)?;
            }
            std::fs::rename(&unpacking, &to)
        };
        keep().map_err(|err| format!("Accordion couldn't keep the pack's files ({err})"))
    }

    /// Whether a part's folder holds what this release's archives unpack
    /// to, as recorded when they were unpacked.
    fn is_whole(&self, pack: &Pack, part: &Part) -> bool {
        if self.inner.canned {
            return self.inner.dir.join(pack.id).join(part.id).is_dir();
        }
        let recorded = self.inner.dir.join(pack.id).join(part.id).join(VERSION);
        std::fs::read_to_string(recorded).is_ok_and(|version| version == part.version())
    }

    /// Removes everything in the pack's folder but `keep`'s folders.
    fn keep_only(&self, pack: &Pack, keep: &[&Part]) {
        let Ok(entries) = std::fs::read_dir(self.inner.dir.join(pack.id)) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if keep.iter().any(|part| name.to_str() == Some(part.id)) {
                continue;
            }
            let path = entry.path();
            let removed = if path.is_dir() {
                std::fs::remove_dir_all(&path)
            } else {
                std::fs::remove_file(&path)
            };
            if let Err(err) = removed {
                tracing::warn!(%err, file = ?name, "couldn't remove a pack's files");
            }
        }
    }
}

/// The file in a part's folder that says which archives it came from.
const VERSION: &str = ".version";

/// The parts that always come, then `picked`, in the pack's order.
fn chosen(pack: &Pack, picked: impl Iterator<Item = &'static Part>) -> Vec<&'static str> {
    let picked: Vec<_> = picked.map(|part| part.id).collect();
    if picked.is_empty() {
        return Vec::new();
    }
    pack.parts
        .iter()
        .filter(|part| part.always || picked.contains(&part.id))
        .map(|part| part.id)
        .collect()
}

/// Changes a pack's status, unless the setting changed since `choice`.
fn update(entry: &Entry, choice: u64, change: impl FnOnce(&mut Status)) {
    if entry.choice.load(Ordering::SeqCst) != choice {
        return;
    }
    entry.status.send_modify(change);
}

/// Unpacks the tar archive at `file` into the folder `into`: only folders
/// and regular files with plain names.
fn unpack(file: &Path, into: &Path) -> Result<(), String> {
    let size = std::fs::metadata(file)
        .map_err(|err| err.to_string())?
        .len();
    let opened = std::fs::File::open(file).map_err(|err| err.to_string())?;
    let mut archive = tar::Archive::new(opened);
    let mut unpacked = 0u64;
    let entries = archive.entries().map_err(|err| err.to_string())?;
    for (count, entry) in entries.enumerate() {
        if count >= MAX_ENTRIES {
            return Err(format!("it has more than {MAX_ENTRIES} entries"));
        }
        let mut entry = entry.map_err(|err| err.to_string())?;
        let path = entry.path().map_err(|err| err.to_string())?.into_owned();
        let Some(relative) = plain(&path) else {
            return Err(format!(
                "it holds {}, which isn't a plain name",
                path.display()
            ));
        };
        let to = into.join(&relative);
        match entry.header().entry_type() {
            tar::EntryType::Directory => {
                std::fs::create_dir_all(&to).map_err(|err| err.to_string())?;
            }
            tar::EntryType::Regular => {
                unpacked += entry.size();
                // Tar adds to its files, so they're never bigger than it.
                if unpacked > size {
                    return Err("its files are bigger than it".to_owned());
                }
                if let Some(parent) = to.parent() {
                    std::fs::create_dir_all(parent).map_err(|err| err.to_string())?;
                }
                let mut written = std::fs::File::create_new(&to).map_err(|err| err.to_string())?;
                let length = entry.size();
                io::copy(&mut (&mut entry).take(length), &mut written)
                    .map_err(|err| err.to_string())?;
            }
            other => {
                return Err(format!(
                    "it holds {}, which is a {other:?}, not a file",
                    path.display()
                ));
            }
        }
    }
    Ok(())
}

/// `path` if every part of it is a plain name: letters, digits, dots,
/// dashes, and underscores, not starting with a dot.
fn plain(path: &Path) -> Option<PathBuf> {
    let mut plain = PathBuf::new();
    for component in path.components() {
        let Component::Normal(name) = component else {
            return None;
        };
        let name = name.to_str()?;
        let allowed = !name.is_empty()
            && !name.starts_with('.')
            && name.len() <= 128
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte));
        if !allowed {
            return None;
        }
        plain.push(name);
    }
    (!plain.as_os_str().is_empty()).then_some(plain)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_names_are_unpacked() {
        assert_eq!(
            plain(Path::new("poppins/latin-400-normal.woff2")),
            Some(PathBuf::from("poppins/latin-400-normal.woff2"))
        );
        assert_eq!(
            plain(Path::new("faces.json")),
            Some(PathBuf::from("faces.json"))
        );
        for bad in [
            "../x",
            "/etc/passwd",
            "a/../b",
            ".version",
            "a/.hidden",
            "a b",
            "",
            "./a",
        ] {
            assert_eq!(plain(Path::new(bad)), None, "{bad}");
        }
    }
}
