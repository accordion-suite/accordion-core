//! Packs (decision 43): downloading the parts an admin chooses, checking
//! and unpacking them, keeping them across restarts, and removing parts no
//! longer chosen.

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use accordion_core::db::Database;
use accordion_core::packs::{Archive, Pack, Packs, Part, State, Status};
use accordion_core::transcripts::Download;
use sha2::{Digest, Sha256};
use tokio::sync::watch;

/// Downloads from a folder on disk, by the file name at the end of the
/// web address, counting downloads.
struct FromFolder {
    folder: PathBuf,
    downloads: AtomicUsize,
}

impl Download for FromFolder {
    fn download<'a>(
        &'a self,
        url: &'a str,
        to: &'a Path,
        limit: u64,
        progress: &'a (dyn Fn(u64) + Send + Sync),
    ) -> Pin<Box<dyn Future<Output = Result<[u8; 32], String>> + Send + 'a>> {
        Box::pin(async move {
            self.downloads.fetch_add(1, Ordering::SeqCst);
            let name = url.rsplit('/').next().unwrap();
            let bytes = std::fs::read(self.folder.join(name)).map_err(|err| err.to_string())?;
            if bytes.len() as u64 > limit {
                return Err("too big".to_owned());
            }
            std::fs::write(to, &bytes).map_err(|err| err.to_string())?;
            progress(bytes.len() as u64);
            Ok(Sha256::digest(&bytes).into())
        })
    }
}

/// A tar archive of `files`, by path.
fn archive(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (path, bytes) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_entry_type(tar::EntryType::Regular);
        // Written by hand, since the builder refuses some of the names
        // these tests need.
        let name = &mut header.as_old_mut().name;
        name[..path.len()].copy_from_slice(path.as_bytes());
        header.set_cksum();
        builder.append(&header, *bytes).unwrap();
    }
    builder.into_inner().unwrap()
}

/// Saves `bytes` as `name` in `folder`, and describes it.
fn release(folder: &Path, name: &'static str, bytes: &[u8]) -> Archive {
    std::fs::write(folder.join(name), bytes).unwrap();
    let sha256: String = Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Archive {
        name,
        size: bytes.len() as u64,
        sha256: sha256.leak(),
    }
}

fn pack(id: &'static str, parts: Vec<Part>) -> &'static Pack {
    Box::leak(Box::new(Pack {
        id,
        url: "https://example.com/releases/download/test-pack-1",
        parts: parts.leak(),
    }))
}

fn part(id: &'static str, always: bool, archives: Vec<Archive>) -> Part {
    Part {
        id,
        always,
        archives: archives.leak(),
    }
}

async fn open(data: &Path, download: &Arc<FromFolder>) -> Packs {
    let db = Database::open(&data.join("accordion.db")).unwrap();
    Packs::open(
        db,
        data,
        Some(download.clone() as Arc<dyn Download>),
        HashMap::new(),
    )
    .await
    .unwrap()
}

/// Waits until the status isn't preparing, and returns it.
async fn settled(status: &mut watch::Receiver<Status>) -> Status {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            {
                let now = status.borrow_and_update();
                if !matches!(now.state, State::Preparing { .. }) {
                    return now.clone();
                }
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .expect("the pack didn't settle")
}

#[tokio::test]
async fn chosen_parts_download_stay_after_a_restart_and_go_when_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let releases = dir.path().join("release");
    let data = dir.path().join("data");
    std::fs::create_dir_all(&releases).unwrap();
    std::fs::create_dir_all(&data).unwrap();
    let latin_1 = archive(&[
        ("faces.json", b"[1]"),
        ("poppins/latin-400-normal.woff2", b"latin"),
    ]);
    let latin_2 = archive(&[("roboto-slab/latin-wght-normal.woff2", b"slab")]);
    let cyrillic = archive(&[("poppins/cyrillic-400-normal.woff2", b"cyrillic")]);
    let greek = archive(&[("poppins/greek-400-normal.woff2", b"greek")]);
    let pack = pack(
        "fonts",
        vec![
            part(
                "latin",
                true,
                vec![
                    release(&releases, "fonts-latin-1.tar", &latin_1),
                    release(&releases, "fonts-latin-2.tar", &latin_2),
                ],
            ),
            part(
                "cyrillic",
                false,
                vec![release(&releases, "fonts-cyrillic-1.tar", &cyrillic)],
            ),
            part(
                "greek",
                false,
                vec![release(&releases, "fonts-greek-1.tar", &greek)],
            ),
        ],
    );
    let download = Arc::new(FromFolder {
        folder: releases.clone(),
        downloads: AtomicUsize::new(0),
    });

    // Off until an admin turns it on.
    let packs = open(&data, &download).await;
    let mut status = packs.register(pack).await.unwrap();
    assert_eq!(settled(&mut status).await.state, State::Off);
    assert_eq!(packs.folder("fonts", "latin"), None);

    // Choosing Cyrillic brings Latin, which always comes.
    packs.set("fonts", Some(&["cyrillic"])).await.unwrap();
    let now = settled(&mut status).await;
    assert_eq!(now.state, State::Ready);
    assert_eq!(now.parts, ["latin", "cyrillic"]);
    assert_eq!(download.downloads.load(Ordering::SeqCst), 3);
    let latin = packs.folder("fonts", "latin").unwrap();
    assert_eq!(std::fs::read(latin.join("faces.json")).unwrap(), b"[1]");
    assert_eq!(
        std::fs::read(latin.join("roboto-slab/latin-wght-normal.woff2")).unwrap(),
        b"slab"
    );
    let cyrillic = packs.folder("fonts", "cyrillic").unwrap();
    assert!(cyrillic.join("poppins/cyrillic-400-normal.woff2").is_file());
    assert_eq!(packs.folder("fonts", "greek"), None);
    // Nothing is left from downloading.
    let mut left: Vec<_> = std::fs::read_dir(data.join("cache/packs/fonts"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    left.sort();
    assert_eq!(left, ["cyrillic", "latin"]);

    // A restart finds the parts whole and downloads nothing.
    drop(packs);
    let packs = open(&data, &download).await;
    let mut status = packs.register(pack).await.unwrap();
    let now = settled(&mut status).await;
    assert_eq!(now.state, State::Ready);
    assert_eq!(now.ready, ["latin", "cyrillic"]);
    assert_eq!(download.downloads.load(Ordering::SeqCst), 3);

    // Choosing Greek in its place removes Cyrillic.
    packs.set("fonts", Some(&["latin", "greek"])).await.unwrap();
    let now = settled(&mut status).await;
    assert_eq!(now.parts, ["latin", "greek"]);
    assert_eq!(now.state, State::Ready);
    assert_eq!(download.downloads.load(Ordering::SeqCst), 4);
    assert!(!cyrillic.exists());
    assert_eq!(packs.folder("fonts", "cyrillic"), None);

    // Unknown parts and packs are refused, and change nothing.
    assert!(packs.set("fonts", Some(&["klingon"])).await.is_err());
    assert!(packs.set("sounds", None).await.is_err());
    assert_eq!(status.borrow().parts, ["latin", "greek"]);

    // Off removes every file.
    packs.set("fonts", None).await.unwrap();
    let now = settled(&mut status).await;
    assert_eq!(now.state, State::Off);
    assert!(now.parts.is_empty() && now.ready.is_empty());
    let left = std::fs::read_dir(data.join("cache/packs/fonts"))
        .unwrap()
        .count();
    assert_eq!(left, 0);
}

#[tokio::test]
async fn wrong_or_unsafe_archives_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let releases = dir.path().join("release");
    let data = dir.path().join("data");
    std::fs::create_dir_all(&releases).unwrap();
    std::fs::create_dir_all(&data).unwrap();
    let good = archive(&[("a.woff2", b"a")]);
    let mut wrong = release(&releases, "wrong.tar", &good);
    // The release has another file than the one this program knows.
    wrong.sha256 = "00".repeat(32).leak();
    let escaping = archive(&[("ok.woff2", b"ok"), ("../escaped", b"out")]);
    let hidden = archive(&[(".version", b"forged")]);
    let pack = pack(
        "fonts",
        vec![
            part("latin", true, vec![release(&releases, "good.tar", &good)]),
            part("wrong", false, vec![wrong]),
            part(
                "escaping",
                false,
                vec![release(&releases, "escaping.tar", &escaping)],
            ),
            part(
                "hidden",
                false,
                vec![release(&releases, "hidden.tar", &hidden)],
            ),
        ],
    );
    let download = Arc::new(FromFolder {
        folder: releases.clone(),
        downloads: AtomicUsize::new(0),
    });
    let packs = open(&data, &download).await;
    let mut status = packs.register(pack).await.unwrap();

    for (part, problem) in [
        ("wrong", "isn't the file Accordion expects"),
        ("escaping", "../escaped, which isn't a plain name"),
        ("hidden", ".version, which isn't a plain name"),
    ] {
        packs.set("fonts", Some(&[part])).await.unwrap();
        let now = settled(&mut status).await;
        let State::Failed(failed) = &now.state else {
            panic!("{part}: {:?}", now.state);
        };
        assert!(failed.contains(problem), "{part}: {failed}");
        // Latin, which came first, is ready; the bad part never is.
        assert_eq!(now.ready, ["latin"], "{part}");
        assert_eq!(packs.folder("fonts", part), None);
        assert!(!data.join("cache/packs/fonts").join(part).exists());
    }
    assert!(!data.join("cache/packs/escaped").exists());
    assert!(!data.join("cache/packs/fonts/escaped").exists());
}
