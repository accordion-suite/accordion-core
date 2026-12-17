//! Stores files and folders, and checks the plain view on disk.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use accordion_core::db::Database;
use accordion_core::events::{Actor, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{
    Dates, Error, Found, Hit, ItemKind, LeaveFiles, LinkChange, Only, Search, Storage,
};
use accordion_core::texts::Words;
use accordion_types::{Role, UserId};
use tokio::io::AsyncReadExt;

struct Server {
    dir: tempfile::TempDir,
    storage: Storage,
    identity: Identity,
}

impl Server {
    fn view(&self) -> PathBuf {
        self.dir.path().join("storage").join("files")
    }

    async fn user(&self, username: &str) -> UserId {
        self.identity
            .create_user(NewUser {
                username: username.into(),
                display_name: username.into(),
                role: Role::User,
                password: "correct horse".into(),
            })
            .await
            .unwrap()
            .id
    }
}

async fn start() -> Server {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db, identity.clone(), &dir.path().join("storage"))
        .await
        .unwrap();
    Server {
        dir,
        storage,
        identity,
    }
}

async fn read(storage: &Storage, id: accordion_types::ItemId) -> String {
    let mut text = String::new();
    storage
        .open_file(id)
        .await
        .unwrap()
        .read_to_string(&mut text)
        .await
        .unwrap();
    text
}

fn blob_count(dir: &Path) -> usize {
    walk(&dir.join("storage").join("blobs"))
}

fn walk(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                walk(&entry.path())
            } else {
                1
            }
        })
        .sum()
}

#[tokio::test]
async fn stores_files_and_shows_them_by_name() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    assert_eq!(server.storage.top_folder(alex).await.unwrap(), top);

    let documents = server
        .storage
        .create_folder(top, "Documents")
        .await
        .unwrap();
    let report = server
        .storage
        .write_file(documents.id, "Report: 2026 ✓.txt", &b"hello"[..])
        .await
        .unwrap();
    assert!(matches!(report.kind, ItemKind::File { blob, .. } if blob.size == 5));
    assert_eq!(read(&server.storage, report.id).await, "hello");

    let children = server.storage.children(documents.id).await.unwrap();
    assert_eq!(children, std::slice::from_ref(&report));

    let shown = server
        .view()
        .join("alex/My Drive/Documents/Report: 2026 ✓.txt");
    assert_eq!(std::fs::read_to_string(&shown).unwrap(), "hello");
}

#[tokio::test]
async fn counts_the_space_each_file_takes() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    server.storage.create_folder(top, "Empty").await.unwrap();
    server
        .storage
        .write_file(top, "notes.txt", &b"first"[..])
        .await
        .unwrap();
    server
        .storage
        .write_file(top, "notes.txt", &b"second!"[..])
        .await
        .unwrap();
    let old = server
        .storage
        .write_file(top, "old.jpg", &b"old"[..])
        .await
        .unwrap();
    server.storage.delete(old.id).await.unwrap();

    // Every version and the trash count, as they do toward the total, and
    // folders take no space of their own.
    let mut files = server.storage.space_by_file(alex).await.unwrap();
    files.sort_by(|a, b| a.name.cmp(&b.name));
    let files: Vec<_> = files.iter().map(|f| (f.name.as_str(), f.bytes)).collect();
    assert_eq!(files, [("notes.txt", 12), ("old.jpg", 3)]);
    assert_eq!(server.storage.usage(alex).await.unwrap().used, 15);
}

#[tokio::test]
async fn stores_identical_contents_once() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    for name in ["a.txt", "b.txt"] {
        server
            .storage
            .write_file(top, name, &b"same"[..])
            .await
            .unwrap();
    }
    assert_eq!(blob_count(server.dir.path()), 1);
    // The stored contents and both names in the view are one file on disk.
    let metadata = std::fs::metadata(server.view().join("alex/My Drive/a.txt")).unwrap();
    assert_eq!(metadata.nlink(), 3);
}

#[tokio::test]
async fn replaces_an_empty_version_instead_of_keeping_it() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    // As File Explorer saves a new file: empty first, then the contents.
    let file = server
        .storage
        .write_file(top, "photo.jpg", &b""[..])
        .await
        .unwrap();
    server
        .storage
        .write_file(top, "photo.jpg", &b"pixels"[..])
        .await
        .unwrap();
    let versions = server.storage.versions(file.id).await.unwrap();
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].number, 1);
    assert_eq!(read(&server.storage, file.id).await, "pixels");

    // Emptying a file keeps what it held before.
    server
        .storage
        .write_file(top, "photo.jpg", &b""[..])
        .await
        .unwrap();
    server
        .storage
        .write_file(top, "photo.jpg", &b"new pixels"[..])
        .await
        .unwrap();
    let versions = server.storage.versions(file.id).await.unwrap();
    assert_eq!(
        versions.iter().map(|v| v.number).collect::<Vec<_>>(),
        [2, 1]
    );
    assert_eq!(read(&server.storage, file.id).await, "new pixels");
}

#[tokio::test]
async fn groups_an_editing_sessions_saves_into_one_version() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let file = server
        .storage
        .write_file(top, "plan.txt", &b"plan"[..])
        .await
        .unwrap();
    let hash = |item: &accordion_core::storage::Item| match item.kind {
        ItemKind::File { blob, .. } => blob.hash,
        ItemKind::Folder => panic!("a file"),
    };
    let versions = |storage: Storage| async move { storage.versions(file.id).await.unwrap() };
    let session = uuid::Uuid::from_u128(1);

    // A session's first save is a version, and its next saves replace it.
    let saved = server
        .storage
        .write_edit(file.id, hash(&file), session, &[], &b"plan A"[..])
        .await
        .unwrap();
    let saved = server
        .storage
        .write_edit(file.id, hash(&saved), session, &[], &b"plan AB"[..])
        .await
        .unwrap();
    assert_eq!(read(&server.storage, file.id).await, "plan AB");
    assert_eq!(versions(server.storage.clone()).await.len(), 2);

    // A save from elsewhere is a version of its own, and the session's next
    // save starts another.
    let elsewhere = server
        .storage
        .write_version(file.id, hash(&saved), &b"plan ABC"[..])
        .await
        .unwrap();
    let saved = server
        .storage
        .write_edit(file.id, hash(&elsewhere), session, &[], &b"plan ABCD"[..])
        .await
        .unwrap();
    assert_eq!(versions(server.storage.clone()).await.len(), 4);

    // Another session starts its own.
    let other = uuid::Uuid::from_u128(2);
    let saved = server
        .storage
        .write_edit(file.id, hash(&saved), other, &[], &b"plan ABCDE"[..])
        .await
        .unwrap();
    assert_eq!(versions(server.storage.clone()).await.len(), 5);

    // After 30 minutes, the same session starts a new version.
    let db = rusqlite::Connection::open(server.dir.path().join("accordion.db")).unwrap();
    db.execute(
        "UPDATE storage_versions SET edit_started_at = '2020-01-01T00:00:00.000Z'",
        [],
    )
    .unwrap();
    let saved = server
        .storage
        .write_edit(file.id, hash(&saved), other, &[], &b"plan ABCDEF"[..])
        .await
        .unwrap();
    assert_eq!(versions(server.storage.clone()).await.len(), 6);

    // A stale base is refused, as with any version.
    let stale = server
        .storage
        .write_edit(file.id, hash(&file), other, &[], &b"old"[..])
        .await;
    assert!(matches!(stale, Err(Error::Changed)));
    assert_eq!(
        hash(&server.storage.item(file.id).await.unwrap().unwrap()),
        hash(&saved)
    );
}

#[tokio::test]
async fn records_who_made_each_version() {
    let server = start().await;
    let alex = server.user("alex").await;
    let sam = server.user("sam").await;
    let dana = server.user("dana").await;
    let by = |user| server.storage.acting_as(Actor::person(user, Via::Web));
    let top = server.storage.top_folder(alex).await.unwrap();
    let hash = |item: &accordion_core::storage::Item| match item.kind {
        ItemKind::File { blob, .. } => blob.hash,
        ItemKind::Folder => panic!("a file"),
    };
    let people = |storage: Storage, id| async move {
        storage
            .versions(id)
            .await
            .unwrap()
            .into_iter()
            .map(|version| version.people)
            .collect::<Vec<_>>()
    };

    let file = by(alex)
        .write_file(top, "plan.txt", &b"plan"[..])
        .await
        .unwrap();
    let saved = by(sam)
        .write_version(file.id, hash(&file), &b"plan B"[..])
        .await
        .unwrap();
    // A co-editing save names everyone who edited, in the order they did,
    // and the saver.
    let session = uuid::Uuid::from_u128(1);
    let saved = by(alex)
        .write_edit(file.id, hash(&saved), session, &[sam, alex], &b"plan C"[..])
        .await
        .unwrap();
    // The session's next save replaces its version, and adds its people.
    by(sam)
        .write_edit(file.id, hash(&saved), session, &[dana], &b"plan D"[..])
        .await
        .unwrap();
    assert_eq!(
        people(server.storage.clone(), file.id).await,
        [vec![sam, alex, dana], vec![sam], vec![alex]]
    );

    // A restore names who restored it, the server names no one, and
    // neither does a save from somewhere else, with its own dates.
    let first = server.storage.versions(file.id).await.unwrap()[2].id;
    by(dana).restore_version(file.id, first).await.unwrap();
    let saved = server.storage.item(file.id).await.unwrap().unwrap();
    let saved = server
        .storage
        .write_version(file.id, hash(&saved), &b"plan E"[..])
        .await
        .unwrap();
    assert_ne!(hash(&saved), hash(&file));
    by(alex)
        .write_file_dated(
            top,
            "plan.txt",
            &b"plan F"[..],
            Dates {
                created: day(1),
                modified: day(2),
            },
        )
        .await
        .unwrap();
    let people = people(server.storage.clone(), file.id).await;
    assert_eq!(people[..3], [vec![], vec![], vec![dana]]);
}

#[tokio::test]
async fn names_versions() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let file = server
        .storage
        .write_file(top, "plan.txt", &b"plan"[..])
        .await
        .unwrap();
    let hash = |item: &accordion_core::storage::Item| match item.kind {
        ItemKind::File { blob, .. } => blob.hash,
        ItemKind::Folder => panic!("a file"),
    };
    let session = uuid::Uuid::from_u128(1);
    let saved = server
        .storage
        .write_edit(file.id, hash(&file), session, &[], &b"plan A"[..])
        .await
        .unwrap();
    let current = server.storage.versions(file.id).await.unwrap()[0].id;

    // Names are trimmed, and an empty one removes the name.
    let named = server
        .storage
        .name_version(file.id, current, Some("  Sent to Sam "))
        .await
        .unwrap();
    assert_eq!(named.name.as_deref(), Some("Sent to Sam"));
    let named = server
        .storage
        .name_version(file.id, current, Some(" "))
        .await
        .unwrap();
    assert_eq!(named.name, None);
    let long = "é".repeat(100);
    let named = server
        .storage
        .name_version(file.id, current, Some(&long))
        .await
        .unwrap();
    assert_eq!(named.name.as_deref(), Some(long.as_str()));
    for wrong in ["é".repeat(101), "Sent\nto Sam".into()] {
        assert!(matches!(
            server
                .storage
                .name_version(file.id, current, Some(&wrong))
                .await,
            Err(Error::InvalidVersionName)
        ));
    }
    assert!(matches!(
        server
            .storage
            .name_version(file.id, accordion_types::VersionId::generate(), None)
            .await,
        Err(Error::NotFound)
    ));

    // The session's next save doesn't replace a named version.
    server
        .storage
        .write_edit(file.id, hash(&saved), session, &[], &b"plan AB"[..])
        .await
        .unwrap();
    let versions = server.storage.versions(file.id).await.unwrap();
    assert_eq!(versions.len(), 3);
    assert_eq!(versions[1].id, current);
    assert_eq!(versions[1].name.as_deref(), Some(long.as_str()));
    let mut old = String::new();
    server
        .storage
        .open_version(file.id, current)
        .await
        .unwrap()
        .read_to_string(&mut old)
        .await
        .unwrap();
    assert_eq!(old, "plan A");

    // A file in the trash can't have its versions named.
    server.storage.delete(file.id).await.unwrap();
    assert!(matches!(
        server.storage.name_version(file.id, current, None).await,
        Err(Error::InTrash)
    ));
}

#[tokio::test]
async fn keeps_every_version() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let first = server
        .storage
        .write_file(top, "notes.md", &b"first"[..])
        .await
        .unwrap();
    let second = server
        .storage
        .write_file(top, "notes.md", &b"second"[..])
        .await
        .unwrap();
    assert_eq!(first.id, second.id);
    assert_eq!(read(&server.storage, first.id).await, "second");

    let versions = server.storage.versions(first.id).await.unwrap();
    assert_eq!(
        versions.iter().map(|v| v.number).collect::<Vec<_>>(),
        [2, 1]
    );
    let mut old = String::new();
    server
        .storage
        .open_version(first.id, versions[1].id)
        .await
        .unwrap()
        .read_to_string(&mut old)
        .await
        .unwrap();
    assert_eq!(old, "first");

    server
        .storage
        .restore_version(first.id, versions[1].id)
        .await
        .unwrap();
    assert_eq!(read(&server.storage, first.id).await, "first");
    assert_eq!(server.storage.versions(first.id).await.unwrap().len(), 3);
    let shown = server.view().join("alex/My Drive/notes.md");
    assert_eq!(std::fs::read_to_string(shown).unwrap(), "first");
}

/// A time `days` after January 1, 2020, as an import would read it.
fn day(days: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(1_577_836_800 + days * 86_400)
}

#[tokio::test]
async fn keeps_dates_from_somewhere_else() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();

    let folder = server
        .storage
        .create_folder_dated(
            top,
            "From Google Drive",
            Dates {
                created: day(1),
                modified: day(2),
            },
        )
        .await
        .unwrap();
    assert_eq!(folder.created_at, "2020-01-02T00:00:00.000Z");
    assert_eq!(folder.modified_at, "2020-01-03T00:00:00.000Z");

    // An older version first, then the current one, as an import brings a
    // file whose earlier version Google kept.
    let old = server
        .storage
        .create_file_dated(
            folder.id,
            "Budget.xlsx",
            &b"old"[..],
            Dates {
                created: day(10),
                modified: day(20),
            },
        )
        .await
        .unwrap();
    let file = server
        .storage
        .write_file_dated(
            folder.id,
            "Budget.xlsx",
            &b"new"[..],
            Dates {
                created: day(10),
                modified: day(30),
            },
        )
        .await
        .unwrap();
    assert_eq!(file.id, old.id);
    assert_eq!(file.created_at, "2020-01-11T00:00:00.000Z");
    assert_eq!(file.modified_at, "2020-01-31T00:00:00.000Z");
    let versions = server.storage.versions(file.id).await.unwrap();
    assert_eq!(
        versions
            .iter()
            .map(|v| (v.number, v.created_at.as_str()))
            .collect::<Vec<_>>(),
        [
            (2, "2020-01-31T00:00:00.000Z"),
            (1, "2020-01-21T00:00:00.000Z")
        ]
    );
    assert_eq!(read(&server.storage, file.id).await, "new");

    // A name that's taken is refused, as a plain new file's is.
    let taken = server
        .storage
        .create_file_dated(
            folder.id,
            "Budget.xlsx",
            &b"other"[..],
            Dates {
                created: day(1),
                modified: day(1),
            },
        )
        .await;
    assert!(matches!(taken, Err(Error::NameTaken { folder: false })));

    // A date in the future becomes now, so it doesn't stay at the top of
    // recent files. Saves without dates take the time of the save.
    let later = SystemTime::now() + Duration::from_secs(86_400 * 365);
    let before = server
        .storage
        .write_file(folder.id, "Before.txt", &b"1"[..])
        .await
        .unwrap();
    let future = server
        .storage
        .create_file_dated(
            folder.id,
            "Future.txt",
            &b"2"[..],
            Dates {
                created: later,
                modified: later,
            },
        )
        .await
        .unwrap();
    let after = server
        .storage
        .write_file(folder.id, "After.txt", &b"3"[..])
        .await
        .unwrap();
    assert!(before.modified_at <= future.modified_at && future.modified_at <= after.modified_at);
    assert!(before.created_at <= future.created_at && future.created_at <= after.created_at);
}

#[tokio::test]
async fn saves_an_edit_only_over_what_the_editor_opened() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    // A new empty file, as the web app's editor makes one.
    let file = server
        .storage
        .create_file(top, "list.txt", &b""[..])
        .await
        .unwrap();
    assert!(matches!(
        server
            .storage
            .create_file(top, "list.txt", &b"again"[..])
            .await,
        Err(Error::NameTaken { folder: false })
    ));
    let opened = hash(&file);

    // Two people open the empty file. The first to save wins.
    let saved = server
        .storage
        .write_version(file.id, opened, &b"milk"[..])
        .await
        .unwrap();
    assert!(matches!(
        server
            .storage
            .write_version(file.id, opened, &b"eggs"[..])
            .await,
        Err(Error::Changed)
    ));
    assert_eq!(read(&server.storage, file.id).await, "milk");

    // Saving again from what was saved works.
    server
        .storage
        .write_version(file.id, hash(&saved), &b"milk, eggs"[..])
        .await
        .unwrap();
    assert_eq!(read(&server.storage, file.id).await, "milk, eggs");

    // A renamed file still saves, but a file in the trash doesn't.
    let renamed = server
        .storage
        .move_item(file.id, top, "shopping.txt")
        .await
        .unwrap();
    let saved = server
        .storage
        .write_version(file.id, hash(&renamed), &b"bread"[..])
        .await
        .unwrap();
    assert_eq!(saved.name, "shopping.txt");
    server.storage.delete(file.id).await.unwrap();
    assert!(matches!(
        server
            .storage
            .write_version(file.id, hash(&saved), &b"jam"[..])
            .await,
        Err(Error::InTrash)
    ));
}

fn hash(file: &accordion_core::storage::Item) -> accordion_core::storage::ContentHash {
    match file.kind {
        ItemKind::File { blob, .. } => blob.hash,
        ItemKind::Folder => panic!("{} is a folder", file.name),
    }
}

#[tokio::test]
async fn renames_and_moves() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let photos = server.storage.create_folder(top, "Photos").await.unwrap();
    let trip = server
        .storage
        .create_folder(photos.id, "Trip")
        .await
        .unwrap();
    server
        .storage
        .write_file(trip.id, "beach.jpg", &b"jpeg"[..])
        .await
        .unwrap();
    let other = server.storage.create_folder(top, "Archive").await.unwrap();

    server
        .storage
        .move_item(trip.id, other.id, "Summer trip")
        .await
        .unwrap();
    let view = server.view();
    assert!(!view.join("alex/My Drive/Photos/Trip").exists());
    assert_eq!(
        std::fs::read(view.join("alex/My Drive/Archive/Summer trip/beach.jpg")).unwrap(),
        b"jpeg"
    );

    let err = server
        .storage
        .move_item(other.id, other.id, "Archive")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::MoveIntoItself));
    let summer = server.storage.children(other.id).await.unwrap()[0].id;
    let err = server
        .storage
        .move_item(other.id, summer, "Archive")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::MoveIntoItself));
    let err = server
        .storage
        .move_item(photos.id, top, "Archive")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NameTaken { folder: true }));
    assert_eq!(
        err.to_string(),
        "This folder already has a folder with that name. Choose a different name."
    );
    let err = server
        .storage
        .create_folder(summer, "beach.jpg")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NameTaken { folder: false }));
    assert_eq!(
        err.to_string(),
        "This folder already has a file with that name. Choose a different name."
    );
    let err = server
        .storage
        .move_item(top, top, "Mine")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::TopFolder));

    let sam = server.user("sam").await;
    let sams_top = server.storage.top_folder(sam).await.unwrap();
    let err = server
        .storage
        .move_item(photos.id, sams_top, "Photos")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::DifferentOwner));
}

#[tokio::test]
async fn deletes_to_the_trash_and_restores() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let folder = server.storage.create_folder(top, "Taxes").await.unwrap();
    server
        .storage
        .write_file(folder.id, "2025.pdf", &b"pdf"[..])
        .await
        .unwrap();

    server.storage.delete(folder.id).await.unwrap();
    assert!(!server.view().join("alex/My Drive/Taxes").exists());
    assert!(server.storage.children(top).await.unwrap().is_empty());
    let trash = server.storage.trash(alex).await.unwrap();
    assert_eq!(trash.len(), 1);
    assert_eq!(trash[0].name, "Taxes");
    let err = server
        .storage
        .write_file(folder.id, "2026.pdf", &b"pdf"[..])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InTrash));

    // A new folder can take the deleted one's name, which then blocks the
    // restore until one of them is renamed.
    let replacement = server.storage.create_folder(top, "Taxes").await.unwrap();
    let err = server.storage.restore(folder.id).await.unwrap_err();
    assert!(matches!(err, Error::NameTaken { folder: true }));
    server.storage.delete(replacement.id).await.unwrap();

    server.storage.restore(folder.id).await.unwrap();
    assert_eq!(
        std::fs::read(server.view().join("alex/My Drive/Taxes/2025.pdf")).unwrap(),
        b"pdf"
    );
}

#[tokio::test]
async fn rebuilds_the_view_from_the_database() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    server
        .storage
        .write_file(top, "keep.txt", &b"keep"[..])
        .await
        .unwrap();
    let view = server.view();
    std::fs::remove_file(view.join("alex/My Drive/keep.txt")).unwrap();
    std::fs::write(view.join("alex/My Drive/stray.txt"), b"stray").unwrap();

    server.storage.rebuild_view().await.unwrap();
    assert_eq!(
        std::fs::read(view.join("alex/My Drive/keep.txt")).unwrap(),
        b"keep"
    );
    assert!(!view.join("alex/My Drive/stray.txt").exists());
}

#[tokio::test]
async fn refuses_names_the_view_cant_show() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    for name in ["", ".", "..", "a/b", "nul\0", &"x".repeat(256)] {
        let err = server.storage.create_folder(top, name).await.unwrap_err();
        assert!(matches!(err, Error::InvalidName), "{name:?}");
    }
    // 255 bytes is fine, even when some characters take several bytes.
    let long = format!("{}é", "x".repeat(253));
    assert_eq!(long.len(), 255);
    assert!(server.storage.create_folder(top, &long).await.is_ok());
}

#[tokio::test]
async fn finds_items_by_path() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let docs = server
        .storage
        .create_folder(top, "Documents")
        .await
        .unwrap();
    let report = server
        .storage
        .write_file(docs.id, "report.pdf", &b"pdf"[..])
        .await
        .unwrap();
    let find = |names: &[&str]| {
        server
            .storage
            .find(top, names.iter().map(|&name| name.to_owned()).collect())
    };

    assert_eq!(find(&[]).await.unwrap().unwrap().id, top);
    assert_eq!(find(&["Documents"]).await.unwrap().unwrap().id, docs.id);
    let found = find(&["Documents", "report.pdf"]).await.unwrap().unwrap();
    assert_eq!(found.id, report.id);
    for missing in [
        &["Photos"][..],
        &["Documents", "report.pdf", "page 1"],
        &["documents"],
    ] {
        assert_eq!(find(missing).await.unwrap(), None, "{missing:?}");
    }

    server.storage.delete(report.id).await.unwrap();
    assert_eq!(find(&["Documents", "report.pdf"]).await.unwrap(), None);
}

#[tokio::test]
async fn gives_a_removed_users_files_to_someone_else() {
    let server = start().await;
    let alex = server.user("alex").await;
    let sam = server.user("sam").await;
    let alex_top = server.storage.top_folder(alex).await.unwrap();
    server
        .storage
        .create_folder(alex_top, "Sam's files")
        .await
        .unwrap();
    let sam_top = server.storage.top_folder(sam).await.unwrap();
    let photos = server
        .storage
        .create_folder(sam_top, "Photos")
        .await
        .unwrap();
    let beach = server
        .storage
        .write_file(photos.id, "beach.jpg", &b"first"[..])
        .await
        .unwrap();
    server
        .storage
        .write_file(photos.id, "beach.jpg", &b"second"[..])
        .await
        .unwrap();
    let old = server
        .storage
        .write_file(sam_top, "old.txt", &b"old"[..])
        .await
        .unwrap();
    server.storage.delete(old.id).await.unwrap();
    server.storage.set_quota(sam, Some(1000)).await.unwrap();
    let upload = server.storage.start_upload(sam, 6).await.unwrap();
    let alex_before = server.storage.usage(alex).await.unwrap().used;

    // The database won't delete an account that still has files.
    assert!(server.identity.delete_member(sam).await.is_err());

    let folder = server
        .storage
        .remove_owner(
            sam,
            LeaveFiles::GiveTo {
                owner: alex,
                folder_name: "Sam's files".into(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(folder.name, "Sam's files (2)");
    assert_eq!(folder.owner, alex);
    assert_eq!(folder.parent, Some(alex_top));
    assert_eq!(server.storage.top_folder(alex).await.unwrap(), alex_top);

    // Everything arrives as it was: folders, versions, and the trash.
    let names: Vec<_> = server
        .storage
        .children(folder.id)
        .await
        .unwrap()
        .into_iter()
        .map(|item| (item.name, item.owner))
        .collect();
    assert_eq!(names, [("Photos".to_owned(), alex)]);
    assert_eq!(server.storage.versions(beach.id).await.unwrap().len(), 2);
    assert_eq!(read(&server.storage, beach.id).await, "second");
    let trash = server.storage.trash(alex).await.unwrap();
    assert_eq!(trash.len(), 1);
    assert_eq!(trash[0].name, "old.txt");
    server.storage.restore(old.id).await.unwrap();
    assert_eq!(
        server.storage.usage(alex).await.unwrap().used,
        alex_before + 14
    );
    assert_eq!(
        std::fs::read(
            server
                .view()
                .join("alex/My Drive/Sam's files (2)/Photos/beach.jpg")
        )
        .unwrap(),
        b"second"
    );
    assert!(!server.view().join("sam").exists());
    let err = server.storage.upload(upload.id).await.unwrap_err();
    assert!(matches!(err, Error::UploadNotFound));

    // Nothing refers to the account now, so it can go.
    server.identity.delete_member(sam).await.unwrap();
}

#[tokio::test]
async fn deletes_a_removed_users_files() {
    let server = start().await;
    let sam = server.user("sam").await;
    let top = server.storage.top_folder(sam).await.unwrap();
    let folder = server.storage.create_folder(top, "Taxes").await.unwrap();
    let file = server
        .storage
        .write_file(folder.id, "2025.pdf", &b"pdf"[..])
        .await
        .unwrap();

    let given = server
        .storage
        .remove_owner(sam, LeaveFiles::Delete)
        .await
        .unwrap();
    assert_eq!(given, None);
    assert_eq!(server.storage.item(file.id).await.unwrap(), None);
    assert!(!server.view().join("sam").exists());
    server.identity.delete_member(sam).await.unwrap();

    // Someone who never stored anything has nothing to move.
    let kim = server.user("kim").await;
    let given = server
        .storage
        .remove_owner(kim, LeaveFiles::Delete)
        .await
        .unwrap();
    assert_eq!(given, None);
    server.identity.delete_member(kim).await.unwrap();
}

#[tokio::test]
async fn checks_who_gets_a_removed_users_files() {
    let server = start().await;
    let alex = server.user("alex").await;
    let sam = server.user("sam").await;
    let top = server.storage.top_folder(sam).await.unwrap();
    server
        .storage
        .write_file(top, "notes.txt", &b"notes"[..])
        .await
        .unwrap();
    let give = |owner, folder_name: &str| LeaveFiles::GiveTo {
        owner,
        folder_name: folder_name.into(),
    };

    let err = server
        .storage
        .remove_owner(sam, give(sam, "Sam's files"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::GiveToSelf));
    let err = server
        .storage
        .remove_owner(sam, give(UserId::generate(), "Sam's files"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::UserNotFound));
    let err = server
        .storage
        .remove_owner(sam, give(alex, "Sam/Alex"))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidName));
    assert_eq!(server.storage.children(top).await.unwrap().len(), 1);

    // A name too long for the plain view is shortened, never cut partway
    // through a character.
    let long = "é".repeat(200);
    let folder = server
        .storage
        .remove_owner(sam, give(alex, &long))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(folder.name, "é".repeat(127));
}

#[tokio::test]
async fn follows_a_new_username_after_a_rebuild() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    server
        .storage
        .write_file(top, "keep.txt", &b"keep"[..])
        .await
        .unwrap();

    server
        .identity
        .rename_member(alex, "alexander", "Alexander")
        .await
        .unwrap();
    server.storage.rebuild_view().await.unwrap();
    assert_eq!(
        std::fs::read(server.view().join("alexander/My Drive/keep.txt")).unwrap(),
        b"keep"
    );
    assert!(!server.view().join("alex").exists());
}

/// Timestamps count milliseconds, so this keeps two changes in order.
async fn tick() {
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
}

fn found(hits: Vec<Hit>) -> Vec<Found> {
    hits.into_iter().map(|hit| hit.found).collect()
}

fn names(found: &[Found]) -> Vec<String> {
    found
        .iter()
        .map(|found| {
            [&found.folders[..], std::slice::from_ref(&found.item.name)]
                .concat()
                .join("/")
        })
        .collect()
}

#[tokio::test]
async fn lists_recent_files_outside_the_trash() {
    let server = start().await;
    let alex = server.user("alex").await;
    let sam = server.user("sam").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let trip = server.storage.create_folder(top, "Trip").await.unwrap();
    let old = server.storage.create_folder(top, "Old").await.unwrap();
    for (folder, name) in [(top, "a.txt"), (trip.id, "b.jpg"), (old.id, "c.txt")] {
        server
            .storage
            .write_file(folder, name, &b"x"[..])
            .await
            .unwrap();
        tick().await;
    }
    server
        .storage
        .write_file(top, "a.txt", &b"newer"[..])
        .await
        .unwrap();
    server.storage.delete(old.id).await.unwrap();
    let sams = server.storage.top_folder(sam).await.unwrap();
    server
        .storage
        .write_file(sams, "sam.txt", &b"x"[..])
        .await
        .unwrap();

    let recent = server.storage.recent(alex, 10).await.unwrap();
    assert_eq!(names(&recent), ["a.txt", "Trip/b.jpg"]);
    assert_eq!(
        names(&server.storage.recent(alex, 1).await.unwrap()),
        ["a.txt"]
    );
}

#[tokio::test]
async fn searches_names_kinds_and_dates() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let taxes = server.storage.create_folder(top, "Taxes").await.unwrap();
    let trashed = server
        .storage
        .create_folder(top, "Old taxes")
        .await
        .unwrap();
    tick().await;
    for (folder, name) in [
        (taxes.id, "Return 2025.PDF"),
        (taxes.id, "Receipt.jpg"),
        (top, "Ölgemälde.png"),
        (top, ".tax"),
        (trashed.id, "Return 2019.pdf"),
    ] {
        server
            .storage
            .write_file(folder, name, &b"x"[..])
            .await
            .unwrap();
        tick().await;
    }
    server.storage.delete(trashed.id).await.unwrap();
    let storage = &server.storage;
    let search = move |search: Search| async move {
        storage
            .search(
                alex,
                Search {
                    limit: 10,
                    ..search
                },
            )
            .await
            .map(found)
    };

    let found = search(Search {
        name: Words::parse("TAX"),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(names(&found), [".tax", "Taxes"]);
    // Case is ignored beyond ASCII.
    let found = search(Search {
        name: Words::parse("ölge"),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(names(&found), ["Ölgemälde.png"]);
    let found = search(Search {
        only: Some(Only::Folders),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(names(&found), ["Taxes"]);
    // A name that starts with its only dot has no extension.
    let only = Only::Extensions(vec!["pdf".into(), "tax".into()]);
    let found = search(Search {
        only: Some(only),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(names(&found), ["Taxes/Return 2025.PDF"]);

    let all = search(Search::default()).await.unwrap();
    assert_eq!(all.len(), 5);
    let since = all[1].item.modified_at.clone();
    let found = search(Search {
        modified_since: Some(since.clone()),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(names(&found), [".tax", "Ölgemälde.png"]);
    let found = search(Search {
        modified_before: Some(since),
        ..Default::default()
    })
    .await
    .unwrap();
    assert_eq!(
        names(&found),
        ["Taxes/Receipt.jpg", "Taxes/Return 2025.PDF", "Taxes"]
    );
    let found = server
        .storage
        .search(
            alex,
            Search {
                limit: 2,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(found.len(), 2);
}

#[tokio::test]
async fn copies_a_file() {
    let server = start().await;
    let alex = server.user("alex").await;
    let sam = server.user("sam").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let photos = server.storage.create_folder(top, "Photos").await.unwrap();
    let beach = server
        .storage
        .write_file(top, "Beach.jpg", &b"sand"[..])
        .await
        .unwrap();

    let copy = server
        .storage
        .copy_file(beach.id, photos.id, "Copy of Beach.jpg")
        .await
        .unwrap();
    assert_ne!(copy.id, beach.id);
    assert_eq!(read(&server.storage, copy.id).await, "sand");
    assert_eq!(server.storage.versions(copy.id).await.unwrap().len(), 1);
    assert_eq!(blob_count(server.dir.path()), 1);
    assert_eq!(server.storage.usage(alex).await.unwrap().used, 8);
    assert_eq!(
        std::fs::read(server.view().join("alex/My Drive/Photos/Copy of Beach.jpg")).unwrap(),
        b"sand"
    );

    let taken = server
        .storage
        .copy_file(beach.id, top, "Beach.jpg")
        .await
        .unwrap_err();
    assert!(matches!(taken, Error::NameTaken { folder: false }));
    let folder = server
        .storage
        .copy_file(photos.id, top, "Photos 2")
        .await
        .unwrap_err();
    assert!(matches!(folder, Error::NotAFile));
    // Someone keeping their own copy of a file shared with them. It counts
    // toward their quota, not the original owner's.
    let sams = server.storage.top_folder(sam).await.unwrap();
    let theirs = server
        .storage
        .copy_file(beach.id, sams, "Beach.jpg")
        .await
        .unwrap();
    assert_eq!(theirs.owner, sam);
    assert_eq!(server.storage.usage(sam).await.unwrap().used, 4);
    assert_eq!(server.storage.usage(alex).await.unwrap().used, 8);
    server.storage.set_quota(alex, Some(10)).await.unwrap();
    let full = server
        .storage
        .copy_file(beach.id, top, "Again.jpg")
        .await
        .unwrap_err();
    assert!(matches!(full, Error::QuotaFull));
}

#[tokio::test]
async fn finds_live_items_by_id() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let trip = server.storage.create_folder(top, "Trip").await.unwrap();
    let day = server
        .storage
        .create_folder(trip.id, "Day 1")
        .await
        .unwrap();
    let photo = server
        .storage
        .write_file(day.id, "a.jpg", &b"x"[..])
        .await
        .unwrap();
    let old = server.storage.create_folder(top, "Old").await.unwrap();
    let inside = server
        .storage
        .write_file(old.id, "b.jpg", &b"x"[..])
        .await
        .unwrap();
    let gone = server
        .storage
        .write_file(top, "c.jpg", &b"x"[..])
        .await
        .unwrap();
    server.storage.delete(old.id).await.unwrap();
    server.storage.delete(gone.id).await.unwrap();
    server.storage.delete_forever(gone.id).await.unwrap();

    let found = server
        .storage
        .live_items(vec![photo.id, inside.id, gone.id, trip.id])
        .await
        .unwrap();
    assert_eq!(names(&found), ["Trip/Day 1/a.jpg", "Trip"]);
}

#[tokio::test]
async fn sizes_folders_and_lists_the_largest_files() {
    let server = start().await;
    let alex = server.user("alex").await;
    let sam = server.user("sam").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let trip = server.storage.create_folder(top, "Trip").await.unwrap();
    let day = server
        .storage
        .create_folder(trip.id, "Day 1")
        .await
        .unwrap();
    let empty = server.storage.create_folder(top, "Empty").await.unwrap();
    server
        .storage
        .write_file(top, "notes.txt", &[0u8; 10][..])
        .await
        .unwrap();
    server
        .storage
        .write_file(trip.id, "map.png", &[1u8; 300][..])
        .await
        .unwrap();
    server
        .storage
        .write_file(day.id, "beach.jpg", &[2u8; 2000][..])
        .await
        .unwrap();
    // Only the current version counts, as the list shows.
    server
        .storage
        .write_file(day.id, "beach.jpg", &[3u8; 1000][..])
        .await
        .unwrap();
    // The trash doesn't.
    let old = server
        .storage
        .write_file(trip.id, "old.mov", &[4u8; 5000][..])
        .await
        .unwrap();
    server.storage.delete(old.id).await.unwrap();
    // Nor do other people's files.
    let sams = server.storage.top_folder(sam).await.unwrap();
    server
        .storage
        .write_file(sams, "huge.iso", &[5u8; 9000][..])
        .await
        .unwrap();

    let sizes = server
        .storage
        .folder_sizes(vec![trip.id, day.id, empty.id])
        .await
        .unwrap();
    assert_eq!(sizes[&trip.id], 1300);
    assert_eq!(sizes[&day.id], 1000);
    assert_eq!(sizes[&empty.id], 0);

    let largest = server.storage.largest(alex, 10).await.unwrap();
    assert_eq!(
        names(&largest),
        ["Trip/Day 1/beach.jpg", "Trip/map.png", "notes.txt"]
    );
    assert_eq!(
        names(&server.storage.largest(alex, 1).await.unwrap()),
        ["Trip/Day 1/beach.jpg"]
    );
}

#[tokio::test]
async fn reaches_only_whats_inside_a_linked_folder() {
    let server = start().await;
    let alex = server.user("alex").await;
    let top = server.storage.top_folder(alex).await.unwrap();
    let photos = server.storage.create_folder(top, "Photos").await.unwrap();
    let trip = server
        .storage
        .create_folder(photos.id, "Trip")
        .await
        .unwrap();
    let beach = server
        .storage
        .write_file(trip.id, "beach.jpg", &b"jpg"[..])
        .await
        .unwrap();
    let taxes = server
        .storage
        .write_file(top, "taxes.pdf", &b"pdf"[..])
        .await
        .unwrap();

    let names = |path: Option<Vec<accordion_core::storage::Item>>| {
        path.map(|path| path.into_iter().map(|item| item.name).collect::<Vec<_>>())
    };
    let within = |id| server.storage.path_within(photos.id, id);
    assert_eq!(
        names(within(beach.id).await.unwrap()),
        Some(vec!["Photos".to_owned(), "Trip".into(), "beach.jpg".into()])
    );
    assert_eq!(
        names(within(photos.id).await.unwrap()),
        Some(vec!["Photos".to_owned()])
    );
    // Beside the folder, above it, and missing.
    assert_eq!(within(taxes.id).await.unwrap(), None);
    assert_eq!(within(top).await.unwrap(), None);
    assert_eq!(
        within(accordion_types::ItemId::generate()).await.unwrap(),
        None
    );

    // A folder in the trash takes what's inside with it.
    server.storage.delete(trip.id).await.unwrap();
    assert_eq!(within(beach.id).await.unwrap(), None);
    server.storage.restore(trip.id).await.unwrap();
    server.storage.delete(photos.id).await.unwrap();
    assert_eq!(within(beach.id).await.unwrap(), None);
    assert_eq!(within(photos.id).await.unwrap(), None);
}

#[tokio::test]
async fn module_contents_kept_for_a_person_count_toward_their_limit() {
    let server = start().await;
    let alex = server.user("alex").await;
    let storage = &server.storage;
    storage.set_quota(alex, Some(10)).await.unwrap();

    let size = storage
        .store_for(alex, "mail", "one", &b"hello"[..], |_, blob| {
            Ok::<_, Error>(blob.size)
        })
        .await
        .unwrap();
    assert_eq!(size, 5);
    let hash = storage
        .store_for(alex, "mail", "two", &b"hello"[..], |_, blob| {
            Ok::<_, Error>(blob.hash)
        })
        .await
        .unwrap();
    // Each counts at its full size, though they're stored once.
    assert_eq!(storage.usage(alex).await.unwrap().used, 10);
    assert_eq!(
        storage.space_by_module(alex).await.unwrap(),
        [("mail".to_owned(), 10)]
    );
    assert_eq!(blob_count(server.dir.path()), 1);

    // Over the limit, for mail and for files.
    let full = storage
        .store_for(alex, "mail", "three", &b"x"[..], |_, _| Ok::<_, Error>(()))
        .await;
    assert!(matches!(full, Err(Error::QuotaFull)), "{full:?}");
    let top = storage.top_folder(alex).await.unwrap();
    let full = storage.create_file(top, "a.txt", &b"x"[..]).await;
    assert!(matches!(full, Err(Error::QuotaFull)), "{full:?}");

    // A module's statement that fails keeps nothing.
    storage.set_quota(alex, None).await.unwrap();
    let failed = storage
        .store_for(alex, "mail", "three", &b"three"[..], |_, _| {
            Err::<(), _>(Error::NotFound)
        })
        .await;
    assert!(matches!(failed, Err(Error::NotFound)), "{failed:?}");
    assert_eq!(storage.usage(alex).await.unwrap().used, 10);

    // Many at once: all kept and counted, or none when they don't all fit.
    let blobs = storage
        .store_many_for(
            alex,
            "mail",
            vec![
                ("four".to_owned(), b"four".to_vec()),
                ("five".to_owned(), b"hello".to_vec()),
                ("six".to_owned(), b"six".to_vec()),
            ],
            |_, blobs| Ok::<_, Error>(blobs),
        )
        .await
        .unwrap();
    assert_eq!(
        blobs.iter().map(|blob| blob.size).collect::<Vec<_>>(),
        [4, 5, 3]
    );
    assert_eq!(blobs[1].hash, hash);
    assert_eq!(storage.usage(alex).await.unwrap().used, 22);
    // Two more on disk, beside the three from earlier (two of them from
    // stores that failed, which upkeep removes).
    assert_eq!(blob_count(server.dir.path()), 5);
    let mut read = String::new();
    storage
        .open_contents(blobs[2].hash)
        .await
        .unwrap()
        .read_to_string(&mut read)
        .await
        .unwrap();
    assert_eq!(read, "six");
    storage.set_quota(alex, Some(25)).await.unwrap();
    let full = storage
        .store_many_for(
            alex,
            "mail",
            vec![
                ("seven".to_owned(), b"77".to_vec()),
                ("eight".to_owned(), b"88".to_vec()),
            ],
            |_, _| Ok::<_, Error>(()),
        )
        .await;
    assert!(matches!(full, Err(Error::QuotaFull)), "{full:?}");
    assert_eq!(storage.usage(alex).await.unwrap().used, 22);
    let failed = storage
        .store_many_for(
            alex,
            "mail",
            vec![("seven".to_owned(), b"7".to_vec())],
            |_, _| Err::<(), _>(Error::NotFound),
        )
        .await;
    assert!(matches!(failed, Err(Error::NotFound)), "{failed:?}");
    assert_eq!(storage.usage(alex).await.unwrap().used, 22);
    storage.set_quota(alex, None).await.unwrap();

    // A folder of links shows contents, and refuses to leave itself.
    let links = storage.link_folder("mail").unwrap();
    let path = PathBuf::from("alex/cur/one");
    links
        .change(vec![
            LinkChange::Folder("alex/new".into()),
            LinkChange::Link(path.clone(), hash),
            // Again, as after a stop partway.
            LinkChange::Link(path.clone(), hash),
            LinkChange::Move(path.clone(), "alex/cur/two".into()),
            LinkChange::Move(path.clone(), "alex/cur/two".into()),
            LinkChange::Remove(path),
        ])
        .await
        .unwrap();
    let shown = links.path().join("alex/cur/two");
    let there = std::fs::read_dir(links.path().join("alex/cur")).unwrap();
    assert_eq!(there.count(), 1);
    assert_eq!(std::fs::read(&shown).unwrap(), b"hello");
    assert_eq!(
        std::fs::metadata(&shown).unwrap().ino(),
        std::fs::metadata(storage.contents_file(hash))
            .unwrap()
            .ino()
    );
    for outside in ["", "../files", "/etc/passwd", "alex/../../files"] {
        links
            .change(vec![LinkChange::Remove(outside.into())])
            .await
            .unwrap_err();
    }

    // Deleting the account lets go of everything kept for it.
    storage
        .remove_owner(alex, LeaveFiles::Delete)
        .await
        .unwrap();
    assert_eq!(storage.usage(alex).await.unwrap().used, 0);
}
