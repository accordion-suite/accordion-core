//! Backups with the real restic program. Set `ACCORDION_RESTIC` to its path,
//! or put it on `PATH`.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use accordion_core::backup::{
    self, Backup, CheckDepth, Error, KeyState, NightlyBackup, Place, RestServer, RunKind, S3Bucket,
    SftpFolder, TargetKind,
};
use accordion_core::db::Database;
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::Storage;
use accordion_core::time_zone::TimeZones;
use accordion_types::Role;

struct Server {
    data: tempfile::TempDir,
    /// Somewhere outside the data folder, like a USB disk.
    disk: tempfile::TempDir,
    storage: Storage,
    backup: Backup,
    time_zones: TimeZones,
}

fn restic() -> PathBuf {
    if let Some(path) = std::env::var_os("ACCORDION_RESTIC") {
        return path.into();
    }
    std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|dir| dir.join("restic"))
                .find(|path| path.is_file())
        })
        .expect("These tests run restic. Install restic 0.19.1, or set ACCORDION_RESTIC.")
}

fn folder(path: impl AsRef<Path>) -> Place {
    Place::Folder(path.as_ref().to_owned())
}

async fn start() -> Server {
    let data = tempfile::tempdir().unwrap();
    let disk = tempfile::tempdir().unwrap();
    let db = Database::open(&data.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity.clone(), &data.path().join("storage"))
        .await
        .unwrap();
    let alex = identity
        .create_user(NewUser {
            username: "alex".into(),
            display_name: "Alex Kim".into(),
            role: Role::Owner,
            password: "correct horse".into(),
        })
        .await
        .unwrap();
    let top = storage.top_folder(alex.id).await.unwrap();
    for (name, contents) in [("notes.md", "shopping list"), ("photo.jpg", "pixels")] {
        storage
            .write_file(top, name, contents.as_bytes())
            .await
            .unwrap();
    }
    let time_zones = TimeZones::open(db.clone()).await.unwrap();
    let backup = Backup::open(db, storage.clone(), data.path(), restic())
        .await
        .unwrap();
    Server {
        data,
        disk,
        storage,
        backup,
        time_zones,
    }
}

impl Server {
    fn usb(&self) -> PathBuf {
        self.disk.path().join("accordion-backups")
    }

    /// Runs restic directly on `repository`, as an admin restoring by hand
    /// would.
    fn restic(&self, repository: &Path, args: &[&str]) -> String {
        let output = Command::new(restic())
            .env("RESTIC_REPOSITORY", repository)
            .env(
                "RESTIC_PASSWORD_FILE",
                self.data.path().join("backup/recovery-key"),
            )
            .env("RESTIC_CACHE_DIR", self.disk.path().join("cache"))
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout).unwrap()
    }
}

#[tokio::test]
async fn creates_the_recovery_key_once() {
    let server = start().await;
    assert_eq!(server.backup.recovery_key().await.unwrap(), None);
    let key = server.backup.create_recovery_key().await.unwrap();
    assert_eq!(key.as_str().len(), 30);
    assert!(key.as_str().bytes().all(|b| b.is_ascii_lowercase()));
    assert_eq!(key.grouped().split(' ').count(), 6);
    assert_eq!(
        server.backup.recovery_key().await.unwrap(),
        Some(key.clone())
    );
    let mode = std::fs::metadata(server.data.path().join("backup/recovery-key"))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o600);

    // Every backup is locked with it, so it can't be replaced.
    let err = server.backup.create_recovery_key().await.unwrap_err();
    assert!(matches!(err, Error::KeyExists));

    assert_eq!(server.backup.key_confirmed_at().await.unwrap(), None);
    let err = server
        .backup
        .confirm_recovery_key("abcde fghij klmno pqrst uvwxy zabcd")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::KeyMismatch));
    server
        .backup
        .confirm_recovery_key(&key.grouped().to_uppercase())
        .await
        .unwrap();
    assert!(server.backup.key_confirmed_at().await.unwrap().is_some());
}

#[tokio::test]
async fn needs_a_key_and_somewhere_to_go() {
    let server = start().await;
    let usb = server.usb();
    let err = server
        .backup
        .add_target("USB disk", &folder(&usb))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NoRecoveryKey));
    let err = server.backup.back_up().await.unwrap_err();
    assert!(matches!(err, Error::NoRecoveryKey));

    server.backup.create_recovery_key().await.unwrap();
    let err = server.backup.back_up().await.unwrap_err();
    assert!(matches!(err, Error::NoTargets));

    let err = server
        .backup
        .add_target("USB disk", &folder(Path::new("backups")))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NotAbsolute));
    let err = server
        .backup
        .add_target(
            "Same disk",
            &folder(server.data.path().join("storage/backups")),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InsideData));
    let err = server
        .backup
        .add_target(
            "Unplugged",
            &folder(server.disk.path().join("missing/backups")),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NoSuchFolder(_)));
    let err = server
        .backup
        .add_target(" ", &folder(&usb))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::BadName));
}

#[tokio::test]
async fn backs_up_everything_and_passes_a_restore_test() {
    let server = start().await;
    std::fs::create_dir(server.data.path().join("gateway")).unwrap();
    std::fs::write(server.data.path().join("gateway/settings.json"), "{}").unwrap();
    server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    assert_eq!(
        server.backup.targets().await.unwrap(),
        std::slice::from_ref(&target)
    );

    let runs = server.backup.back_up().await.unwrap();
    let kinds: Vec<(RunKind, bool)> = runs.iter().map(|run| (run.kind, run.ok)).collect();
    assert_eq!(kinds, [(RunKind::Backup, true), (RunKind::Check, true)]);
    assert!(runs[0].snapshot.is_some());
    assert!(runs[0].bytes_added.unwrap() > 0);
    // The database copy is gone once restic has it.
    assert!(!server.data.path().join("backup/accordion.db").exists());

    // The snapshot holds a data folder, which restic can restore by hand.
    let listing = server.restic(&server.usb(), &["ls", "latest"]);
    for path in [
        "/backup/accordion.db",
        "/gateway/settings.json",
        "/storage/blobs/sha256",
    ] {
        assert!(
            listing.lines().any(|line| line == path),
            "{path}: {listing}"
        );
    }
    assert!(!listing.contains("/storage/files"), "{listing}");

    let run = server.backup.test_restore(&target).await.unwrap();
    assert!(run.ok, "{:?}", run.problem);
    assert!(!server.data.path().join("backup/restore-test").exists());

    let run = server
        .backup
        .check(&target, CheckDepth::Data { part: 1, of: 8 })
        .await
        .unwrap();
    assert!(run.ok, "{:?}", run.problem);
    server.backup.prune(&target).await.unwrap();

    let recorded = server.backup.runs(10).await.unwrap();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0].kind, RunKind::Check);
}

#[tokio::test]
async fn finds_damage_in_a_backup() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    server.backup.back_up().await.unwrap();

    // Flip a byte in every pack of data, as a failing disk might.
    for pack in files_in(&server.usb().join("data")) {
        let mut bytes = std::fs::read(&pack).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;
        // restic stores packs read-only.
        std::fs::set_permissions(&pack, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&pack, bytes).unwrap();
    }
    let run = server.backup.test_restore(&target).await.unwrap();
    assert!(!run.ok);
    assert!(run.problem.is_some());
    let run = server
        .backup
        .check(&target, CheckDepth::Data { part: 1, of: 1 })
        .await
        .unwrap();
    assert!(!run.ok);
}

#[tokio::test]
async fn reports_a_missing_disk_without_stopping_other_targets() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    server
        .backup
        .add_target("Second disk", &folder(server.disk.path().join("second")))
        .await
        .unwrap();
    std::fs::rename(server.usb(), server.disk.path().join("unplugged")).unwrap();

    let runs = server.backup.back_up().await.unwrap();
    let kinds: Vec<(RunKind, bool)> = runs.iter().map(|run| (run.kind, run.ok)).collect();
    assert_eq!(
        kinds,
        [
            (RunKind::Backup, false),
            (RunKind::Backup, true),
            (RunKind::Check, true)
        ]
    );
    let problem = runs[0].problem.as_deref().unwrap();
    assert!(problem.contains("plugged in"), "{problem}");
    // Storage carries on as usual afterwards.
    assert_eq!(server.storage.clean_up().await.unwrap().contents, 0);
}

#[tokio::test]
async fn uses_an_existing_backup_only_with_its_key() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    server.backup.back_up().await.unwrap();
    let err = server
        .backup
        .add_target("Again", &folder(server.usb()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::TargetExists));

    // Removing a target leaves its backups, so it can be added back.
    server.backup.remove_target(target.id).await.unwrap();
    assert!(server.backup.targets().await.unwrap().is_empty());
    server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();

    // Another server has its own key, which doesn't open this backup.
    let other = start().await;
    other.backup.create_recovery_key().await.unwrap();
    let err = other
        .backup
        .add_target("Borrowed disk", &folder(server.usb()))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::WrongKey(_)));
}

#[tokio::test]
async fn restores_everything_to_a_new_server() {
    let server = start().await;
    std::fs::create_dir(server.data.path().join("gateway")).unwrap();
    std::fs::write(server.data.path().join("gateway/settings.json"), "{}").unwrap();
    let key = server.backup.create_recovery_key().await.unwrap();
    server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    server.backup.back_up().await.unwrap();

    // A fresh server, whose data folder holds an empty database and nothing
    // else worth keeping. Its services use their own folder, because a
    // database must be closed before a restore replaces it, and the server
    // does that by starting again.
    let data = tempfile::tempdir().unwrap();
    let services = tempfile::tempdir().unwrap();
    let db = Database::open(&services.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity, &services.path().join("storage"))
        .await
        .unwrap();
    let fresh = Backup::open(db, storage, data.path(), restic())
        .await
        .unwrap();
    for (path, contents) in [
        ("accordion.db", "empty"),
        ("accordion.db-wal", "empty"),
        ("storage/blobs/leftover", "old"),
        ("gateway/settings.json", "old"),
    ] {
        let path = data.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    let usb = server.usb();
    let err = fresh
        .find_snapshots(&folder(&usb), "abcde")
        .await
        .unwrap_err();
    assert!(matches!(err, Error::BadKey));
    let wrong = "abcde fghij klmno pqrst uvwxy zabcd";
    let err = fresh
        .find_snapshots(&folder(&usb), wrong)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::KeyDoesntOpen(_)), "{err}");
    let err = fresh
        .find_snapshots(&folder(server.disk.path().join("missing")), key.as_str())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NoSuchFolder(_)));
    let err = fresh
        .find_snapshots(&folder(server.disk.path()), key.as_str())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("There's no backup in"), "{err}");

    // The key is accepted however it's typed.
    let snapshots = fresh
        .find_snapshots(&folder(&usb), &key.grouped().to_uppercase())
        .await
        .unwrap();
    assert_eq!(snapshots.len(), 1);
    assert!(snapshots[0].size.unwrap() > 0);
    // Listing leaves nothing behind, including the typed key.
    assert!(!data.path().join("restore").exists());

    let err = fresh
        .restore(&folder(&usb), key.as_str(), "--help", |_| {})
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NoSuchSnapshot));
    let err = fresh
        .restore(&folder(&usb), key.as_str(), "0123456789abcdef", |_| {})
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NoSuchSnapshot), "{err}");
    assert!(!data.path().join("restore").exists());

    let restored = fresh
        .restore(&folder(&usb), key.as_str(), &snapshots[0].id, |done| {
            assert!((0.0..=1.0).contains(&done));
        })
        .await
        .unwrap();
    assert!(restored.join("gateway/settings.json").is_file());
    drop(fresh);

    assert!(backup::apply_restore(data.path()).unwrap());
    assert!(!data.path().join("restore").exists());
    assert!(!data.path().join("accordion.db-wal").exists());
    assert!(!data.path().join("storage/blobs/leftover").exists());
    let read = |path: &str| std::fs::read_to_string(data.path().join(path)).unwrap();
    assert_eq!(read("gateway/settings.json"), "{}");
    assert_eq!(read("backup/recovery-key"), key.as_str());

    // The restored server has the same people and files.
    let db = Database::open(&data.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let alex = identity.user_by_username("alex").await.unwrap().unwrap();
    let storage = Storage::open(db, identity, &data.path().join("storage"))
        .await
        .unwrap();
    let top = storage.top_folder(alex.id).await.unwrap();
    let notes = storage
        .find(top, vec!["notes.md".into()])
        .await
        .unwrap()
        .unwrap();
    let mut contents = String::new();
    tokio::io::AsyncReadExt::read_to_string(
        &mut storage.open_file(notes.id).await.unwrap(),
        &mut contents,
    )
    .await
    .unwrap();
    assert_eq!(contents, "shopping list");

    // Nothing more to move the next time the server starts.
    assert!(!backup::apply_restore(data.path()).unwrap());
}

#[test]
fn deletes_a_restore_that_stopped_partway() {
    let data = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(data.path().join("restore/snapshot/backup")).unwrap();
    std::fs::write(
        data.path().join("restore/snapshot/backup/accordion.db"),
        "half",
    )
    .unwrap();
    std::fs::write(data.path().join("accordion.db"), "current").unwrap();
    assert!(!backup::apply_restore(data.path()).unwrap());
    assert!(!data.path().join("restore").exists());
    assert_eq!(
        std::fs::read_to_string(data.path().join("accordion.db")).unwrap(),
        "current"
    );
}

fn files_in(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(files_in(&path));
        } else {
            files.push(path);
        }
    }
    files
}

#[tokio::test]
async fn reports_how_backups_are_doing() {
    let server = start().await;
    let status = server.backup.status();
    assert_eq!(status.borrow().key, KeyState::None);
    assert_eq!(status.borrow().hour, 3);

    let key = server.backup.create_recovery_key().await.unwrap();
    assert_eq!(status.borrow().key, KeyState::Unconfirmed);
    server
        .backup
        .confirm_recovery_key(key.as_str())
        .await
        .unwrap();
    assert_eq!(status.borrow().key, KeyState::Confirmed);

    let target = server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    {
        let status = status.borrow();
        assert_eq!(status.targets.len(), 1);
        assert_eq!(status.targets[0].target, target);
        assert_eq!(status.targets[0].last_backup, None);
    }
    server.backup.back_up().await.unwrap();
    let status = status.borrow().clone();
    assert!(!status.running);
    let usb = &status.targets[0];
    assert!(usb.last_backup.as_ref().unwrap().ok);
    assert!(usb.last_good_backup.is_some());
    assert!(usb.last_check.as_ref().unwrap().ok);
    assert_eq!(usb.last_restore_test, None);

    let err = server.backup.set_hour(24).await.unwrap_err();
    assert!(matches!(err, Error::BadHour));
    server.backup.set_hour(5).await.unwrap();
    assert_eq!(server.backup.status().borrow().hour, 5);
}

#[tokio::test]
async fn runs_weekly_and_monthly_work_when_its_due() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();

    // The first night: a backup and its check, then the weekly check of
    // the first eighth of the data, then the first restore test.
    server.backup.nightly().await;
    let mut kinds: Vec<RunKind> = server
        .backup
        .runs(10)
        .await
        .unwrap()
        .iter()
        .map(|run| run.kind)
        .collect();
    kinds.reverse();
    assert_eq!(
        kinds,
        [
            RunKind::Backup,
            RunKind::Check,
            RunKind::Check,
            RunKind::RestoreTest
        ]
    );
    assert!(
        server
            .backup
            .runs(10)
            .await
            .unwrap()
            .iter()
            .all(|run| run.ok)
    );

    let night = server
        .backup
        .status()
        .borrow()
        .last_nightly
        .clone()
        .unwrap();
    assert_eq!(night.backup, NightlyBackup::Worked);

    // The next night, only the backup and its check are due.
    server.backup.nightly().await;
    assert_eq!(server.backup.runs(10).await.unwrap().len(), 6);
    let next = server
        .backup
        .status()
        .borrow()
        .last_nightly
        .clone()
        .unwrap();
    assert!(next.finished_at > night.finished_at);

    // A location that's gone makes the night's backup a failure.
    let second = server.disk.path().join("second");
    server
        .backup
        .add_target("Second disk", &folder(&second))
        .await
        .unwrap();
    std::fs::rename(&second, server.disk.path().join("unplugged")).unwrap();
    server.backup.nightly().await;
    let failed = server
        .backup
        .status()
        .borrow()
        .last_nightly
        .clone()
        .unwrap();
    assert_eq!(failed.backup, NightlyBackup::Failed);
}

#[tokio::test]
async fn a_night_without_backups_still_finishes() {
    let server = start().await;
    assert_eq!(server.backup.status().borrow().last_nightly, None);
    server.backup.nightly().await;
    let night = server
        .backup
        .status()
        .borrow()
        .last_nightly
        .clone()
        .unwrap();
    assert_eq!(night.backup, NightlyBackup::Off);
}

#[tokio::test]
async fn skips_a_paused_target() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let usb = server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    let second = server
        .backup
        .add_target("Second disk", &folder(server.disk.path().join("second")))
        .await
        .unwrap();

    server.backup.set_paused(usb.id, true).await.unwrap();
    let paused = server.backup.status().borrow().targets[0].target.clone();
    assert!(paused.paused);
    let runs = server.backup.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.target == second.id && run.ok));
    let err = server.backup.test_restore(&paused).await.unwrap_err();
    assert!(matches!(err, Error::Paused(ref name) if name == "USB disk"));
    assert!(server.backup.start_test_restore(paused).is_err());

    // With every target paused, there's nothing to back up, and the night
    // counts as one without backups.
    server.backup.set_paused(second.id, true).await.unwrap();
    let err = server.backup.back_up().await.unwrap_err();
    assert!(matches!(err, Error::AllPaused));
    server.backup.nightly().await;
    let night = server
        .backup
        .status()
        .borrow()
        .last_nightly
        .clone()
        .unwrap();
    assert_eq!(night.backup, NightlyBackup::Off);

    server.backup.set_paused(usb.id, false).await.unwrap();
    let runs = server.backup.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.target == usb.id && run.ok));
    server.backup.remove_target(second.id).await.unwrap();
    let err = server
        .backup
        .set_paused(second.id, false)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NotFound));
}

#[tokio::test(start_paused = true)]
async fn catches_up_on_a_missed_backup() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    // The server was off at backup time, so one starts 10 minutes after it
    // does, not at the next backup hour. Time is paused, so it jumps ahead
    // to each timer.
    let mut status = server.backup.status();
    let backed_up = async move {
        let _ = status
            .wait_for(|status| status.targets[0].last_backup.is_some())
            .await;
    };
    let started = tokio::time::Instant::now();
    server
        .backup
        .clone()
        .maintain(server.time_zones.clone(), backed_up)
        .await;
    assert_eq!(started.elapsed().as_secs() / 60, 10);
    assert!(
        server.backup.status().borrow().targets[0]
            .last_good_backup
            .is_some()
    );
}

/// A server left on UTC ran its 3 a.m. backups at 11 a.m. in Perth.
/// Choosing the time zone has to move the backup that's already waiting,
/// not only the ones after it.
#[tokio::test]
async fn changing_the_time_zone_or_the_hour_moves_the_next_backup() {
    let server = start().await;
    server.time_zones.set("UTC").await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let schedule = tokio::spawn(
        server
            .backup
            .clone()
            .maintain(server.time_zones.clone(), async {
                let _ = stopped.await;
            }),
    );
    let mut status = server.backup.status();
    let mut next = async |after: Option<std::time::SystemTime>| {
        let wait =
            status.wait_for(|status| status.next_backup.is_some_and(|next| Some(next) != after));
        let status = tokio::time::timeout(std::time::Duration::from_secs(10), wait)
            .await
            .expect("the schedule didn't change")
            .unwrap();
        status.next_backup.unwrap()
    };
    // How far apart two times are, to the nearest minute, since each is
    // worked out from the clock a moment apart.
    let minutes = |later: std::time::SystemTime, earlier: std::time::SystemTime| {
        let apart = later.duration_since(earlier).unwrap();
        (apart.as_secs() + 30) / 60
    };
    let in_utc = next(None).await;

    // Perth is 8 hours ahead all year, so its 3 a.m. comes 8 hours before
    // UTC's, which is the same as 16 hours after the one before.
    server.time_zones.set("Australia/Perth").await.unwrap();
    let in_perth = next(Some(in_utc)).await;
    let moved = if in_perth > in_utc {
        minutes(in_perth, in_utc)
    } else {
        24 * 60 - minutes(in_utc, in_perth)
    };
    assert_eq!(moved, 16 * 60);

    // An hour later on the clock is an hour later, or 23 hours sooner.
    server.backup.set_hour(4).await.unwrap();
    let at_four = next(Some(in_perth)).await;
    let moved = if at_four > in_perth {
        minutes(at_four, in_perth)
    } else {
        24 * 60 - minutes(in_perth, at_four)
    };
    assert_eq!(moved, 60);

    stop.send(()).unwrap();
    schedule.await.unwrap();
}

/// rclone, whose S3 server stands in for a storage provider. Set
/// `ACCORDION_RCLONE` to its path, or put it on `PATH`.
fn rclone() -> PathBuf {
    if let Some(path) = std::env::var_os("ACCORDION_RCLONE") {
        return path.into();
    }
    std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|dir| dir.join("rclone"))
                .find(|path| path.is_file())
        })
        .expect(
            "These tests run rclone's S3 server. Install rclone 1.75.2, or set ACCORDION_RCLONE.",
        )
}

/// An S3 server on this machine, with one empty bucket. It stops when
/// dropped.
struct Provider {
    _root: tempfile::TempDir,
    server: std::process::Child,
    endpoint: String,
}

const BUCKET: &str = "household-backups";
const KEY_ID: &str = "test-key";
const SECRET: &str = "test-secret-0123456789";

impl Provider {
    fn start() -> Self {
        let root = tempfile::tempdir().unwrap();
        // Before the server starts, which caches what it finds.
        std::fs::create_dir(root.path().join(BUCKET)).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("127.0.0.1:{port}");
        let server = Command::new(rclone())
            .args(["serve", "s3", "--auth-key", &format!("{KEY_ID},{SECRET}")])
            .args(["--addr", &address])
            .arg(root.path())
            .env("RCLONE_CONFIG", "/dev/null")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        while std::net::TcpStream::connect(&address).is_err() {
            assert!(started.elapsed().as_secs() < 10, "rclone didn't start");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        Self {
            _root: root,
            server,
            endpoint: format!("http://{address}"),
        }
    }

    fn bucket(&self) -> S3Bucket {
        S3Bucket {
            endpoint: self.endpoint.clone(),
            bucket: BUCKET.into(),
            key_id: KEY_ID.into(),
            secret_key: SECRET.into(),
        }
    }
}

impl Drop for Provider {
    fn drop(&mut self) {
        let _ = self.server.kill();
        let _ = self.server.wait();
    }
}

/// A server with no data yet, as the setup wizard's restore finds it.
async fn fresh() -> (tempfile::TempDir, tempfile::TempDir, Backup) {
    let data = tempfile::tempdir().unwrap();
    let services = tempfile::tempdir().unwrap();
    let db = Database::open(&services.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity, &services.path().join("storage"))
        .await
        .unwrap();
    let backup = Backup::open(db, storage, data.path(), restic())
        .await
        .unwrap();
    (data, services, backup)
}

#[tokio::test]
async fn backs_up_to_a_bucket_and_restores_from_it() {
    let provider = Provider::start();
    let server = start().await;
    let key = server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("Backblaze", &Place::S3(provider.bucket()))
        .await
        .unwrap();
    assert_eq!(target.kind, TargetKind::S3);
    assert_eq!(
        target.location,
        format!("s3:{}/{BUCKET}", provider.endpoint)
    );
    // The secret stays out of logs.
    assert!(!format!("{target:?}").contains(SECRET));
    assert!(!format!("{:?}", provider.bucket()).contains(SECRET));

    let runs = server.backup.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.ok), "{runs:?}");
    let run = server.backup.test_restore(&target).await.unwrap();
    assert!(run.ok, "{run:?}");

    let (data, _services, fresh) = fresh().await;
    let place = Place::S3(provider.bucket());
    let wrong = "abcde fghij klmno pqrst uvwxy zabcd";
    let err = fresh.find_snapshots(&place, wrong).await.unwrap_err();
    assert!(matches!(err, Error::KeyDoesntOpen(_)), "{err}");
    let snapshots = fresh.find_snapshots(&place, key.as_str()).await.unwrap();
    assert_eq!(snapshots.len(), 1);
    fresh
        .restore(&place, key.as_str(), &snapshots[0].id, |_| {})
        .await
        .unwrap();
    drop(fresh);
    assert!(backup::apply_restore(data.path()).unwrap());

    // The restored server has the bucket and its key, so it goes on backing
    // up without being set up again.
    let db = Database::open(&data.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity, &data.path().join("storage"))
        .await
        .unwrap();
    let restored = Backup::open(db, storage, data.path(), restic())
        .await
        .unwrap();
    let targets = restored.targets().await.unwrap();
    assert_eq!(targets, [target]);
    let runs = restored.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.ok), "{runs:?}");
}

#[tokio::test]
async fn explains_mistakes_in_a_buckets_details() {
    let provider = Provider::start();
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let add = |bucket: S3Bucket| {
        let backup = server.backup.clone();
        async move { backup.add_target("Bucket", &Place::S3(bucket)).await }
    };
    let started = std::time::Instant::now();

    let err = add(S3Bucket {
        secret_key: "not-the-secret".into(),
        ..provider.bucket()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::KeysRefused(_)), "{err}");

    let err = add(S3Bucket {
        bucket: "no-such-bucket".into(),
        ..provider.bucket()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::NoBucket { .. }), "{err}");
    assert!(err.to_string().contains("no-such-bucket"), "{err}");

    // Nothing is listening on port 1.
    let err = add(S3Bucket {
        endpoint: "http://127.0.0.1:1".into(),
        ..provider.bucket()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Unreachable { .. }), "{err}");
    let message = err.to_string();
    assert!(message.contains("nothing is listening"), "{message}");
    assert!(message.contains("connected to the internet"), "{message}");

    // restic would try each of those again for minutes. Setup doesn't wait.
    assert!(started.elapsed().as_secs() < 30, "{:?}", started.elapsed());

    for endpoint in [
        "",
        "http://s3.example.com",
        "ftp://s3.example.com",
        "https://",
    ] {
        let err = add(S3Bucket {
            endpoint: endpoint.into(),
            ..provider.bucket()
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::BadEndpoint), "{endpoint}: {err}");
    }
    for bucket in ["ab", "My_Bucket", "-backups", "backups-"] {
        let err = add(S3Bucket {
            bucket: bucket.into(),
            ..provider.bucket()
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::BadBucket), "{bucket}: {err}");
    }
    let err = add(S3Bucket {
        key_id: " ".into(),
        ..provider.bucket()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::NoKeys), "{err}");
    assert!(server.backup.targets().await.unwrap().is_empty());

    // Typed without https://, the address means HTTPS.
    let err = add(S3Bucket {
        endpoint: "localhost:1/".into(),
        ..provider.bucket()
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("couldn't reach localhost:1"),
        "{err}"
    );
}

/// A key that isn't Accordion's. rclone's SFTP server doesn't start without
/// at least one key to let in.
const SOMEONE_ELSE: &str =
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOpxJSehVegSset/luntvtC4D8ejfU/a2K5lLh1qACf6";

/// rclone's SFTP server, standing in for a NAS or another computer. It
/// keeps its host key across restarts, like a real server, unless told to
/// change it.
struct SftpProvider {
    dir: tempfile::TempDir,
    server: Option<std::process::Child>,
    address: String,
}

impl SftpProvider {
    /// Starts with `authorized` as the keys it lets in.
    fn start(authorized: &[&str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("root")).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut provider = Self {
            dir,
            server: None,
            address: format!("127.0.0.1:{port}"),
        };
        provider.new_host_key();
        provider.restart(authorized);
        provider
    }

    fn new_host_key(&self) {
        let key = self.dir.path().join("host");
        let _ = std::fs::remove_file(&key);
        let _ = std::fs::remove_file(key.with_extension("pub"));
        let status = Command::new("ssh-keygen")
            .args(["-q", "-t", "ed25519", "-N", "", "-f"])
            .arg(&key)
            .status()
            .expect("These tests run ssh-keygen. Install OpenSSH's client.");
        assert!(status.success());
    }

    fn restart(&mut self, authorized: &[&str]) {
        self.stop();
        let keys = self.dir.path().join("authorized_keys");
        std::fs::write(&keys, authorized.join("\n") + "\n").unwrap();
        let server = Command::new(rclone())
            .args(["serve", "sftp", "--addr", &self.address, "--key"])
            .arg(self.dir.path().join("host"))
            .arg("--authorized-keys")
            .arg(&keys)
            .arg(self.dir.path().join("root"))
            .env("RCLONE_CONFIG", "/dev/null")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        self.server = Some(server);
        let started = std::time::Instant::now();
        while std::net::TcpStream::connect(&self.address).is_err() {
            assert!(started.elapsed().as_secs() < 10, "rclone didn't start");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    fn stop(&mut self) {
        if let Some(mut server) = self.server.take() {
            let _ = server.kill();
            let _ = server.wait();
        }
    }

    fn folder(&self) -> SftpFolder {
        SftpFolder {
            server: self.address.clone(),
            username: "nas".into(),
            folder: "backups/accordion".into(),
        }
    }
}

impl Drop for SftpProvider {
    fn drop(&mut self) {
        self.stop();
    }
}

#[tokio::test]
async fn backs_up_over_sftp_and_restores_from_it() {
    let server = start().await;
    let key = server.backup.create_recovery_key().await.unwrap();
    let public = server.backup.ssh_public_key().await.unwrap();
    assert!(public.starts_with("ssh-ed25519 "), "{public}");
    assert!(public.ends_with(" accordion-backups"), "{public}");
    assert_eq!(server.backup.ssh_public_key().await.unwrap(), public);

    let mut provider = SftpProvider::start(&[&public]);
    let target = server
        .backup
        .add_target("NAS", &Place::Sftp(provider.folder()))
        .await
        .unwrap();
    assert_eq!(target.kind, TargetKind::Sftp);
    assert_eq!(
        target.sftp(),
        Some(("nas", "127.0.0.1", "backups/accordion"))
    );
    let runs = server.backup.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.ok), "{runs:?}");
    let run = server.backup.test_restore(&target).await.unwrap();
    assert!(run.ok, "{run:?}");

    // A fresh server has its own key, which the owner adds before restoring.
    let (data, _services, fresh) = fresh().await;
    let place = Place::Sftp(provider.folder());
    let err = fresh
        .find_snapshots(&place, key.as_str())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::SshKeyRefused { .. }), "{err}");
    let fresh_public = fresh.ssh_public_key().await.unwrap();
    assert_ne!(fresh_public, public);
    provider.restart(&[&public, &fresh_public]);
    let snapshots = fresh.find_snapshots(&place, key.as_str()).await.unwrap();
    assert_eq!(snapshots.len(), 1);
    fresh
        .restore(&place, key.as_str(), &snapshots[0].id, |_| {})
        .await
        .unwrap();
    drop(fresh);
    assert!(backup::apply_restore(data.path()).unwrap());

    // The restored server has the old key and the server's host key, so it
    // goes on backing up.
    let db = Database::open(&data.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity, &data.path().join("storage"))
        .await
        .unwrap();
    let restored = Backup::open(db, storage, data.path(), restic())
        .await
        .unwrap();
    assert_eq!(restored.targets().await.unwrap(), [target]);
    assert_eq!(restored.ssh_public_key().await.unwrap(), public);
    let runs = restored.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.ok), "{runs:?}");
}

#[tokio::test]
async fn explains_mistakes_in_an_sftp_folder() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let public = server.backup.ssh_public_key().await.unwrap();
    let add = |folder: SftpFolder| {
        let backup = server.backup.clone();
        async move { backup.add_target("NAS", &Place::Sftp(folder)).await }
    };
    let started = std::time::Instant::now();

    // The owner hasn't added Accordion's key yet, only someone else's.
    let mut provider = SftpProvider::start(&[SOMEONE_ELSE]);
    let err = add(provider.folder()).await.unwrap_err();
    assert!(matches!(err, Error::SshKeyRefused { .. }), "{err}");
    assert!(err.to_string().contains("for nas on 127.0.0.1"), "{err}");

    // Nothing is listening on port 1.
    let err = add(SftpFolder {
        server: "127.0.0.1:1".into(),
        ..provider.folder()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Unreachable { .. }), "{err}");
    let message = err.to_string();
    assert!(message.contains("nothing is listening"), "{message}");
    assert!(
        message.contains("the other computer is turned on"),
        "{message}"
    );
    assert!(started.elapsed().as_secs() < 30, "{:?}", started.elapsed());

    for typed in [
        "",
        "-oProxyCommand=x",
        "nas:0",
        "nas:70000",
        "na s",
        "nas..local",
    ] {
        let err = add(SftpFolder {
            server: typed.into(),
            ..provider.folder()
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::BadServer), "{typed}: {err}");
    }
    for typed in ["", "-x", "a b"] {
        let err = add(SftpFolder {
            username: typed.into(),
            ..provider.folder()
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::BadUsername), "{typed}: {err}");
    }
    for typed in ["", " ", "-x"] {
        let err = add(SftpFolder {
            folder: typed.into(),
            ..provider.folder()
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::BadRemoteFolder), "{typed}: {err}");
    }
    assert!(server.backup.targets().await.unwrap().is_empty());

    // Once it's added, a server with a different host key gets nothing.
    provider.restart(&[&public]);
    add(provider.folder()).await.unwrap();
    provider.new_host_key();
    provider.restart(&[&public]);
    let runs = server.backup.back_up().await.unwrap();
    assert!(!runs[0].ok);
    let problem = runs[0].problem.as_deref().unwrap();
    assert!(problem.contains("didn't identify itself"), "{problem}");
}

#[tokio::test]
async fn shows_a_backup_started_in_the_background_as_running_right_away() {
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("USB disk", &folder(server.usb()))
        .await
        .unwrap();
    let mut status = server.backup.status();

    server.backup.start_back_up().unwrap();
    // Before the background task has had a chance to run.
    assert!(status.borrow_and_update().running);
    assert!(matches!(server.backup.start_back_up(), Err(Error::Busy)));
    assert!(matches!(
        server.backup.start_test_restore(target.clone()),
        Err(Error::Busy)
    ));
    status.wait_for(|status| !status.running).await.unwrap();
    assert_eq!(
        status.borrow().targets[0]
            .last_backup
            .as_ref()
            .map(|run| run.ok),
        Some(true)
    );

    server.backup.start_test_restore(target).unwrap();
    assert!(status.borrow_and_update().running);
    status.wait_for(|status| !status.running).await.unwrap();
    assert_eq!(
        status.borrow().targets[0]
            .last_restore_test
            .as_ref()
            .map(|run| run.ok),
        Some(true)
    );
}

/// A REST server on this machine, rclone's, standing in for rest-server on
/// a NAS. Like most servers on a home network, it has a self-signed
/// certificate. It stops when dropped.
struct RestHost {
    root: tempfile::TempDir,
    port: u16,
    server: Option<std::process::Child>,
}

const REST_USER: &str = "household";
const REST_PASSWORD: &str = "rest-password-0123";

impl RestHost {
    fn start(append_only: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("repos")).unwrap();
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut host = Self {
            root,
            port,
            server: None,
        };
        host.certify(&["127.0.0.1"]);
        host.serve(append_only);
        host
    }

    /// Gives the server a new self-signed certificate for `names`, as
    /// replacing its certificate would. It takes effect when the server
    /// starts again.
    fn certify(&self, names: &[&str]) {
        let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
        let certified = rcgen::generate_simple_self_signed(names).unwrap();
        std::fs::write(self.root.path().join("cert.pem"), certified.cert.pem()).unwrap();
        std::fs::write(
            self.root.path().join("key.pem"),
            certified.signing_key.serialize_pem(),
        )
        .unwrap();
    }

    /// Starts the server, or starts it again, append-only or not.
    fn serve(&mut self, append_only: bool) {
        self.stop();
        let address = format!("127.0.0.1:{}", self.port);
        let mut command = Command::new(rclone());
        command
            .args(["serve", "restic", "--addr", &address])
            .arg("--cert")
            .arg(self.root.path().join("cert.pem"))
            .arg("--key")
            .arg(self.root.path().join("key.pem"))
            .args(["--user", REST_USER, "--pass", REST_PASSWORD]);
        if append_only {
            command.arg("--append-only");
        }
        self.server = Some(
            command
                .arg(self.root.path().join("repos"))
                .env("RCLONE_CONFIG", "/dev/null")
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let started = std::time::Instant::now();
        while std::net::TcpStream::connect(&address).is_err() {
            assert!(started.elapsed().as_secs() < 10, "rclone didn't start");
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }

    fn stop(&mut self) {
        if let Some(mut server) = self.server.take() {
            let _ = server.kill();
            let _ = server.wait();
        }
    }

    fn server(&self) -> RestServer {
        RestServer {
            address: format!("https://127.0.0.1:{}/household", self.port),
            username: REST_USER.into(),
            password: REST_PASSWORD.into(),
        }
    }

    fn place(&self) -> Place {
        Place::Rest(self.server())
    }

    /// The repository's folder on the server, for opening it directly as an
    /// admin cleaning up would.
    fn repository(&self) -> PathBuf {
        self.root.path().join("repos/household")
    }
}

impl Drop for RestHost {
    fn drop(&mut self) {
        self.stop();
    }
}

#[tokio::test]
async fn backs_up_to_an_append_only_rest_server_and_restores_from_it() {
    let host = RestHost::start(true);
    let server = start().await;
    let key = server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("NAS", &host.place())
        .await
        .unwrap();
    assert_eq!(target.kind, TargetKind::Rest);
    assert!(target.append_only);
    assert_eq!(
        target.rest(),
        Some(format!("https://127.0.0.1:{}/household", host.port).as_str())
    );
    // The password stays out of logs.
    assert!(!format!("{target:?}").contains(REST_PASSWORD));
    assert!(!format!("{:?}", host.server()).contains(REST_PASSWORD));

    // Two backups on one day: the usual retention would remove the first.
    for _ in 0..2 {
        let runs = server.backup.back_up().await.unwrap();
        assert!(runs.iter().all(|run| run.ok), "{runs:?}");
    }
    let count = |tag: &str| {
        let listed = server.restic(&host.repository(), &["snapshots", "--json", "--tag", tag]);
        serde_json::from_str::<Vec<serde_json::Value>>(&listed)
            .unwrap()
            .len()
    };
    assert_eq!(count("accordion"), 2);
    assert_eq!(count("accordion-append-only-test"), 1);

    // Weekly upkeep removes nothing, and measures what's there.
    server.backup.nightly().await;
    assert_eq!(count("accordion"), 3);
    let status = server.backup.status().borrow().clone();
    let target_status = &status.targets[0];
    assert!(target_status.stored_bytes.is_some_and(|bytes| bytes > 0));
    assert!(target_status.oldest_backup.is_some());
    assert!(
        target_status
            .last_check
            .as_ref()
            .is_some_and(|check| check.ok)
    );
    let run = server.backup.test_restore(&target).await.unwrap();
    assert!(run.ok, "{run:?}");

    // A fresh server trusts the certificate again, and never lists the
    // append-only test.
    let (data, _services, fresh) = fresh().await;
    let place = host.place();
    let snapshots = fresh.find_snapshots(&place, key.as_str()).await.unwrap();
    assert_eq!(snapshots.len(), 3);
    fresh
        .restore(&place, key.as_str(), &snapshots[0].id, |_| {})
        .await
        .unwrap();
    drop(fresh);
    assert!(backup::apply_restore(data.path()).unwrap());

    // The restored server has the address, password, and certificate, so it
    // goes on backing up without being set up again.
    let db = Database::open(&data.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity, &data.path().join("storage"))
        .await
        .unwrap();
    let restored = Backup::open(db, storage, data.path(), restic())
        .await
        .unwrap();
    assert_eq!(restored.targets().await.unwrap(), [target]);
    let runs = restored.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.ok), "{runs:?}");
}

#[tokio::test]
async fn notices_when_a_rest_server_turns_append_only() {
    let mut host = RestHost::start(false);
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let target = server
        .backup
        .add_target("NAS", &host.place())
        .await
        .unwrap();
    assert!(!target.append_only);
    for _ in 0..2 {
        let runs = server.backup.back_up().await.unwrap();
        assert!(runs.iter().all(|run| run.ok), "{runs:?}");
    }

    // restic keeps the newest and oldest backup of a day, so the third
    // backup today replaces the second. Removing it is refused, and
    // Accordion stops trying.
    host.serve(true);
    let runs = server.backup.back_up().await.unwrap();
    assert!(runs.iter().all(|run| run.ok), "{runs:?}");
    assert!(server.backup.targets().await.unwrap()[0].append_only);
    assert!(
        server.backup.status().borrow().targets[0]
            .target
            .append_only
    );
}

#[tokio::test]
async fn explains_mistakes_in_a_rest_servers_details() {
    let mut host = RestHost::start(true);
    let server = start().await;
    server.backup.create_recovery_key().await.unwrap();
    let add = |rest: RestServer| {
        let backup = server.backup.clone();
        async move { backup.add_target("NAS", &Place::Rest(rest)).await }
    };
    let started = std::time::Instant::now();

    let err = add(RestServer {
        password: "not-the-password".into(),
        ..host.server()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::RestLoginRefused(_)), "{err}");
    assert!(
        err.to_string().starts_with("127.0.0.1 didn't accept"),
        "{err}"
    );

    let err = add(RestServer {
        address: "https://127.0.0.1:1/household".into(),
        ..host.server()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Unreachable { .. }), "{err}");
    let message = err.to_string();
    assert!(message.contains("nothing is listening"), "{message}");
    assert!(!message.contains("dial tcp"), "{message}");

    for address in ["", "http://127.0.0.1:8000", "https://u:p@127.0.0.1:8000"] {
        let err = add(RestServer {
            address: address.into(),
            ..host.server()
        })
        .await
        .unwrap_err();
        assert!(matches!(err, Error::BadRestAddress), "{address}: {err}");
    }
    let err = add(RestServer {
        password: String::new(),
        ..host.server()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::RestLoginIncomplete), "{err}");

    // A certificate made for another name.
    host.certify(&["nas.example"]);
    host.serve(true);
    let err = add(host.server()).await.unwrap_err();
    assert!(matches!(err, Error::CertificateWrongName(_)), "{err}");
    assert!(server.backup.targets().await.unwrap().is_empty());
    // restic would try each of those again for minutes. Setup doesn't wait.
    assert!(started.elapsed().as_secs() < 30, "{:?}", started.elapsed());

    // An address no network routes, like a computer that's turned off.
    // restic would wait 30 seconds for each of its tries.
    let waited = std::time::Instant::now();
    let err = add(RestServer {
        address: "https://192.0.2.1:8444/household".into(),
        ..host.server()
    })
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Unreachable { .. }), "{err}");
    assert!(waited.elapsed().as_secs() < 20, "{:?}", waited.elapsed());

    // A new certificate after the target was added stops backups there.
    host.certify(&["127.0.0.1"]);
    host.serve(true);
    add(host.server()).await.unwrap();
    host.certify(&["127.0.0.1"]);
    host.serve(true);
    let runs = server.backup.back_up().await.unwrap();
    let problem = runs[0].problem.as_deref().unwrap_or_default();
    assert!(!runs[0].ok);
    assert!(
        problem.starts_with("127.0.0.1 showed a different certificate"),
        "{problem}"
    );
}
