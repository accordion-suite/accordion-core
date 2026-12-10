//! Files sent through a link (decision 41): held for review, saved with
//! their sender, and taken back while unchanged.

use accordion_core::db::Database;
use accordion_core::events::{Action, Actor, Events, NewEvent, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{Error, ItemKind, Sent, ShareLevel, Storage};
use accordion_types::{ItemId, LinkId, Role, UserId};

struct Server {
    _dir: tempfile::TempDir,
    db: Database,
    storage: Storage,
    events: Events,
    alex: UserId,
    sam: UserId,
    /// Alex's, which Sam edits.
    photos: ItemId,
}

async fn user(identity: &Identity, username: &str) -> UserId {
    identity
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

async fn server() -> Server {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity.clone(), &dir.path().join("storage"))
        .await
        .unwrap();
    let events = Events::open(db.clone()).await.unwrap();
    let alex = user(&identity, "alex").await;
    let sam = user(&identity, "sam").await;
    let top = storage.top_folder(alex).await.unwrap();
    let photos = storage.create_folder(top, "Photos").await.unwrap().id;
    storage
        .share(photos, sam, ShareLevel::Editor, alex)
        .await
        .unwrap();
    Server {
        _dir: dir,
        db,
        storage,
        events,
        alex,
        sam,
        photos,
    }
}

/// The way a link's upload arrives: started by the link's maker, into the
/// folder owner's storage, with no one signed in.
fn visitor(storage: &Storage) -> Storage {
    storage.acting_as(Actor {
        user: None,
        via: Via::Web,
        address: None,
    })
}

async fn send(s: &Server, contents: &[u8]) -> accordion_core::storage::Upload {
    let upload = s
        .storage
        .start_upload_by(s.alex, s.sam, contents.len() as u64)
        .await
        .unwrap();
    s.storage.append(upload.id, 0, contents).await.unwrap()
}

/// Makes every upload look a few days old.
async fn age_uploads(db: &Database) {
    db.write(|tx| {
        tx.execute(
            "UPDATE storage_uploads SET updated_at = '2020-01-01 00:00:00'",
            [],
        )?;
        Ok::<_, accordion_core::db::Error>(())
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_held_upload_waits_past_a_day_and_counts_toward_storage() {
    let s = server().await;
    let held = send(&s, b"beach").await;
    let stalled = send(&s, b"half").await;
    let held = s.storage.hold_upload(held.id).await.unwrap();
    assert!(held.held);

    // Only a whole upload can wait.
    let partial = s.storage.start_upload_by(s.alex, s.sam, 10).await.unwrap();
    assert!(matches!(
        s.storage.hold_upload(partial.id).await,
        Err(Error::UploadIncomplete { .. })
    ));

    age_uploads(&s.db).await;
    s.storage.clean_up().await.unwrap();
    assert!(s.storage.upload(held.id).await.unwrap().held);
    assert!(matches!(
        s.storage.upload(stalled.id).await,
        Err(Error::UploadNotFound)
    ));

    // It counts toward the owner's storage while it waits.
    s.storage.set_quota(s.alex, Some(7)).await.unwrap();
    assert!(matches!(
        s.storage.start_upload(s.alex, 3).await,
        Err(Error::QuotaFull)
    ));

    let mut read = String::new();
    let mut file = s.storage.read_upload(held.id).await.unwrap();
    tokio::io::AsyncReadExt::read_to_string(&mut file, &mut read)
        .await
        .unwrap();
    assert_eq!(read, "beach");

    // Accepting it saves it into the folder.
    let sent = Sent {
        link: LinkId::generate(),
        sender: "Jo".into(),
    };
    let saved = visitor(&s.storage)
        .finish_sent_upload(held.id, s.photos, "beach.jpg", &sent)
        .await
        .unwrap();
    assert_eq!(saved.parent, Some(s.photos));
    assert!(matches!(
        s.storage.upload(held.id).await,
        Err(Error::UploadNotFound)
    ));
}

#[tokio::test]
async fn a_sent_file_names_its_sender_and_never_replaces_a_file() {
    let s = server().await;
    s.storage
        .write_file(s.photos, "beach.jpg", &b"mine"[..])
        .await
        .unwrap();
    let sent = Sent {
        link: LinkId::generate(),
        sender: "Jo".into(),
    };
    let upload = send(&s, b"theirs").await;
    let visitor = visitor(&s.storage);
    assert!(matches!(
        visitor
            .finish_sent_upload(upload.id, s.photos, "beach.jpg", &sent)
            .await,
        Err(Error::NameTaken { folder: false })
    ));
    // The upload stays, so it can be saved under another name.
    let saved = visitor
        .finish_sent_upload(upload.id, s.photos, "beach (2).jpg", &sent)
        .await
        .unwrap();
    assert_eq!(saved.owner, s.alex);

    let events = s.events.activity(s.alex, saved.id, None, 10).await.unwrap();
    let added = events
        .iter()
        .find(|event| event.action == Action::Added)
        .expect("an added event");
    assert_eq!(added.actor, None);
    assert_eq!(added.details["how"], "link");
    assert_eq!(added.details["sender"], "Jo");
    assert_eq!(added.details["link"], serde_json::json!(sent.link));
}

#[tokio::test]
async fn taking_back_works_only_while_the_file_is_unchanged() {
    let s = server().await;
    let sent = Sent {
        link: LinkId::generate(),
        sender: "Jo".into(),
    };
    let visitor = visitor(&s.storage);
    let mut saved = Vec::new();
    for name in ["one.jpg", "two.jpg"] {
        let upload = send(&s, name.as_bytes()).await;
        let item = visitor
            .finish_sent_upload(upload.id, s.photos, name, &sent)
            .await
            .unwrap();
        let ItemKind::File { blob, .. } = item.kind else {
            panic!("a file");
        };
        saved.push((item.id, blob.hash));
    }
    let (one, one_hash) = saved[0];
    let (two, two_hash) = saved[1];

    visitor.take_back(one, one_hash).await.unwrap();
    assert_eq!(s.storage.item(one).await.unwrap(), None);
    // Not in the trash either.
    assert!(s.storage.trash(s.alex).await.unwrap().is_empty());

    // Once Sam changes it, it's no longer only what Jo sent.
    s.storage
        .acting_as(Actor::person(s.sam, Via::Web))
        .write_file(s.photos, "two.jpg", &b"edited"[..])
        .await
        .unwrap();
    assert!(matches!(
        visitor.take_back(two, two_hash).await,
        Err(Error::Changed)
    ));
    assert!(s.storage.item(two).await.unwrap().is_some());

    // A folder can't be taken back.
    assert!(matches!(
        visitor.take_back(s.photos, two_hash).await,
        Err(Error::NotAFile)
    ));
}

#[tokio::test]
async fn the_links_maker_and_the_folders_owner_hear_about_uploads() {
    let s = server().await;
    let event = NewEvent::about(Action::LinkUploaded, s.photos, s.alex)
        .other(s.sam)
        .details(serde_json::json!({ "link": LinkId::generate(), "sender": "Jo", "review": true }));
    s.events.record(Actor::SERVER, event).await.unwrap();
    for user in [s.alex, s.sam] {
        let notices = s.events.notifications(user, 10).await.unwrap();
        assert!(
            notices
                .iter()
                .any(|notice| notice.event.action == Action::LinkUploaded),
            "{user:?} hears"
        );
    }
    // Never in the folder's activity.
    let activity = s.events.activity(s.alex, s.photos, None, 10).await.unwrap();
    assert!(
        activity
            .iter()
            .all(|event| event.action != Action::LinkUploaded)
    );

    // A link Alex made rings Alex once.
    let event = NewEvent::about(Action::LinkUploaded, s.photos, s.alex)
        .other(s.alex)
        .details(
            serde_json::json!({ "link": LinkId::generate(), "sender": "Jo", "review": false }),
        );
    s.events.record(Actor::SERVER, event).await.unwrap();
    let notices = s.events.notifications(s.alex, 10).await.unwrap();
    assert_eq!(
        notices
            .iter()
            .filter(|notice| notice.event.action == Action::LinkUploaded)
            .count(),
        2
    );
}
