//! The manager level: managers share an item below manager, and only its
//! owner makes managers or changes their shares (decision 35).

use accordion_core::db::Database;
use accordion_core::events::{Action, Actor, Event, Events, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{Access, Error, ShareLevel, Storage};
use accordion_types::{GroupId, ItemId, Role, UserId};

struct Server {
    _dir: tempfile::TempDir,
    storage: Storage,
    identity: Identity,
    events: Events,
}

impl Server {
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

    async fn access(&self, user: UserId, id: ItemId) -> Option<Access> {
        self.storage.access(user, id).await.unwrap()
    }

    /// Storage acting as `user` in the web app.
    fn by(&self, user: UserId) -> Storage {
        self.storage.acting_as(Actor::person(user, Via::Web))
    }

    async fn share(
        &self,
        id: ItemId,
        with: UserId,
        level: ShareLevel,
        by: UserId,
    ) -> Result<(), Error> {
        self.by(by).share(id, with, level, by).await.map(drop)
    }

    async fn share_with_group(
        &self,
        id: ItemId,
        group: GroupId,
        level: ShareLevel,
        by: UserId,
    ) -> Result<(), Error> {
        self.by(by)
            .share_with_group(id, group, level, by)
            .await
            .map(drop)
    }

    async fn activity(&self, reader: UserId, id: ItemId) -> Vec<Event> {
        self.events.activity(reader, id, None, 100).await.unwrap()
    }
}

/// Alex owns a "Holiday" folder with a photo in it, and has made Sam its
/// manager. Kim and Lee have no access yet. Kim is in "Kids".
struct Family {
    s: Server,
    alex: UserId,
    sam: UserId,
    kim: UserId,
    lee: UserId,
    kids: GroupId,
    holiday: ItemId,
    photo: ItemId,
}

async fn family() -> Family {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity.clone(), &dir.path().join("storage"))
        .await
        .unwrap();
    let events = Events::open(db).await.unwrap();
    let s = Server {
        _dir: dir,
        storage,
        identity,
        events,
    };
    let alex = s.user("alex").await;
    let sam = s.user("sam").await;
    let kim = s.user("kim").await;
    let lee = s.user("lee").await;
    let kids = s.identity.make_group("Kids", &[kim]).await.unwrap().id;
    let top = s.storage.top_folder(alex).await.unwrap();
    let holiday = s.storage.create_folder(top, "Holiday").await.unwrap().id;
    let photo = s
        .storage
        .write_file(holiday, "beach.jpg", &b"sand"[..])
        .await
        .unwrap()
        .id;
    s.share(holiday, sam, ShareLevel::Manager, alex)
        .await
        .unwrap();
    Family {
        s,
        alex,
        sam,
        kim,
        lee,
        kids,
        holiday,
        photo,
    }
}

#[tokio::test]
async fn a_manager_shares_below_manager() {
    let f = family().await;
    let s = &f.s;
    assert_eq!(s.access(f.sam, f.photo).await, Some(Access::Manager));

    s.share(f.holiday, f.kim, ShareLevel::Editor, f.sam)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Editor));
    s.share(f.holiday, f.kim, ShareLevel::Viewer, f.sam)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Viewer));
    s.by(f.sam).unshare(f.holiday, f.kim, f.sam).await.unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, None);

    // Inside the folder too, and with groups.
    s.share(f.photo, f.lee, ShareLevel::Commenter, f.sam)
        .await
        .unwrap();
    assert_eq!(s.access(f.lee, f.photo).await, Some(Access::Commenter));
    s.share_with_group(f.holiday, f.kids, ShareLevel::Editor, f.sam)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Editor));
    s.by(f.sam)
        .unshare_group(f.holiday, f.kids, f.sam)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, None);

    // But never a manager.
    assert!(matches!(
        s.share(f.holiday, f.kim, ShareLevel::Manager, f.sam).await,
        Err(Error::ManagersByOwner)
    ));
    assert!(matches!(
        s.share_with_group(f.holiday, f.kids, ShareLevel::Manager, f.sam)
            .await,
        Err(Error::ManagersByOwner)
    ));
    assert_eq!(s.access(f.kim, f.photo).await, None);

    // The owner's shares are logged as the manager's.
    let shared = s
        .activity(f.alex, f.holiday)
        .await
        .into_iter()
        .find(|event| event.action == Action::Shared && event.other == Some(f.lee))
        .unwrap();
    assert_eq!(shared.actor, Some(f.sam));
    assert_eq!(shared.owner, Some(f.alex));
}

#[tokio::test]
async fn only_the_owner_changes_a_manager() {
    let f = family().await;
    let s = &f.s;
    s.share(f.holiday, f.kim, ShareLevel::Manager, f.alex)
        .await
        .unwrap();
    s.share_with_group(f.holiday, f.kids, ShareLevel::Manager, f.alex)
        .await
        .unwrap();

    // Another manager can't lower, remove, or replace them, nor themselves.
    assert!(matches!(
        s.share(f.holiday, f.kim, ShareLevel::Editor, f.sam).await,
        Err(Error::ManagersByOwner)
    ));
    assert!(matches!(
        s.by(f.sam).unshare(f.holiday, f.kim, f.sam).await,
        Err(Error::ManagersByOwner)
    ));
    assert!(matches!(
        s.by(f.sam).unshare(f.holiday, f.sam, f.sam).await,
        Err(Error::ManagersByOwner)
    ));
    assert!(matches!(
        s.by(f.sam).unshare_group(f.holiday, f.kids, f.sam).await,
        Err(Error::ManagersByOwner)
    ));
    assert!(matches!(
        s.by(f.sam).unshare_all(f.holiday, f.sam).await,
        Err(Error::NotOwner)
    ));
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Manager));

    // The owner can.
    s.share(f.holiday, f.kim, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    s.by(f.alex)
        .unshare_group(f.holiday, f.kids, f.alex)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Editor));
    let removed = s.by(f.alex).unshare_all(f.holiday, f.alex).await.unwrap();
    assert_eq!(removed.people.len(), 2);
    assert_eq!(s.access(f.sam, f.photo).await, None);
}

#[tokio::test]
async fn a_manager_through_a_group_shares_too() {
    let f = family().await;
    let s = &f.s;
    s.share_with_group(f.holiday, f.kids, ShareLevel::Manager, f.alex)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Manager));
    s.share(f.holiday, f.lee, ShareLevel::Viewer, f.kim)
        .await
        .unwrap();
    assert_eq!(s.access(f.lee, f.photo).await, Some(Access::Viewer));

    // Leaving the group takes it away on the next request.
    s.identity.set_group_members(f.kids, &[]).await.unwrap();
    assert!(matches!(
        s.share(f.holiday, f.lee, ShareLevel::Editor, f.kim).await,
        Err(Error::NotFound)
    ));
}

#[tokio::test]
async fn editors_and_people_without_access_cant_share() {
    let f = family().await;
    let s = &f.s;
    s.share(f.holiday, f.kim, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    assert!(matches!(
        s.share(f.holiday, f.lee, ShareLevel::Viewer, f.kim).await,
        Err(Error::NotSharer)
    ));
    assert!(matches!(
        s.by(f.kim).unshare(f.holiday, f.sam, f.kim).await,
        Err(Error::NotSharer)
    ));
    assert!(matches!(
        s.by(f.kim).unshare_all(f.holiday, f.kim).await,
        Err(Error::NotOwner)
    ));
    // Someone who can't open it learns nothing about it.
    assert!(matches!(
        s.share(f.holiday, f.kim, ShareLevel::Viewer, f.lee).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        s.by(f.lee).unshare_all(f.holiday, f.lee).await,
        Err(Error::NotFound)
    ));
    assert_eq!(s.access(f.lee, f.photo).await, None);
}

#[tokio::test]
async fn managers_see_sharing_in_activity_but_not_the_trash() {
    let f = family().await;
    let s = &f.s;
    s.share(f.holiday, f.kim, ShareLevel::Viewer, f.alex)
        .await
        .unwrap();
    s.storage.delete(f.photo).await.unwrap();
    s.storage.delete_forever(f.photo).await.unwrap();

    let actions = |events: Vec<Event>| -> Vec<(Action, Option<UserId>)> {
        events
            .into_iter()
            .map(|event| (event.action, event.other))
            .collect()
    };
    let sam = actions(s.activity(f.sam, f.holiday).await);
    assert!(sam.contains(&(Action::Shared, Some(f.kim))));
    assert!(!sam.iter().any(|(action, _)| *action == Action::Deleted));

    // A viewer sees only their own share.
    let kim = actions(s.activity(f.kim, f.holiday).await);
    assert!(kim.contains(&(Action::Shared, Some(f.kim))));
    assert!(!kim.contains(&(Action::Shared, Some(f.sam))));

    // The owner sees everything.
    let alex = actions(s.activity(f.alex, f.holiday).await);
    assert!(alex.contains(&(Action::Shared, Some(f.sam))));
    assert!(alex.iter().any(|(action, _)| *action == Action::Deleted));
}
