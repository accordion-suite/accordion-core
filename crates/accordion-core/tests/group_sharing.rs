//! Sharing with a group: everyone in it gets the share while they're in it
//! (decision 35).

use accordion_core::db::Database;
use accordion_core::events::{Action, Actor, Events, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{Access, ShareLevel, Storage, SyncChange};
use accordion_types::{GroupId, ItemId, Role, UserId};

struct Server {
    _dir: tempfile::TempDir,
    storage: Storage,
    identity: Identity,
    events: Events,
}

impl Server {
    async fn user(&self, username: &str, role: Role) -> UserId {
        self.identity
            .create_user(NewUser {
                username: username.into(),
                display_name: username.into(),
                role,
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

    async fn everyone(&self) -> GroupId {
        self.identity.groups().await.unwrap()[0].id
    }

    /// Every change for `user` after `cursor`, and the next cursor.
    async fn changes(&self, user: UserId, cursor: &str) -> (Vec<SyncChange>, String) {
        let page = self.storage.changes(user, cursor).await.unwrap();
        assert!(!page.more);
        (page.changes, page.cursor)
    }
}

/// Alex owns a "Holiday" folder with a photo in it. Sam and Kim are in
/// "Kids". Gus is a guest.
struct Family {
    s: Server,
    alex: UserId,
    sam: UserId,
    kim: UserId,
    gus: UserId,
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
    let alex = s.user("alex", Role::Owner).await;
    let sam = s.user("sam", Role::User).await;
    let kim = s.user("kim", Role::User).await;
    let gus = s.user("gus", Role::Guest).await;
    let kids = s.identity.make_group("Kids", &[sam]).await.unwrap().id;
    let top = s.storage.top_folder(alex).await.unwrap();
    let holiday = s.storage.create_folder(top, "Holiday").await.unwrap().id;
    let photo = s
        .storage
        .write_file(holiday, "beach.jpg", &b"sand"[..])
        .await
        .unwrap()
        .id;
    Family {
        s,
        alex,
        sam,
        kim,
        gus,
        kids,
        holiday,
        photo,
    }
}

#[tokio::test]
async fn a_groups_share_reaches_whoever_is_in_it() {
    let f = family().await;
    let s = &f.s;
    s.by(f.alex)
        .share_with_group(f.holiday, f.kids, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    assert_eq!(s.access(f.sam, f.photo).await, Some(Access::Editor));
    assert_eq!(s.access(f.kim, f.photo).await, None);

    // Joining and leaving count on the next check.
    s.identity
        .set_group_members(f.kids, &[f.sam, f.kim])
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Editor));
    s.identity
        .set_group_members(f.kids, &[f.kim])
        .await
        .unwrap();
    assert_eq!(s.access(f.sam, f.photo).await, None);

    // Shared with me names the group, and Shared by me lists it.
    let shared = s.storage.shared_with(f.kim).await.unwrap();
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].item.id, f.holiday);
    assert_eq!(shared[0].group, Some(f.kids));
    assert_eq!(shared[0].share.user, f.kim);
    assert!(s.storage.shared_with(f.sam).await.unwrap().is_empty());
    let out = s.storage.shared_by(f.alex).await.unwrap();
    assert_eq!(out.len(), 1);
    assert!(out[0].shares.is_empty());
    assert_eq!(out[0].groups[0].group, f.kids);
    assert_eq!(
        s.storage.shared_by_owner(f.alex).await.unwrap(),
        [f.holiday]
    );

    // Removing the group's share takes it away.
    s.by(f.alex)
        .unshare_group(f.holiday, f.kids, f.alex)
        .await
        .unwrap();
    assert_eq!(s.access(f.kim, f.photo).await, None);
    assert!(s.storage.shared_with(f.kim).await.unwrap().is_empty());
    let history = s.storage.share_history(f.holiday).await.unwrap();
    assert_eq!(history.len(), 2);
    assert!(history.iter().all(|event| event.group == Some(f.kids)));
    assert!(history.iter().all(|event| event.user.is_none()));
    assert_eq!(history[1].level, None);
}

#[tokio::test]
async fn the_highest_share_wins_and_each_item_is_listed_once() {
    let f = family().await;
    let s = &f.s;
    let alex = s.by(f.alex);
    alex.share(f.holiday, f.sam, ShareLevel::Viewer, f.alex)
        .await
        .unwrap();
    alex.share_with_group(f.holiday, f.kids, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    assert_eq!(s.access(f.sam, f.photo).await, Some(Access::Editor));

    // Listed once, as the share to Sam directly, at the group's level.
    let shared = s.storage.shared_with(f.sam).await.unwrap();
    assert_eq!(shared.len(), 1);
    assert_eq!(shared[0].group, None);
    assert_eq!(shared[0].share.level, ShareLevel::Editor);

    // Removing Sam's own share leaves what the group gives.
    alex.unshare(f.holiday, f.sam, f.alex).await.unwrap();
    assert_eq!(s.access(f.sam, f.photo).await, Some(Access::Editor));
    let removed = alex.unshare_all(f.holiday, f.alex).await.unwrap();
    assert!(removed.people.is_empty());
    assert_eq!(removed.groups.len(), 1);
    assert_eq!(s.access(f.sam, f.photo).await, None);
}

#[tokio::test]
async fn everyone_is_every_account_but_guests_including_new_ones() {
    let f = family().await;
    let s = &f.s;
    let everyone = s.everyone().await;
    s.by(f.alex)
        .share_with_group(f.holiday, everyone, ShareLevel::Viewer, f.alex)
        .await
        .unwrap();
    assert_eq!(s.access(f.sam, f.photo).await, Some(Access::Viewer));
    assert_eq!(s.access(f.kim, f.photo).await, Some(Access::Viewer));
    assert_eq!(s.access(f.gus, f.photo).await, None);
    // The owner is in Everyone too, and still the owner.
    assert_eq!(s.access(f.alex, f.photo).await, Some(Access::Owner));
    assert!(s.storage.shared_with(f.alex).await.unwrap().is_empty());

    let lee = s.user("lee", Role::User).await;
    assert_eq!(s.access(lee, f.photo).await, Some(Access::Viewer));
    let roots: Vec<ItemId> = s
        .storage
        .sync_start(lee)
        .await
        .unwrap()
        .roots
        .iter()
        .map(|root| root.item.id)
        .collect();
    assert!(roots.contains(&f.holiday));

    // The owner's own devices don't get it twice.
    let roots = s.storage.sync_start(f.alex).await.unwrap().roots;
    assert_eq!(
        roots
            .iter()
            .filter(|root| root.item.id == f.holiday)
            .count(),
        0
    );
}

#[tokio::test]
async fn joining_and_leaving_reach_peoples_devices() {
    let f = family().await;
    let s = &f.s;
    s.by(f.alex)
        .share_with_group(f.holiday, f.kids, ShareLevel::Viewer, f.alex)
        .await
        .unwrap();
    let cursor = s.storage.sync_start(f.kim).await.unwrap().cursor;

    s.identity
        .set_group_members(f.kids, &[f.sam, f.kim])
        .await
        .unwrap();
    let (changes, cursor) = s.changes(f.kim, &cursor).await;
    match changes.as_slice() {
        [SyncChange::Changed(entry)] => {
            assert_eq!(entry.item.id, f.holiday);
            assert!(entry.whole);
            assert_eq!(entry.parent, None);
        }
        other => panic!("expected the shared folder, got {other:?}"),
    }

    s.identity
        .set_group_members(f.kids, &[f.sam])
        .await
        .unwrap();
    let (changes, _) = s.changes(f.kim, &cursor).await;
    assert_eq!(changes, [SyncChange::Gone(f.holiday)]);
}

#[tokio::test]
async fn sharing_with_a_group_rings_each_members_bell() {
    let f = family().await;
    let s = &f.s;
    s.identity
        .set_group_members(f.kids, &[f.sam, f.kim])
        .await
        .unwrap();
    let everyone = s.everyone().await;
    s.by(f.alex)
        .share_with_group(f.holiday, everyone, ShareLevel::Viewer, f.alex)
        .await
        .unwrap();
    for user in [f.sam, f.kim] {
        let notices = s.events.notifications(user, 50).await.unwrap();
        let shared: Vec<_> = notices
            .iter()
            .filter(|notice| notice.event.action == Action::Shared)
            .collect();
        assert_eq!(shared.len(), 1, "one notice for each member");
        assert_eq!(shared[0].event.item, Some(f.holiday));
        assert_eq!(shared[0].event.details["name"], "Everyone");
    }
    // Not the person who shared it, nor a guest.
    for user in [f.alex, f.gus] {
        let notices = s.events.notifications(user, 50).await.unwrap();
        assert!(
            notices
                .iter()
                .all(|notice| notice.event.action != Action::Shared)
        );
    }
}

#[tokio::test]
async fn deleting_a_group_removes_its_shares() {
    let f = family().await;
    let s = &f.s;
    s.by(f.alex)
        .share_with_group(f.holiday, f.kids, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    assert_eq!(s.storage.group_share_count(f.kids).await.unwrap(), 1);
    let cursor = s.storage.sync_start(f.sam).await.unwrap().cursor;

    s.identity.delete_group(f.kids).await.unwrap();
    assert_eq!(s.access(f.sam, f.photo).await, None);
    assert!(s.storage.group_shares(f.holiday).await.unwrap().is_empty());
    assert!(s.storage.shared_by(f.alex).await.unwrap().is_empty());
    let (changes, _) = s.changes(f.sam, &cursor).await;
    assert_eq!(changes, [SyncChange::Gone(f.holiday)]);
    // The item's history says the group lost it, and who by.
    let history = s.storage.share_history(f.holiday).await.unwrap();
    let last = history.last().unwrap();
    assert_eq!(
        (last.group, last.level, last.by),
        (Some(f.kids), None, None)
    );
}

#[tokio::test]
async fn sharing_with_a_group_is_checked_like_sharing_with_a_person() {
    let f = family().await;
    let s = &f.s;
    let alex = s.by(f.alex);
    let top = s.storage.top_folder(f.alex).await.unwrap();
    assert!(
        alex.share_with_group(top, f.kids, ShareLevel::Viewer, f.alex)
            .await
            .is_err()
    );
    let missing = GroupId::generate();
    assert!(
        alex.share_with_group(f.holiday, missing, ShareLevel::Viewer, f.alex)
            .await
            .is_err()
    );
    s.storage.delete(f.photo).await.unwrap();
    assert!(
        alex.share_with_group(f.photo, f.kids, ShareLevel::Viewer, f.alex)
            .await
            .is_err()
    );

    // Changing the level keeps one share.
    alex.share_with_group(f.holiday, f.kids, ShareLevel::Viewer, f.alex)
        .await
        .unwrap();
    alex.share_with_group(f.holiday, f.kids, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    let shares = s.storage.group_shares(f.holiday).await.unwrap();
    assert_eq!(shares.len(), 1);
    assert_eq!(shares[0].level, ShareLevel::Editor);
}
