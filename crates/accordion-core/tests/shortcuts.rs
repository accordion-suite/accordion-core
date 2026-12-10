//! Shortcuts in My Drive (decision 35).

use accordion_core::db::Database;
use accordion_core::events::{Actor, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{Access, AppPlace, Error, LeaveFiles, ShareLevel, Shortcut, Storage};
use accordion_types::{GroupId, ItemId, Role, ShortcutId, UserId};

const NOTES: AppPlace = AppPlace {
    id: "notes",
    name: "Notes",
};

/// Alex owns "Family", shared with Sam as a viewer and with the group
/// "Kids" (Kim) as viewers. Inside it is `soup.txt`.
struct Family {
    _dir: tempfile::TempDir,
    storage: Storage,
    identity: Identity,
    alex: UserId,
    sam: UserId,
    kim: UserId,
    kids: GroupId,
    family: ItemId,
    soup: ItemId,
    sams_top: ItemId,
}

impl Family {
    fn by(&self, user: UserId) -> Storage {
        self.storage.acting_as(Actor::person(user, Via::Web))
    }

    async fn listed(&self, user: UserId, folder: ItemId) -> Vec<Shortcut> {
        self.storage.shortcuts(user, folder).await.unwrap()
    }

    async fn access(&self, user: UserId, id: ShortcutId) -> Option<Access> {
        let found = self.storage.shortcut(user, id).await.unwrap();
        found.item.map(|(_, access)| access)
    }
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

async fn family() -> Family {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db, identity.clone(), &dir.path().join("storage"))
        .await
        .unwrap();
    storage.add_place(NOTES);
    let alex = user(&identity, "alex").await;
    let sam = user(&identity, "sam").await;
    let kim = user(&identity, "kim").await;
    let kids = identity.make_group("Kids", &[kim]).await.unwrap().id;
    let top = storage.top_folder(alex).await.unwrap();
    let family = storage.create_folder(top, "Family").await.unwrap().id;
    let soup = storage
        .write_file(family, "soup.txt", &b"leek"[..])
        .await
        .unwrap()
        .id;
    storage
        .share(family, sam, ShareLevel::Viewer, alex)
        .await
        .unwrap();
    storage
        .share_with_group(family, kids, ShareLevel::Viewer, alex)
        .await
        .unwrap();
    let sams_top = storage.top_folder(sam).await.unwrap();
    Family {
        _dir: dir,
        storage,
        identity,
        alex,
        sam,
        kim,
        kids,
        family,
        soup,
        sams_top,
    }
}

#[tokio::test]
async fn a_shortcut_leads_to_a_shared_folder_and_only_its_maker_sees_it() {
    let f = family().await;
    let before = f.storage.sync_list(f.sam, f.sams_top, None).await.unwrap();

    let shortcut = f
        .storage
        .add_shortcut(f.sam, f.family, f.sams_top)
        .await
        .unwrap();
    assert_eq!(shortcut.name, "Family");
    assert!(shortcut.folder);
    assert_eq!(shortcut.parent, f.sams_top);
    assert_eq!(shortcut.target, f.family);
    let (item, access) = shortcut.item.clone().unwrap();
    assert_eq!(item.id, f.family);
    assert_eq!(access, Access::Viewer);
    assert_eq!(f.listed(f.sam, f.sams_top).await, vec![shortcut.clone()]);

    // A file works too.
    let soup = f
        .storage
        .add_shortcut(f.sam, f.soup, f.sams_top)
        .await
        .unwrap();
    assert_eq!(soup.name, "soup.txt");
    assert!(!soup.folder);

    // It keeps its own name when the folder is renamed.
    f.by(f.alex)
        .move_item(
            f.family,
            f.storage.top_folder(f.alex).await.unwrap(),
            "Our family",
        )
        .await
        .unwrap();
    let found = f.storage.shortcut(f.sam, shortcut.id).await.unwrap();
    assert_eq!(found.name, "Family");
    assert_eq!(found.item.unwrap().0.name, "Our family");

    // Nobody else sees it, and sync leaves it out.
    assert!(matches!(
        f.storage.shortcut(f.alex, shortcut.id).await,
        Err(Error::NoShortcut)
    ));
    assert!(f.listed(f.alex, f.sams_top).await.is_empty());
    let after = f.storage.sync_list(f.sam, f.sams_top, None).await.unwrap();
    assert_eq!(after, before);
}

#[tokio::test]
async fn a_shortcut_stays_without_its_item_while_access_is_gone() {
    let f = family().await;
    let sams = f
        .storage
        .add_shortcut(f.sam, f.family, f.sams_top)
        .await
        .unwrap()
        .id;
    let kims_top = f.storage.top_folder(f.kim).await.unwrap();
    let kims = f
        .storage
        .add_shortcut(f.kim, f.soup, kims_top)
        .await
        .unwrap()
        .id;

    f.storage.unshare(f.family, f.sam, f.alex).await.unwrap();
    assert_eq!(f.access(f.sam, sams).await, None);
    let listed = f.listed(f.sam, f.sams_top).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].name, "Family");
    assert!(listed[0].folder);
    f.storage
        .share(f.family, f.sam, ShareLevel::Editor, f.alex)
        .await
        .unwrap();
    assert_eq!(f.access(f.sam, sams).await, Some(Access::Editor));

    // Leaving the group that gave access.
    f.identity.set_group_members(f.kids, &[]).await.unwrap();
    assert_eq!(f.access(f.kim, kims).await, None);
    f.identity
        .set_group_members(f.kids, &[f.kim])
        .await
        .unwrap();
    assert_eq!(f.access(f.kim, kims).await, Some(Access::Viewer));

    // The trash, and deleting for good.
    f.by(f.alex).delete(f.soup).await.unwrap();
    assert_eq!(f.access(f.kim, kims).await, None);
    f.by(f.alex).restore(f.soup).await.unwrap();
    assert_eq!(f.access(f.kim, kims).await, Some(Access::Viewer));
    f.by(f.alex).delete(f.soup).await.unwrap();
    f.by(f.alex).delete_forever(f.soup).await.unwrap();
    assert_eq!(f.access(f.kim, kims).await, None);
    assert_eq!(f.listed(f.kim, kims_top).await[0].name, "soup.txt");
}

#[tokio::test]
async fn shortcuts_go_only_in_your_own_my_drive() {
    let f = family().await;
    let notes = f.storage.place_folder(f.sam, "notes").await.unwrap();
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.soup, notes).await,
        Err(Error::ShortcutPlace)
    ));
    // Someone else's folder, even one Sam can open.
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.soup, f.family).await,
        Err(Error::ShortcutPlace)
    ));
    let alexs_top = f.storage.top_folder(f.alex).await.unwrap();
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.soup, alexs_top).await,
        Err(Error::NotFound)
    ));
    let note = f
        .by(f.sam)
        .write_file(f.sams_top, "list.txt", &b"eggs"[..])
        .await
        .unwrap()
        .id;
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.soup, note).await,
        Err(Error::NotAFolder)
    ));
    let old = f
        .by(f.sam)
        .create_folder(f.sams_top, "Old")
        .await
        .unwrap()
        .id;
    f.by(f.sam).delete(old).await.unwrap();
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.soup, old).await,
        Err(Error::InTrash)
    ));

    // What it leads to has to be something Sam can open.
    let private = f
        .storage
        .write_file(alexs_top, "private.txt", &b"mine"[..])
        .await
        .unwrap()
        .id;
    assert!(matches!(
        f.storage.add_shortcut(f.sam, private, f.sams_top).await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.sams_top, f.sams_top).await,
        Err(Error::TopFolder)
    ));

    // One shortcut to an item in each folder.
    let kitchen = f
        .by(f.sam)
        .create_folder(f.sams_top, "Kitchen")
        .await
        .unwrap()
        .id;
    f.storage
        .add_shortcut(f.sam, f.soup, f.sams_top)
        .await
        .unwrap();
    assert!(matches!(
        f.storage.add_shortcut(f.sam, f.soup, f.sams_top).await,
        Err(Error::ShortcutExists)
    ));
    f.storage
        .add_shortcut(f.sam, f.soup, kitchen)
        .await
        .unwrap();
}

#[tokio::test]
async fn renaming_moving_removing_and_putting_back() {
    let f = family().await;
    let id = f
        .storage
        .add_shortcut(f.sam, f.family, f.sams_top)
        .await
        .unwrap()
        .id;
    let renamed = f
        .storage
        .rename_shortcut(f.sam, id, "Alex's family")
        .await
        .unwrap();
    assert_eq!(renamed.name, "Alex's family");
    assert!(matches!(
        f.storage.rename_shortcut(f.sam, id, "a/b").await,
        Err(Error::InvalidName)
    ));
    assert!(matches!(
        f.storage.rename_shortcut(f.kim, id, "Mine").await,
        Err(Error::NoShortcut)
    ));

    let kitchen = f
        .by(f.sam)
        .create_folder(f.sams_top, "Kitchen")
        .await
        .unwrap()
        .id;
    let moved = f.storage.move_shortcut(f.sam, id, kitchen).await.unwrap();
    assert_eq!(moved.parent, kitchen);
    assert!(f.listed(f.sam, f.sams_top).await.is_empty());
    assert_eq!(f.listed(f.sam, kitchen).await.len(), 1);
    assert!(matches!(
        f.storage.move_shortcut(f.sam, id, f.family).await,
        Err(Error::ShortcutPlace)
    ));
    let other = f
        .storage
        .add_shortcut(f.sam, f.family, f.sams_top)
        .await
        .unwrap()
        .id;
    assert!(matches!(
        f.storage.move_shortcut(f.sam, other, kitchen).await,
        Err(Error::ShortcutExists)
    ));

    // Removing it can be undone, unless another took its place.
    f.storage.remove_shortcut(f.sam, other).await.unwrap();
    assert!(f.listed(f.sam, f.sams_top).await.is_empty());
    assert!(matches!(
        f.storage.shortcut(f.sam, other).await,
        Err(Error::NoShortcut)
    ));
    let back = f.storage.restore_shortcut(f.sam, other).await.unwrap();
    assert_eq!(back.parent, f.sams_top);
    assert!(matches!(
        f.storage.restore_shortcut(f.sam, other).await,
        Err(Error::NoShortcut)
    ));
    f.storage.remove_shortcut(f.sam, id).await.unwrap();
    f.storage
        .add_shortcut(f.sam, f.family, kitchen)
        .await
        .unwrap();
    assert!(matches!(
        f.storage.restore_shortcut(f.sam, id).await,
        Err(Error::ShortcutExists)
    ));

    // A shortcut goes with its folder: into the trash, then for good.
    f.by(f.sam).delete(kitchen).await.unwrap();
    let inside = f.listed(f.sam, kitchen).await[0].id;
    assert!(matches!(
        f.storage.rename_shortcut(f.sam, inside, "Gone").await,
        Err(Error::InTrash)
    ));
    f.by(f.sam).delete_forever(kitchen).await.unwrap();
    assert!(matches!(
        f.storage.shortcut(f.sam, inside).await,
        Err(Error::NoShortcut)
    ));
}

#[tokio::test]
async fn shortcuts_stay_their_makers_when_a_folder_changes_hands() {
    let f = family().await;
    let kitchen = f
        .by(f.sam)
        .create_folder(f.sams_top, "Kitchen")
        .await
        .unwrap()
        .id;
    let id = f
        .storage
        .add_shortcut(f.sam, f.soup, kitchen)
        .await
        .unwrap()
        .id;

    // Sam gives Kitchen to Alex. The shortcut stays Sam's, and Alex
    // doesn't see it.
    f.storage
        .share(kitchen, f.alex, ShareLevel::Viewer, f.sam)
        .await
        .unwrap();
    f.storage
        .offer_ownership(kitchen, f.alex, f.sam)
        .await
        .unwrap();
    f.storage.accept_ownership(kitchen, f.alex).await.unwrap();
    assert_eq!(f.listed(f.sam, kitchen).await[0].id, id);
    assert!(f.listed(f.alex, kitchen).await.is_empty());
    // It can't be moved into Alex's folder again from elsewhere.
    let top = f
        .by(f.sam)
        .create_folder(f.sams_top, "Top")
        .await
        .unwrap()
        .id;
    f.storage.move_shortcut(f.sam, id, top).await.unwrap();
    assert!(matches!(
        f.storage.move_shortcut(f.sam, id, kitchen).await,
        Err(Error::ShortcutPlace)
    ));

    // Removing Sam's account removes their shortcuts.
    f.storage
        .remove_owner(
            f.sam,
            LeaveFiles::GiveTo {
                owner: f.alex,
                folder_name: "Sam's files".into(),
            },
        )
        .await
        .unwrap();
    assert!(f.listed(f.sam, top).await.is_empty());
    assert!(f.listed(f.alex, top).await.is_empty());
}
