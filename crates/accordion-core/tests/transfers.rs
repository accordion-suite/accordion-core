//! Transferring ownership and requesting access (decision 35).

use accordion_core::db::Database;
use accordion_core::events::{Action, Actor, Events, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{Access, Error, ShareLevel, Storage, SyncChange};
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

    async fn share(&self, id: ItemId, with: UserId, level: ShareLevel, by: UserId) {
        self.by(by).share(id, with, level, by).await.unwrap();
    }

    /// The actions in `user`'s bell, newest first.
    async fn bell(&self, user: UserId) -> Vec<Action> {
        self.events
            .notifications(user, 100)
            .await
            .unwrap()
            .into_iter()
            .map(|notice| notice.event.action)
            .collect()
    }
}

/// Alex owns "Family", shared with the group "Kids" as viewers and with
/// Lee as a commenter. Inside it, "Recipes" holds `soup.txt` and is shared
/// with Sam as an editor. Kim is in "Kids". Gus is a guest.
struct Family {
    s: Server,
    alex: UserId,
    sam: UserId,
    kim: UserId,
    lee: UserId,
    gus: UserId,
    kids: GroupId,
    family: ItemId,
    recipes: ItemId,
    soup: ItemId,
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
    let alex = s.user("alex", Role::User).await;
    let sam = s.user("sam", Role::User).await;
    let kim = s.user("kim", Role::User).await;
    let lee = s.user("lee", Role::User).await;
    let gus = s.user("gus", Role::Guest).await;
    let kids = s.identity.make_group("Kids", &[kim]).await.unwrap().id;
    let top = s.storage.top_folder(alex).await.unwrap();
    let alexs = s.by(alex);
    let family = alexs.create_folder(top, "Family").await.unwrap().id;
    let recipes = alexs.create_folder(family, "Recipes").await.unwrap().id;
    let soup = alexs
        .write_file(recipes, "soup.txt", &b"leek"[..])
        .await
        .unwrap()
        .id;
    alexs
        .share_with_group(family, kids, ShareLevel::Viewer, alex)
        .await
        .unwrap();
    s.share(family, lee, ShareLevel::Commenter, alex).await;
    s.share(recipes, sam, ShareLevel::Editor, alex).await;
    Family {
        s,
        alex,
        sam,
        kim,
        lee,
        gus,
        kids,
        family,
        recipes,
        soup,
    }
}

#[tokio::test]
async fn an_accepted_item_moves_to_the_new_owner_and_nobody_loses_access() {
    let f = family().await;
    let s = &f.s;
    // Something Alex deleted from inside it stays Alex's.
    let old = s
        .by(f.alex)
        .write_file(f.recipes, "old.txt", &b"stale"[..])
        .await
        .unwrap()
        .id;
    s.by(f.alex).delete(old).await.unwrap();
    // Sam has a "Recipes" already.
    let sams_top = s.storage.top_folder(f.sam).await.unwrap();
    s.by(f.sam)
        .create_folder(sams_top, "Recipes")
        .await
        .unwrap();
    let start = s.storage.sync_start(f.alex).await.unwrap();

    let offer = s
        .storage
        .offer_ownership(f.recipes, f.sam, f.alex)
        .await
        .unwrap();
    assert_eq!((offer.from, offer.to, offer.size), (f.alex, f.sam, 4));
    assert_eq!(s.bell(f.sam).await.first(), Some(&Action::OwnershipOffered));
    for who in [f.alex, f.sam] {
        assert_eq!(
            s.storage.ownership_offer(f.recipes, who).await.unwrap(),
            Some(offer.clone())
        );
    }
    assert_eq!(
        s.storage.ownership_offer(f.recipes, f.kim).await.unwrap(),
        None
    );
    assert_eq!(
        s.storage.ownership_offers(f.sam).await.unwrap(),
        vec![offer]
    );

    let recipes = s
        .by(f.sam)
        .accept_ownership(f.recipes, f.sam)
        .await
        .unwrap();
    assert_eq!(recipes.owner, f.sam);
    assert_eq!(recipes.parent, Some(sams_top));
    assert_eq!(recipes.name, "Recipes (2)");
    let soup = s.storage.item(f.soup).await.unwrap().unwrap();
    assert_eq!((soup.owner, soup.parent), (f.sam, Some(f.recipes)));
    assert!(s.storage.ownership_offers(f.sam).await.unwrap().is_empty());

    // Everyone keeps what they had, the old owner edits, and the new owner's
    // own share is gone.
    assert_eq!(s.access(f.sam, f.soup).await, Some(Access::Owner));
    assert_eq!(s.access(f.alex, f.soup).await, Some(Access::Editor));
    assert_eq!(s.access(f.kim, f.soup).await, Some(Access::Viewer));
    assert_eq!(s.access(f.lee, f.soup).await, Some(Access::Commenter));
    let shares = s.storage.shares(f.recipes).await.unwrap();
    let mut levels: Vec<(UserId, ShareLevel)> = shares
        .iter()
        .map(|share| (share.user, share.level))
        .collect();
    levels.sort();
    let mut expected = vec![(f.alex, ShareLevel::Editor), (f.lee, ShareLevel::Commenter)];
    expected.sort();
    assert_eq!(levels, expected);
    let groups = s.storage.group_shares(f.recipes).await.unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        (groups[0].group, groups[0].level),
        (f.kids, ShareLevel::Viewer)
    );
    // The folder it left is as it was.
    assert!(s.storage.children(f.family).await.unwrap().is_empty());
    assert_eq!(s.access(f.kim, f.family).await, Some(Access::Viewer));

    // Its space moved, apart from what's in Alex's trash.
    assert_eq!(s.storage.usage(f.sam).await.unwrap().used, 4);
    assert_eq!(s.storage.usage(f.alex).await.unwrap().used, 5);
    let trash = s.storage.trash(f.alex).await.unwrap();
    assert_eq!(trash.len(), 1);
    assert_eq!(trash[0].id, old);
    assert_eq!(trash[0].owner, f.alex);
    let alexs_top = s.storage.top_folder(f.alex).await.unwrap();
    assert_eq!(trash[0].parent, Some(alexs_top));
    assert!(s.storage.trash(f.sam).await.unwrap().is_empty());

    // Alex hears, and its history comes along, in Sam's My Drive too.
    assert_eq!(
        s.bell(f.alex).await.first(),
        Some(&Action::OwnershipTransferred)
    );
    let history = s
        .events
        .activity(f.sam, f.recipes, None, 100)
        .await
        .unwrap();
    assert_eq!(history[0].action, Action::OwnershipTransferred);
    assert!(
        history
            .iter()
            .any(|event| event.action == Action::Added && event.item == Some(f.soup))
    );
    let my_drive = s.events.activity(f.sam, sams_top, None, 100).await.unwrap();
    assert!(my_drive.iter().any(|event| event.item == Some(f.soup)));
    // The offer itself is in nobody's activity.
    assert!(
        !history
            .iter()
            .any(|event| event.action == Action::OwnershipOffered)
    );

    // Alex's devices hear it's shared with them now.
    let changes = s.storage.changes(f.alex, &start.cursor).await.unwrap();
    let synced = changes
        .changes
        .iter()
        .find_map(|change| match change {
            SyncChange::Changed(item) if item.item.id == f.recipes => Some(item),
            _ => None,
        })
        .expect("Alex's devices hear about it");
    assert_eq!(synced.access, Access::Editor);
    assert_eq!(synced.parent, None);
    assert!(synced.whole);
}

#[tokio::test]
async fn accepting_needs_room() {
    let f = family().await;
    let s = &f.s;
    s.storage.set_quota(f.sam, Some(3)).await.unwrap();
    s.storage
        .offer_ownership(f.recipes, f.sam, f.alex)
        .await
        .unwrap();
    assert!(matches!(
        s.by(f.sam).accept_ownership(f.recipes, f.sam).await,
        Err(Error::QuotaFull)
    ));
    assert_eq!(
        s.storage.item(f.recipes).await.unwrap().unwrap().owner,
        f.alex
    );
    assert_eq!(s.storage.ownership_offers(f.sam).await.unwrap().len(), 1);

    s.storage.set_quota(f.sam, Some(4)).await.unwrap();
    s.by(f.sam)
        .accept_ownership(f.recipes, f.sam)
        .await
        .unwrap();
}

#[tokio::test]
async fn only_the_owner_offers_and_only_to_someone_its_shared_with() {
    let f = family().await;
    let s = &f.s;
    s.share(f.family, f.sam, ShareLevel::Manager, f.alex).await;
    let offer = |id, to, by| s.storage.offer_ownership(id, to, by);
    assert!(matches!(
        offer(f.recipes, f.lee, f.sam).await,
        Err(Error::NotOwner)
    ));
    let stranger = s.user("max", Role::User).await;
    assert!(matches!(
        offer(f.recipes, f.sam, stranger).await,
        Err(Error::NotFound)
    ));
    // Lee reaches it only through "Family".
    assert!(matches!(
        offer(f.recipes, f.lee, f.alex).await,
        Err(Error::OfferNeedsShare)
    ));
    assert!(matches!(
        offer(f.recipes, f.alex, f.alex).await,
        Err(Error::GiveToSelf)
    ));
    s.share(f.recipes, f.gus, ShareLevel::Viewer, f.alex).await;
    assert!(matches!(
        offer(f.recipes, f.gus, f.alex).await,
        Err(Error::GuestOwner)
    ));
    let top = s.storage.top_folder(f.alex).await.unwrap();
    assert!(matches!(
        offer(top, f.sam, f.alex).await,
        Err(Error::TopFolder)
    ));
    // Someone who wasn't offered it can't accept it.
    offer(f.recipes, f.sam, f.alex).await.unwrap();
    assert!(matches!(
        s.by(f.lee).accept_ownership(f.recipes, f.lee).await,
        Err(Error::NoOffer)
    ));
    assert!(matches!(
        s.by(f.lee).decline_ownership(f.recipes, f.lee).await,
        Err(Error::NoOffer)
    ));
    assert!(matches!(
        s.storage.cancel_ownership_offer(f.recipes, f.sam).await,
        Err(Error::NotOwner)
    ));
}

#[tokio::test]
async fn an_offer_ends_when_canceled_declined_unshared_or_trashed() {
    let f = family().await;
    let s = &f.s;
    let offer = || s.storage.offer_ownership(f.recipes, f.sam, f.alex);
    let waiting = || async { s.storage.ownership_offer(f.recipes, f.alex).await.unwrap() };

    offer().await.unwrap();
    s.storage
        .cancel_ownership_offer(f.recipes, f.alex)
        .await
        .unwrap();
    assert_eq!(waiting().await, None);
    assert!(matches!(
        s.by(f.sam).accept_ownership(f.recipes, f.sam).await,
        Err(Error::NoOffer)
    ));

    offer().await.unwrap();
    s.by(f.sam)
        .decline_ownership(f.recipes, f.sam)
        .await
        .unwrap();
    assert_eq!(waiting().await, None);
    assert_eq!(
        s.bell(f.alex).await.first(),
        Some(&Action::OwnershipDeclined)
    );

    offer().await.unwrap();
    s.by(f.alex)
        .unshare(f.recipes, f.sam, f.alex)
        .await
        .unwrap();
    assert_eq!(waiting().await, None);
    // Sharing again doesn't bring it back.
    s.share(f.recipes, f.sam, ShareLevel::Editor, f.alex).await;
    assert_eq!(waiting().await, None);

    // The folder it's in going to the trash ends it, and coming back
    // doesn't bring it back.
    offer().await.unwrap();
    s.by(f.alex).delete(f.family).await.unwrap();
    assert_eq!(waiting().await, None);
    s.by(f.alex).restore(f.family).await.unwrap();
    assert_eq!(waiting().await, None);

    // Offering it to someone else replaces the offer.
    offer().await.unwrap();
    s.share(f.recipes, f.lee, ShareLevel::Viewer, f.alex).await;
    s.storage
        .offer_ownership(f.recipes, f.lee, f.alex)
        .await
        .unwrap();
    assert!(s.storage.ownership_offers(f.sam).await.unwrap().is_empty());
    assert_eq!(s.storage.ownership_offers(f.lee).await.unwrap().len(), 1);
}

#[tokio::test]
async fn requests_for_access_reach_the_owner_and_managers() {
    let f = family().await;
    let s = &f.s;
    s.share(f.family, f.sam, ShareLevel::Manager, f.alex).await;
    let stranger = s.user("max", Role::User).await;
    let editor = s.user("eve", Role::User).await;
    s.share(f.family, editor, ShareLevel::Editor, f.alex).await;

    s.by(stranger)
        .request_access(f.family, stranger, Some("  For the holiday photos  "))
        .await
        .unwrap();
    for who in [f.alex, f.sam] {
        assert_eq!(s.bell(who).await.first(), Some(&Action::AccessRequested));
        let requests = s.storage.access_requests(f.family, who).await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].user, stranger);
        assert_eq!(
            requests[0].message.as_deref(),
            Some("For the holiday photos")
        );
    }
    assert!(!s.bell(editor).await.contains(&Action::AccessRequested));
    assert!(matches!(
        s.storage.access_requests(f.family, editor).await,
        Err(Error::NotSharer)
    ));
    assert!(matches!(
        s.storage.access_requests(f.family, f.lee).await,
        Err(Error::NotSharer)
    ));
    let other = s.user("ola", Role::User).await;
    assert!(matches!(
        s.storage.access_requests(f.family, other).await,
        Err(Error::NotFound)
    ));

    // Asking again while it waits rings nobody's bell again.
    let rung = s.bell(f.alex).await.len();
    s.by(stranger)
        .request_access(f.family, stranger, None)
        .await
        .unwrap();
    assert_eq!(s.bell(f.alex).await.len(), rung);

    // Asking for what doesn't exist, or what they can open, does nothing,
    // and looks the same.
    s.by(stranger)
        .request_access(ItemId::generate(), stranger, None)
        .await
        .unwrap();
    s.by(f.kim)
        .request_access(f.family, f.kim, None)
        .await
        .unwrap();
    s.by(f.gus)
        .request_access(f.family, f.gus, None)
        .await
        .unwrap();
    assert_eq!(s.bell(f.alex).await.len(), rung);
    assert_eq!(
        s.storage
            .access_requests(f.family, f.alex)
            .await
            .unwrap()
            .len(),
        1
    );
    let long = "a".repeat(501);
    assert!(matches!(
        s.by(stranger)
            .request_access(f.recipes, stranger, Some(&long))
            .await,
        Err(Error::MessageTooLong)
    ));

    // A manager answers by sharing, which tells the person.
    s.share(f.family, stranger, ShareLevel::Viewer, f.sam).await;
    assert!(
        s.storage
            .access_requests(f.family, f.alex)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(s.bell(stranger).await.first(), Some(&Action::Shared));

    // Declining tells nobody.
    s.by(other)
        .request_access(f.family, other, None)
        .await
        .unwrap();
    s.storage
        .decline_access_request(f.family, other, f.alex)
        .await
        .unwrap();
    assert!(
        s.storage
            .access_requests(f.family, f.sam)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(s.bell(other).await.is_empty());
    assert!(matches!(
        s.storage
            .decline_access_request(f.family, other, editor)
            .await,
        Err(Error::NotSharer)
    ));

    // Requests are in nobody's activity.
    let history = s
        .events
        .activity(f.alex, f.family, None, 100)
        .await
        .unwrap();
    assert!(
        !history
            .iter()
            .any(|event| event.action == Action::AccessRequested)
    );
}
