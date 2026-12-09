//! Giving an item to someone else, and asking for access to one (decision
//! 35).
//!
//! The owner offers an item to someone it's shared with, who accepts it if
//! they have room. Everything in a folder tree has one owner, so accepting
//! moves the item into the new owner's tree, to the top of the same place.
//! Nobody loses access: shares on folders above it become shares on the
//! item, and the old owner becomes an editor. What the old owner had moved
//! to the trash from inside it stays theirs.
//!
//! Someone who can't open an item can ask for access. Asking for something
//! that doesn't exist, or that they can already open, does nothing, and
//! looks the same, so a request never shows what exists.

use std::collections::{HashMap, HashSet};

use accordion_types::{GroupId, ItemId, Role, UserId};
use rusqlite::{Connection, OptionalExtension, Row};

use super::shares::{self, access, check_sharer, people_with_access};
use super::{
    Access, Change, Error, Item, MY_DRIVE, ShareLevel, Storage, changes, check_space, free_name,
    insert_top, item, item_or_missing, location, top_in,
};
use crate::db;
use crate::events::{self, Action, Actor, NewEvent};
use crate::live::{self, Hint};
use crate::sql_now;

/// The longest message someone can send with a request for access, in
/// characters.
pub const MAX_REQUEST_MESSAGE: usize = 500;

/// How long a request for access waits for an answer.
const REQUESTS_WAIT: &str = "-30 days";

/// An owner's offer to give an item to someone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Offer {
    pub item: ItemId,
    /// The owner who offered it.
    pub from: UserId,
    /// Who it's offered to.
    pub to: UserId,
    pub created_at: String,
    /// The space it would take in the new owner's storage: every version
    /// of every file in it, leaving out what's in the trash.
    pub size: u64,
}

/// Someone's request for access to an item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessRequest {
    pub item: ItemId,
    pub user: UserId,
    pub message: Option<String>,
    pub created_at: String,
}

impl Storage {
    /// Offers an item to `to`, who may accept it with
    /// [`Storage::accept_ownership`]. Only its owner, `by`, may offer it,
    /// and only to someone it's shared with directly. An earlier offer of
    /// the item to someone else is replaced.
    pub async fn offer_ownership(
        &self,
        id: ItemId,
        to: UserId,
        by: UserId,
    ) -> Result<Offer, Error> {
        let user = self
            .inner
            .identity
            .user(to)
            .await?
            .ok_or(Error::UserNotFound)?;
        if user.role == Role::Guest {
            return Err(Error::GuestOwner);
        }
        let actor = Actor {
            user: Some(by),
            ..self.actor
        };
        self.inner
            .db
            .write(move |tx| {
                let item = owned(tx, id, by)?;
                if item.parent.is_none() {
                    return Err(Error::TopFolder);
                }
                if !location(tx, id)?.visible {
                    return Err(Error::InTrash);
                }
                if to == by {
                    return Err(Error::GiveToSelf);
                }
                if shares::share(tx, id, to)?.is_none() {
                    return Err(Error::OfferNeedsShare);
                }
                if let Some(offer) = offer(tx, id)?
                    && offer.to == to
                    && offer.from == by
                {
                    return Ok(offer);
                }
                let replaced = offer(tx, id)?;
                tx.execute(
                    concat!(
                        "INSERT INTO storage_ownership_offers (item_id, from_id, to_id, created_at)
                         VALUES (?1, ?2, ?3, ",
                        sql_now!(),
                        ") ON CONFLICT (item_id) DO UPDATE SET from_id = excluded.from_id,
                             to_id = excluded.to_id, created_at = excluded.created_at"
                    ),
                    (id.as_uuid(), by.as_uuid(), to.as_uuid()),
                )?;
                if let Some(replaced) = replaced {
                    db::hint(Hint::person(live::NOTIFICATIONS, replaced.to));
                }
                events::record(
                    tx,
                    actor,
                    &NewEvent::about(Action::OwnershipOffered, id, by).other(to),
                )?;
                offer(tx, id)?.ok_or(Error::NotFound)
            })
            .await
    }

    /// The offer waiting for an item, if there is one. Only its owner and
    /// the person it's offered to see it; anyone else gets `None`.
    pub async fn ownership_offer(&self, id: ItemId, by: UserId) -> Result<Option<Offer>, Error> {
        self.inner
            .db
            .read(move |conn| {
                Ok(offer(conn, id)?.filter(|offer| offer.from == by || offer.to == by))
            })
            .await
    }

    /// Every offer waiting for `to`, newest first.
    pub async fn ownership_offers(&self, to: UserId) -> Result<Vec<Offer>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let ids: Vec<ItemId> = conn
                    .prepare(
                        "SELECT item_id FROM storage_ownership_offers WHERE to_id = ?1
                         ORDER BY created_at DESC",
                    )?
                    .query_map([to.as_uuid()], |row| Ok(ItemId::from_uuid(row.get(0)?)))?
                    .collect::<Result<_, _>>()?;
                let mut offers = Vec::new();
                for id in ids {
                    offers.extend(offer(conn, id)?.filter(|offer| offer.to == to));
                }
                Ok(offers)
            })
            .await
    }

    /// Takes back the offer of an item. Only its owner, `by`, may.
    pub async fn cancel_ownership_offer(&self, id: ItemId, by: UserId) -> Result<(), Error> {
        self.inner
            .db
            .write(move |tx| {
                owned(tx, id, by)?;
                if let Some(offer) = offer(tx, id)? {
                    db::hint(Hint::person(live::NOTIFICATIONS, offer.to));
                }
                tx.execute(
                    "DELETE FROM storage_ownership_offers WHERE item_id = ?1",
                    [id.as_uuid()],
                )?;
                Ok(())
            })
            .await
    }

    /// Turns down the offer of an item to `by`, which tells the owner.
    pub async fn decline_ownership(&self, id: ItemId, by: UserId) -> Result<(), Error> {
        let actor = Actor {
            user: Some(by),
            ..self.actor
        };
        self.inner
            .db
            .write(move |tx| {
                let offer = offer(tx, id)?
                    .filter(|offer| offer.to == by)
                    .ok_or(Error::NoOffer)?;
                tx.execute(
                    "DELETE FROM storage_ownership_offers WHERE item_id = ?1",
                    [id.as_uuid()],
                )?;
                events::record(
                    tx,
                    actor,
                    &NewEvent::about(Action::OwnershipDeclined, id, offer.from).other(offer.from),
                )?;
                Ok(())
            })
            .await
    }

    /// Accepts the offer of an item to `by`, which makes it and everything
    /// inside it theirs, at the top of the same place in their storage. It
    /// needs room for every version of every file in it.
    pub async fn accept_ownership(&self, id: ItemId, by: UserId) -> Result<Item, Error> {
        let actor = Actor {
            user: Some(by),
            ..self.actor
        };
        let _changes = self.inner.changes.lock().await;
        let before = self.view_path(id).await?;
        // The new owner's top folder of the same place is named as the old
        // owner's is, in case it has to be made.
        let (place, top_name) = self
            .inner
            .db
            .read(move |conn| {
                let location = location(conn, id)?;
                Ok::<_, Error>((location.place, location.top_name))
            })
            .await?;
        let place = place.unwrap_or_else(|| MY_DRIVE.to_owned());
        let item =
            self.inner
                .db
                .write(move |tx| {
                    let offer = offer(tx, id)?
                        .filter(|offer| offer.to == by)
                        .ok_or(Error::NoOffer)?;
                    let item = item(tx, id)?.ok_or(Error::NoOffer)?;
                    let from = offer.from;
                    check_space(tx, by, offer.size, None)?;

                    let inside = inside(tx, id)?;
                    let trashed: Vec<ItemId> = trashed_inside(tx, &inside)?;
                    let reached_before = people_with_access(tx, id)?;
                    let carried = shares_above(tx, id)?;

                    // The new owner's top folder of the same place.
                    let top = match top_in(tx, by, &place)? {
                        Some(top) => top,
                        None => insert_top(tx, by, &place, &top_name)?,
                    };
                    let name = free_name(tx, top, &item.name)?;
                    // What the old owner deleted from inside it stays theirs.
                    if !trashed.is_empty() {
                        let their_top = match top_in(tx, from, &place)? {
                            Some(top) => top,
                            None => insert_top(tx, from, &place, &top_name)?,
                        };
                        for trashed in &trashed {
                            tx.execute(
                                "UPDATE storage_items SET parent_id = ?2 WHERE id = ?1",
                                (trashed.as_uuid(), their_top.as_uuid()),
                            )?;
                        }
                    }
                    let mut statement =
                        tx.prepare_cached("UPDATE storage_items SET owner_id = ?2 WHERE id = ?1")?;
                    for inner in &inside {
                        statement.execute((inner.as_uuid(), by.as_uuid()))?;
                    }
                    tx.execute(
                        "UPDATE storage_items SET parent_id = ?2, name = ?3 WHERE id = ?1",
                        (id.as_uuid(), top.as_uuid(), &name),
                    )?;

                    // They own it now, so their own shares on it go, and so do
                    // offers and their requests inside it.
                    let mut statement = tx.prepare_cached(
                        "DELETE FROM storage_shares WHERE item_id = ?1 AND user_id = ?2",
                    )?;
                    for inner in &inside {
                        statement.execute((inner.as_uuid(), by.as_uuid()))?;
                    }
                    let mut statement = tx.prepare_cached(
                        "DELETE FROM storage_ownership_offers WHERE item_id = ?1",
                    )?;
                    for inner in &inside {
                        statement.execute([inner.as_uuid()])?;
                    }
                    let mut statement = tx.prepare_cached(
                        "DELETE FROM storage_access_requests WHERE item_id = ?1 AND user_id = ?2",
                    )?;
                    for inner in &inside {
                        statement.execute((inner.as_uuid(), by.as_uuid()))?;
                    }

                    // Nobody loses access: what reached them through the folders
                    // above it is on the item now, and the old owner edits it.
                    let mut people = carried.people;
                    people
                        .entry(from)
                        .and_modify(|level| *level = (*level).max(ShareLevel::Editor))
                        .or_insert(ShareLevel::Editor);
                    people.remove(&by);
                    for (user, level) in people {
                        let level = match shares::share(tx, id, user)? {
                            Some(share) => share.level.max(level),
                            None => level,
                        };
                        tx.execute(
                        concat!(
                            "INSERT INTO storage_shares
                             (item_id, user_id, level, shared_by, created_at)
                             VALUES (?1, ?2, ?3, ?4, ",
                            sql_now!(),
                            ") ON CONFLICT (item_id, user_id) DO UPDATE SET level = excluded.level"
                        ),
                        (id.as_uuid(), user.as_uuid(), level.as_str(), from.as_uuid()),
                    )?;
                    }
                    for (group, level) in carried.groups {
                        let level = match shares::group_share(tx, id, group)? {
                            Some(share) => share.level.max(level),
                            None => level,
                        };
                        tx.execute(
                        concat!(
                            "INSERT INTO storage_group_shares
                             (item_id, group_id, level, shared_by, created_at)
                             VALUES (?1, ?2, ?3, ?4, ",
                            sql_now!(),
                            ") ON CONFLICT (item_id, group_id) DO UPDATE SET level = excluded.level"
                        ),
                        (id.as_uuid(), group.as_uuid(), level.as_str(), from.as_uuid()),
                    )?;
                    }

                    events::change_items_owner(tx, &inside, by)?;
                    events::record(
                        tx,
                        actor,
                        &NewEvent::about(Action::OwnershipTransferred, id, by)
                            .other(from)
                            .details(serde_json::json!({ "from": item.parent, "to": top })),
                    )?;
                    // Everyone who could open it before or can now lists it
                    // again, since where it is and what each may do with what's
                    // inside changed.
                    let mut reached: HashSet<UserId> = reached_before.into_iter().collect();
                    reached.extend(people_with_access(tx, id)?);
                    changes::note(tx, id, reached.into_iter().map(|user| (user, true)))?;
                    item_or_missing(tx, id)
                })
                .await?;
        self.update_view(Change::Move { id, before }).await;
        Ok(item)
    }

    /// Asks for access to an item for `by`, with a message for whoever
    /// answers. The owner and whoever manages it hear about it. Asking for
    /// something that doesn't exist, that's in the trash, or that `by` can
    /// already open does nothing, and so does asking again while a request
    /// waits.
    pub async fn request_access(
        &self,
        id: ItemId,
        by: UserId,
        message: Option<&str>,
    ) -> Result<(), Error> {
        let message = message
            .map(str::trim)
            .filter(|message| !message.is_empty())
            .map(str::to_owned);
        if message
            .as_ref()
            .is_some_and(|message| message.chars().count() > MAX_REQUEST_MESSAGE)
        {
            return Err(Error::MessageTooLong);
        }
        let user = self
            .inner
            .identity
            .user(by)
            .await?
            .ok_or(Error::UserNotFound)?;
        if user.role == Role::Guest {
            return Ok(());
        }
        let actor = Actor {
            user: Some(by),
            ..self.actor
        };
        self.inner
            .db
            .write(move |tx| {
                let Some(item) = item(tx, id)? else {
                    return Ok(());
                };
                if item.parent.is_none()
                    || !location(tx, id)?.visible
                    || access(tx, by, id)?.is_some()
                {
                    return Ok(());
                }
                tx.execute(
                    &format!(
                        "DELETE FROM storage_access_requests
                         WHERE created_at < strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '{REQUESTS_WAIT}')"
                    ),
                    [],
                )?;
                let added = tx.execute(
                    concat!(
                        "INSERT INTO storage_access_requests (item_id, user_id, message, created_at)
                         VALUES (?1, ?2, ?3, ",
                        sql_now!(),
                        ") ON CONFLICT DO NOTHING"
                    ),
                    (id.as_uuid(), by.as_uuid(), &message),
                )?;
                if added > 0 {
                    events::record(
                        tx,
                        actor,
                        &NewEvent::about(Action::AccessRequested, id, item.owner)
                            .details(serde_json::json!({ "message": message })),
                    )?;
                }
                Ok(())
            })
            .await
    }

    /// The requests for access to an item that wait for an answer, oldest
    /// first. Only its owner and managers, `by`, see them.
    pub async fn access_requests(
        &self,
        id: ItemId,
        by: UserId,
    ) -> Result<Vec<AccessRequest>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let item = item(conn, id)?.ok_or(Error::NotFound)?;
                check_sharer(conn, &item, by, None, None)?;
                let requests: Vec<AccessRequest> = conn
                    .prepare(&format!(
                        "SELECT item_id, user_id, message, created_at FROM storage_access_requests
                         WHERE item_id = ?1
                           AND created_at >= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '{REQUESTS_WAIT}')
                         ORDER BY created_at"
                    ))?
                    .query_map([id.as_uuid()], request_from_row)?
                    .collect::<Result<_, _>>()?;
                // Someone given access another way doesn't need an answer.
                let mut waiting = Vec::new();
                for request in requests {
                    if access(conn, request.user, id)?.is_none() {
                        waiting.push(request);
                    }
                }
                Ok(waiting)
            })
            .await
    }

    /// Turns down `user`'s request for access to an item, which tells
    /// nobody. Its owner and managers, `by`, may. To give them access,
    /// share it with them, which answers the request too.
    pub async fn decline_access_request(
        &self,
        id: ItemId,
        user: UserId,
        by: UserId,
    ) -> Result<(), Error> {
        self.inner
            .db
            .write(move |tx| {
                let item = item(tx, id)?.ok_or(Error::NotFound)?;
                check_sharer(tx, &item, by, None, None)?;
                tx.execute(
                    "DELETE FROM storage_access_requests WHERE item_id = ?1 AND user_id = ?2",
                    (id.as_uuid(), user.as_uuid()),
                )?;
                Ok(())
            })
            .await
    }
}

/// The item, if `by` owns it. Someone else who can open it gets
/// [`Error::NotOwner`], and someone who can't [`Error::NotFound`].
fn owned(conn: &Connection, id: ItemId, by: UserId) -> Result<Item, Error> {
    let item = item(conn, id)?.ok_or(Error::NotFound)?;
    if item.owner != by {
        return Err(match access(conn, by, id)? {
            Some(_) => Error::NotOwner,
            None => Error::NotFound,
        });
    }
    Ok(item)
}

/// The offer of an item, while it still holds: its owner made it, it's
/// outside the trash, and it's still shared with the person directly.
fn offer(conn: &Connection, id: ItemId) -> Result<Option<Offer>, Error> {
    let found: Option<(UserId, UserId, String)> = conn
        .query_row(
            "SELECT from_id, to_id, created_at FROM storage_ownership_offers WHERE item_id = ?1",
            [id.as_uuid()],
            |row| {
                Ok((
                    UserId::from_uuid(row.get(0)?),
                    UserId::from_uuid(row.get(1)?),
                    row.get(2)?,
                ))
            },
        )
        .optional()?;
    let Some((from, to, created_at)) = found else {
        return Ok(None);
    };
    let Some(item) = item(conn, id)? else {
        return Ok(None);
    };
    if item.owner != from || !location(conn, id)?.visible || shares::share(conn, id, to)?.is_none()
    {
        return Ok(None);
    }
    let size = size_of(conn, &inside(conn, id)?)?;
    Ok(Some(Offer {
        item: id,
        from,
        to,
        created_at,
        size,
    }))
}

/// The item and everything inside it that isn't in the trash.
fn inside(conn: &Connection, id: ItemId) -> Result<Vec<ItemId>, Error> {
    Ok(conn
        .prepare(
            "WITH RECURSIVE down (id) AS (
                 SELECT ?1
                 UNION ALL
                 SELECT i.id FROM storage_items i JOIN down ON i.parent_id = down.id
                 WHERE i.trashed_at IS NULL
             )
             SELECT id FROM down",
        )?
        .query_map([id.as_uuid()], |row| Ok(ItemId::from_uuid(row.get(0)?)))?
        .collect::<Result<_, _>>()?)
}

/// What's in the trash directly inside `inside`, which the old owner keeps.
fn trashed_inside(conn: &Connection, inside: &[ItemId]) -> Result<Vec<ItemId>, Error> {
    let mut statement = conn.prepare_cached(
        "SELECT id FROM storage_items WHERE parent_id = ?1 AND trashed_at IS NOT NULL",
    )?;
    let mut trashed = Vec::new();
    for id in inside {
        let found = statement
            .query_map([id.as_uuid()], |row| Ok(ItemId::from_uuid(row.get(0)?)))?
            .collect::<Result<Vec<_>, _>>()?;
        trashed.extend(found);
    }
    Ok(trashed)
}

/// The space `items` take: every version of each file.
fn size_of(conn: &Connection, items: &[ItemId]) -> Result<u64, Error> {
    let mut statement = conn.prepare_cached(
        "SELECT coalesce(sum(b.size), 0) FROM storage_versions v
         JOIN storage_blobs b ON b.hash = v.blob WHERE v.item_id = ?1",
    )?;
    let mut size = 0u64;
    for id in items {
        let bytes: i64 = statement.query_row([id.as_uuid()], |row| row.get(0))?;
        size = size.saturating_add(bytes.max(0) as u64);
    }
    Ok(size)
}

/// The shares on the folders above an item, not on the item itself, with
/// the highest level each person and group has there.
struct Carried {
    people: HashMap<UserId, ShareLevel>,
    groups: HashMap<GroupId, ShareLevel>,
}

fn shares_above(conn: &Connection, id: ItemId) -> Result<Carried, Error> {
    let mut carried = Carried {
        people: HashMap::new(),
        groups: HashMap::new(),
    };
    let above = crate::storage::with_ancestors(conn, id)?;
    let mut people =
        conn.prepare_cached("SELECT user_id, level FROM storage_shares WHERE item_id = ?1")?;
    let mut groups =
        conn.prepare_cached("SELECT group_id, level FROM storage_group_shares WHERE item_id = ?1")?;
    for folder in above.into_iter().skip(1) {
        let found = people
            .query_map([folder.as_uuid()], |row| {
                Ok((
                    UserId::from_uuid(row.get(0)?),
                    ShareLevel::from_column(row, 1)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        for (user, level) in found {
            let entry = carried.people.entry(user).or_insert(level);
            *entry = (*entry).max(level);
        }
        let found = groups
            .query_map([folder.as_uuid()], |row| {
                Ok((
                    GroupId::from_uuid(row.get(0)?),
                    ShareLevel::from_column(row, 1)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        for (group, level) in found {
            let entry = carried.groups.entry(group).or_insert(level);
            *entry = (*entry).max(level);
        }
    }
    Ok(carried)
}

fn request_from_row(row: &Row<'_>) -> rusqlite::Result<AccessRequest> {
    Ok(AccessRequest {
        item: ItemId::from_uuid(row.get(0)?),
        user: UserId::from_uuid(row.get(1)?),
        message: row.get(2)?,
        created_at: row.get(3)?,
    })
}

/// The owner of an item and everyone who manages it, who answer requests
/// for access to it.
pub(crate) fn sharers(conn: &Connection, id: ItemId) -> Result<Vec<UserId>, Error> {
    let Some(item) = item(conn, id)? else {
        return Ok(Vec::new());
    };
    let mut people = vec![item.owner];
    for user in people_with_access(conn, id)? {
        if user != item.owner && access(conn, user, id)? >= Some(Access::Manager) {
            people.push(user);
        }
    }
    Ok(people)
}
