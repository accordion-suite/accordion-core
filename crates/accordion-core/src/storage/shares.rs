//! Sharing: owners give other people access to a file or folder, and core
//! answers what each person may do with each item (decision 16).
//!
//! A manager shares it too, below manager. Only the owner makes managers,
//! changes or removes their shares, or stops sharing with everyone at once
//! (decision 35).
//!
//! A share on a folder covers everything inside it, including what's added
//! later. Someone's access to an item is the highest level any share gives
//! them, on the item or a folder above it. Shared items still belong to the
//! owner of their tree, so what an editor adds counts toward the owner's
//! quota, and what they delete goes to the owner's trash.
//!
//! Only the owner sees an item in the trash. To everyone else, it's gone.
//!
//! A group receives a share the same way a person does (decision 35). Its
//! shares are in a table of their own, and reach whoever is in the group at
//! the time, so joining or leaving changes access on the next request.

use accordion_types::{GroupId, ItemId, UserId};
use std::collections::{HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, Row, Transaction};

use super::{
    Error, FOUND_SELECT, Found, GROUP_SHARED_SELECT, Item, SHARED_SELECT, Storage, changes,
    found_from_row, item, item_from_row, location, tops,
};
use crate::db;
use crate::events::{self, Action, Actor, NewEvent};
use crate::identity::{self, GroupChange, MEMBERSHIPS, groups_of_sql};
use crate::live::{self, Hint};
use crate::sql_now;

/// What a share lets someone do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ShareLevel {
    /// Open, download, and copy to their own Drive.
    Viewer,
    /// Also comment, in a module that has comments, such as Docs. Anywhere
    /// else, the same as a viewer.
    Commenter,
    /// Also add, rename, replace, and move items inside the shared folder,
    /// restore versions, and move items to the trash.
    Editor,
    /// Also share it and stop sharing it with people and groups, below
    /// manager (decision 35). Only the owner makes someone a manager, or
    /// changes or removes a manager's share. The trash stays the owner's.
    Manager,
}

impl ShareLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Commenter => "commenter",
            Self::Editor => "editor",
            Self::Manager => "manager",
        }
    }

    pub(super) fn from_column(row: &Row<'_>, index: usize) -> rusqlite::Result<Self> {
        match row.get_ref(index)?.as_str()? {
            "viewer" => Ok(Self::Viewer),
            "commenter" => Ok(Self::Commenter),
            "editor" => Ok(Self::Editor),
            "manager" => Ok(Self::Manager),
            other => Err(rusqlite::Error::FromSqlConversionFailure(
                index,
                rusqlite::types::Type::Text,
                format!("unknown share level {other:?}").into(),
            )),
        }
    }
}

/// What someone may do with an item, from least to most.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Access {
    Viewer,
    /// A viewer who may also comment, where there are comments.
    Commenter,
    Editor,
    /// An editor who may also share it, below manager.
    Manager,
    /// Everything, including making managers, and the trash.
    Owner,
}

impl From<ShareLevel> for Access {
    fn from(level: ShareLevel) -> Self {
        match level {
            ShareLevel::Viewer => Self::Viewer,
            ShareLevel::Commenter => Self::Commenter,
            ShareLevel::Editor => Self::Editor,
            ShareLevel::Manager => Self::Manager,
        }
    }
}

/// One person's access to one item.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Share {
    pub item: ItemId,
    pub user: UserId,
    pub level: ShareLevel,
    /// Who shared it. The account may since have been deleted.
    pub shared_by: UserId,
    pub created_at: String,
}

/// One group's access to one item. Whoever is in the group has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupShare {
    pub item: ItemId,
    pub group: GroupId,
    pub level: ShareLevel,
    /// Who shared it. The account may since have been deleted.
    pub shared_by: UserId,
    pub created_at: String,
}

/// An item shared with someone, with the share.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shared {
    pub item: Item,
    /// The share on the item itself, as the person has it. When it's shared
    /// with them more than once, such as directly and through a group, the
    /// level is the highest of those, and the rest is the share to them
    /// directly if there is one, else the newest.
    pub share: Share,
    /// The group it reached them through, or `None` when it's shared with
    /// them directly.
    pub group: Option<GroupId>,
}

/// One of an owner's items that they shared, with where it is and who has
/// it, for **Shared by me**.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedOut {
    pub found: Found,
    /// Everyone it's shared with directly, in the order they were added.
    pub shares: Vec<Share>,
    /// The groups it's shared with, in the order they were added.
    pub groups: Vec<GroupShare>,
}

/// What stopping sharing an item with everyone removed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Unshared {
    pub people: Vec<Share>,
    pub groups: Vec<GroupShare>,
}

/// A record of sharing, changing, or removing someone's or a group's
/// access, for the audit log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareEvent {
    pub at: String,
    pub item: ItemId,
    /// The person it's about, or `None` when it's about a group.
    pub user: Option<UserId>,
    /// The group it's about, or `None` when it's about a person.
    pub group: Option<GroupId>,
    /// `None` when their access was removed.
    pub level: Option<ShareLevel>,
    /// Who did it, or `None` for the server, such as when a group's shares
    /// went with it.
    pub by: Option<UserId>,
}

impl Storage {
    /// The handle's actor, as `by`, who the caller says is sharing.
    fn sharer(&self, by: UserId) -> Actor {
        Actor {
            user: Some(by),
            ..self.actor
        }
    }

    /// What `user` may do with an item, or `None` if they can't see it at
    /// all. Treat `None` as "not found", so nobody learns what exists.
    pub async fn access(&self, user: UserId, id: ItemId) -> Result<Option<Access>, Error> {
        self.inner.db.read(move |conn| access(conn, user, id)).await
    }

    /// Gives `with` access to an item and everything inside it, or changes
    /// the access they have. `by` must be its owner, or a manager giving or
    /// changing a share below manager.
    pub async fn share(
        &self,
        id: ItemId,
        with: UserId,
        level: ShareLevel,
        by: UserId,
    ) -> Result<Share, Error> {
        self.inner
            .identity
            .user(with)
            .await?
            .ok_or(Error::UserNotFound)?;
        let actor = self.sharer(by);
        self.inner
            .db
            .write(move |tx| {
                let item = item(tx, id)?.ok_or(Error::NotFound)?;
                let before = share(tx, id, with)?;
                check_sharer(
                    tx,
                    &item,
                    by,
                    before.as_ref().map(|share| share.level),
                    Some(level),
                )?;
                if item.parent.is_none() {
                    return Err(Error::ShareTopFolder);
                }
                if !location(tx, id)?.visible {
                    return Err(Error::InTrash);
                }
                if item.owner == with {
                    return Err(Error::ShareWithOwner);
                }
                if before.as_ref().is_some_and(|share| share.level == level) {
                    return Ok(before.expect("checked above"));
                }
                tx.execute(
                    concat!(
                        "INSERT INTO storage_shares (item_id, user_id, level, shared_by, created_at)
                         VALUES (?1, ?2, ?3, ?4, ",
                        sql_now!(),
                        ") ON CONFLICT (item_id, user_id) DO UPDATE SET level = excluded.level"
                    ),
                    (id.as_uuid(), with.as_uuid(), level.as_str(), by.as_uuid()),
                )?;
                // Sharing it answers their request for access.
                tx.execute(
                    "DELETE FROM storage_access_requests WHERE item_id = ?1 AND user_id = ?2",
                    (id.as_uuid(), with.as_uuid()),
                )?;
                let action = if before.is_some() {
                    Action::ShareChanged
                } else {
                    Action::Shared
                };
                record(tx, actor, &item, with, action, Some(level))?;
                share(tx, id, with)?.ok_or(Error::NotFound)
            })
            .await
    }

    /// Takes away the access a share on this item gave `with`. They may
    /// still reach it through a share on a folder above it. `by` must be its
    /// owner, or a manager removing a share below manager.
    pub async fn unshare(&self, id: ItemId, with: UserId, by: UserId) -> Result<(), Error> {
        let actor = self.sharer(by);
        self.inner
            .db
            .write(move |tx| {
                let item = item(tx, id)?.ok_or(Error::NotFound)?;
                let before = share(tx, id, with)?.map(|share| share.level);
                check_sharer(tx, &item, by, before, None)?;
                let removed = tx.execute(
                    "DELETE FROM storage_shares WHERE item_id = ?1 AND user_id = ?2",
                    (id.as_uuid(), with.as_uuid()),
                )?;
                if removed > 0 {
                    record(tx, actor, &item, with, Action::Unshared, None)?;
                }
                // An offer needs the share, so it goes with it.
                tx.execute(
                    "DELETE FROM storage_ownership_offers WHERE item_id = ?1 AND to_id = ?2",
                    (id.as_uuid(), with.as_uuid()),
                )?;
                Ok(())
            })
            .await
    }

    /// Stops sharing an item with everyone and every group it's shared with
    /// directly, and returns the shares it removed. Only its owner may, since
    /// it removes managers too.
    pub async fn unshare_all(&self, id: ItemId, by: UserId) -> Result<Unshared, Error> {
        let actor = self.sharer(by);
        self.inner
            .db
            .write(move |tx| {
                let item = item(tx, id)?.ok_or(Error::NotFound)?;
                if item.owner != by {
                    return Err(match access(tx, by, id)? {
                        Some(_) => Error::NotOwner,
                        None => Error::NotFound,
                    });
                }
                let people = tx
                    .prepare(
                        "DELETE FROM storage_shares WHERE item_id = ?1
                         RETURNING item_id, user_id, level, shared_by, created_at",
                    )?
                    .query_map([id.as_uuid()], |row| share_from_row(row, 0))?
                    .collect::<Result<Vec<_>, _>>()?;
                for share in &people {
                    record(tx, actor, &item, share.user, Action::Unshared, None)?;
                }
                tx.execute(
                    "DELETE FROM storage_ownership_offers WHERE item_id = ?1",
                    [id.as_uuid()],
                )?;
                let groups = tx
                    .prepare(
                        "DELETE FROM storage_group_shares WHERE item_id = ?1
                         RETURNING item_id, group_id, level, shared_by, created_at",
                    )?
                    .query_map([id.as_uuid()], |row| group_share_from_row(row, 0))?
                    .collect::<Result<Vec<_>, _>>()?;
                for share in &groups {
                    record_group(tx, actor, &item, share.group, Action::Unshared, None)?;
                }
                Ok(Unshared { people, groups })
            })
            .await
    }

    /// Gives everyone in `group` access to an item and everything inside
    /// it, or changes the access the group has. `by` must be its owner, or a
    /// manager giving or changing a share below manager.
    pub async fn share_with_group(
        &self,
        id: ItemId,
        group: GroupId,
        level: ShareLevel,
        by: UserId,
    ) -> Result<GroupShare, Error> {
        let actor = self.sharer(by);
        self.inner
            .db
            .write(move |tx| {
                if identity::name_of(tx, group)?.is_none() {
                    return Err(identity::Error::GroupNotFound.into());
                }
                let item = item(tx, id)?.ok_or(Error::NotFound)?;
                let before = group_share(tx, id, group)?;
                check_sharer(
                    tx,
                    &item,
                    by,
                    before.as_ref().map(|share| share.level),
                    Some(level),
                )?;
                if item.parent.is_none() {
                    return Err(Error::ShareTopFolder);
                }
                if !location(tx, id)?.visible {
                    return Err(Error::InTrash);
                }
                if before.as_ref().is_some_and(|share| share.level == level) {
                    return Ok(before.expect("checked above"));
                }
                tx.execute(
                    concat!(
                        "INSERT INTO storage_group_shares
                         (item_id, group_id, level, shared_by, created_at)
                         VALUES (?1, ?2, ?3, ?4, ",
                        sql_now!(),
                        ") ON CONFLICT (item_id, group_id) DO UPDATE SET level = excluded.level"
                    ),
                    (id.as_uuid(), group.as_uuid(), level.as_str(), by.as_uuid()),
                )?;
                let action = if before.is_some() {
                    Action::ShareChanged
                } else {
                    Action::Shared
                };
                record_group(tx, actor, &item, group, action, Some(level))?;
                group_share(tx, id, group)?.ok_or(Error::NotFound)
            })
            .await
    }

    /// Takes away the access a share on this item gave `group`. Its members
    /// may still reach it another way. `by` must be its owner, or a manager
    /// removing a share below manager.
    pub async fn unshare_group(&self, id: ItemId, group: GroupId, by: UserId) -> Result<(), Error> {
        let actor = self.sharer(by);
        self.inner
            .db
            .write(move |tx| {
                let item = item(tx, id)?.ok_or(Error::NotFound)?;
                let before = group_share(tx, id, group)?.map(|share| share.level);
                check_sharer(tx, &item, by, before, None)?;
                let removed = tx.execute(
                    "DELETE FROM storage_group_shares WHERE item_id = ?1 AND group_id = ?2",
                    (id.as_uuid(), group.as_uuid()),
                )?;
                if removed > 0 {
                    record_group(tx, actor, &item, group, Action::Unshared, None)?;
                }
                Ok(())
            })
            .await
    }

    /// The groups an item is shared with directly, in the order they were
    /// added. Shares on the folders above it aren't included.
    pub async fn group_shares(&self, id: ItemId) -> Result<Vec<GroupShare>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let shares = conn
                    .prepare(&format!(
                        "SELECT {GROUP_SHARE_COLUMNS} FROM storage_group_shares g
                         WHERE g.item_id = ?1 ORDER BY g.created_at, g.group_id"
                    ))?
                    .query_map([id.as_uuid()], |row| group_share_from_row(row, 0))?
                    .collect::<Result<_, _>>()?;
                Ok(shares)
            })
            .await
    }

    /// How many items are shared with `group`, such as to say what deleting
    /// it takes away.
    pub async fn group_share_count(&self, group: GroupId) -> Result<usize, Error> {
        self.inner
            .db
            .read(move |conn| {
                let count: i64 = conn.query_row(
                    "SELECT count(*) FROM storage_group_shares WHERE group_id = ?1",
                    [group.as_uuid()],
                    |row| row.get(0),
                )?;
                Ok(usize::try_from(count).unwrap_or_default())
            })
            .await
    }

    /// Everyone an item is shared with directly, in the order they were
    /// added. Shares on the folders above it aren't included.
    pub async fn shares(&self, id: ItemId) -> Result<Vec<Share>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let shares = conn
                    .prepare(&format!(
                        "SELECT {SHARE_COLUMNS} FROM storage_shares s
                         WHERE s.item_id = ?1 ORDER BY s.created_at, s.user_id"
                    ))?
                    .query_map([id.as_uuid()], |row| share_from_row(row, 0))?
                    .collect::<Result<_, _>>()?;
                Ok(shares)
            })
            .await
    }

    /// What others shared with `user` directly or through a group they're
    /// in, outside the trash, most recently shared first. Each item is
    /// listed once.
    pub async fn shared_with(&self, user: UserId) -> Result<Vec<Shared>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let mut found: Vec<Shared> = Vec::new();
                let mut statement =
                    conn.prepare(&format!("{SHARED_SELECT} WHERE s.user_id = ?1"))?;
                for row in statement.query_map([user.as_uuid()], |row| {
                    Ok(Shared {
                        item: item_from_row(row)?,
                        share: share_from_row(row, 12)?,
                        group: None,
                    })
                })? {
                    found.push(row?);
                }
                let mut statement = conn.prepare(&format!(
                    "{GROUP_SHARED_SELECT}
                     WHERE g.group_id IN ({}) AND i.owner_id != ?1",
                    groups_of_sql("?1")
                ))?;
                for row in statement.query_map([user.as_uuid()], |row| {
                    let share = group_share_from_row(row, 12)?;
                    Ok(Shared {
                        item: item_from_row(row)?,
                        share: Share {
                            item: share.item,
                            user,
                            level: share.level,
                            shared_by: share.shared_by,
                            created_at: share.created_at,
                        },
                        group: Some(share.group),
                    })
                })? {
                    found.push(row?);
                }

                // One for each item: the direct share if there is one, else
                // the newest, with the highest level of them all.
                let mut each: HashMap<ItemId, Shared> = HashMap::new();
                for shared in found {
                    match each.get_mut(&shared.item.id) {
                        None => {
                            each.insert(shared.item.id, shared);
                        }
                        Some(kept) => {
                            let level = kept.share.level.max(shared.share.level);
                            let better = kept.group.is_some()
                                && (shared.group.is_none()
                                    || shared.share.created_at > kept.share.created_at);
                            if better {
                                *kept = shared;
                            }
                            kept.share.level = level;
                        }
                    }
                }
                let mut shared = Vec::with_capacity(each.len());
                for row in each.into_values() {
                    if location(conn, row.item.id)?.visible {
                        shared.push(row);
                    }
                }
                shared.sort_by(|a, b| {
                    b.share
                        .created_at
                        .cmp(&a.share.created_at)
                        .then_with(|| a.item.name.cmp(&b.item.name))
                        .then_with(|| a.item.id.cmp(&b.item.id))
                });
                Ok(shared)
            })
            .await
    }

    /// The items `owner` shared directly with anyone, outside the trash,
    /// most recently shared first. What's inside a shared folder isn't
    /// listed unless it's shared on its own too.
    pub async fn shared_by(&self, owner: UserId) -> Result<Vec<SharedOut>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let mut statement = conn.prepare(&format!(
                    "{FOUND_SELECT} WHERE i.id IN (
                         SELECT item_id FROM storage_shares
                         UNION SELECT item_id FROM storage_group_shares)"
                ))?;
                let mut found = Vec::new();
                for top in tops(conn, owner)? {
                    for row in statement.query_map([top.as_uuid()], found_from_row)? {
                        found.push(row?);
                    }
                }
                let mut shares: HashMap<ItemId, Vec<Share>> = HashMap::new();
                let mut statement = conn.prepare(&format!(
                    "SELECT {SHARE_COLUMNS} FROM storage_shares s
                     JOIN storage_items i ON i.id = s.item_id
                     WHERE i.owner_id = ?1 ORDER BY s.created_at, s.user_id"
                ))?;
                for share in statement.query_map([owner.as_uuid()], |row| share_from_row(row, 0))? {
                    let share = share?;
                    shares.entry(share.item).or_default().push(share);
                }
                let mut groups: HashMap<ItemId, Vec<GroupShare>> = HashMap::new();
                let mut statement = conn.prepare(&format!(
                    "SELECT {GROUP_SHARE_COLUMNS} FROM storage_group_shares g
                     JOIN storage_items i ON i.id = g.item_id
                     WHERE i.owner_id = ?1 ORDER BY g.created_at, g.group_id"
                ))?;
                for share in
                    statement.query_map([owner.as_uuid()], |row| group_share_from_row(row, 0))?
                {
                    let share = share?;
                    groups.entry(share.item).or_default().push(share);
                }
                let mut out: Vec<SharedOut> = found
                    .into_iter()
                    .map(|found| SharedOut {
                        shares: shares.remove(&found.item.id).unwrap_or_default(),
                        groups: groups.remove(&found.item.id).unwrap_or_default(),
                        found,
                    })
                    .collect();
                out.sort_by(|a, b| {
                    let latest = |out: &SharedOut| {
                        out.shares
                            .iter()
                            .map(|share| share.created_at.clone())
                            .chain(out.groups.iter().map(|share| share.created_at.clone()))
                            .max()
                    };
                    latest(b)
                        .cmp(&latest(a))
                        .then_with(|| a.found.item.name.cmp(&b.found.item.name))
                });
                Ok(out)
            })
            .await
    }

    /// Which of `owner`'s items they shared with anyone, such as for an
    /// icon on each.
    pub async fn shared_by_owner(&self, owner: UserId) -> Result<Vec<ItemId>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let ids: HashSet<ItemId> = shared_by_anyone(conn, owner)?;
                Ok(ids.into_iter().collect())
            })
            .await
    }

    /// Every change to who could reach an item, oldest first.
    pub async fn share_history(&self, id: ItemId) -> Result<Vec<ShareEvent>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let events = conn
                    .prepare(
                        "SELECT at, item_id, other_id, details ->> 'level', actor_id,
                                details ->> 'group'
                         FROM events_log
                         WHERE item_id = ?1 AND action IN ('shared', 'share_changed', 'unshared')
                         ORDER BY id",
                    )?
                    .query_map([id.as_uuid()], |row| {
                        let group: Option<String> = row.get(5)?;
                        Ok(ShareEvent {
                            at: row.get(0)?,
                            item: ItemId::from_uuid(row.get(1)?),
                            user: row.get::<_, Option<uuid::Uuid>>(2)?.map(UserId::from_uuid),
                            group: group.and_then(|group| group.parse().ok()),
                            level: match row.get_ref(3)?.as_str_or_null()? {
                                Some(_) => Some(ShareLevel::from_column(row, 3)?),
                                None => None,
                            },
                            by: row.get::<_, Option<uuid::Uuid>>(4)?.map(UserId::from_uuid),
                        })
                    })?
                    .collect::<Result<_, _>>()?;
                Ok(events)
            })
            .await
    }
}

const SHARE_COLUMNS: &str = "s.item_id, s.user_id, s.level, s.shared_by, s.created_at";
const GROUP_SHARE_COLUMNS: &str = "g.item_id, g.group_id, g.level, g.shared_by, g.created_at";

fn group_share_from_row(row: &Row<'_>, start: usize) -> rusqlite::Result<GroupShare> {
    Ok(GroupShare {
        item: ItemId::from_uuid(row.get(start)?),
        group: GroupId::from_uuid(row.get(start + 1)?),
        level: ShareLevel::from_column(row, start + 2)?,
        shared_by: UserId::from_uuid(row.get(start + 3)?),
        created_at: row.get(start + 4)?,
    })
}

pub(super) fn group_share(
    conn: &Connection,
    id: ItemId,
    group: GroupId,
) -> Result<Option<GroupShare>, Error> {
    Ok(conn
        .query_row(
            &format!(
                "SELECT {GROUP_SHARE_COLUMNS} FROM storage_group_shares g
                 WHERE g.item_id = ?1 AND g.group_id = ?2"
            ),
            (id.as_uuid(), group.as_uuid()),
            |row| group_share_from_row(row, 0),
        )
        .optional()?)
}

fn share_from_row(row: &Row<'_>, start: usize) -> rusqlite::Result<Share> {
    Ok(Share {
        item: ItemId::from_uuid(row.get(start)?),
        user: UserId::from_uuid(row.get(start + 1)?),
        level: ShareLevel::from_column(row, start + 2)?,
        shared_by: UserId::from_uuid(row.get(start + 3)?),
        created_at: row.get(start + 4)?,
    })
}

pub(super) fn share(conn: &Connection, id: ItemId, with: UserId) -> Result<Option<Share>, Error> {
    Ok(conn
        .query_row(
            &format!(
                "SELECT {SHARE_COLUMNS} FROM storage_shares s
                 WHERE s.item_id = ?1 AND s.user_id = ?2"
            ),
            (id.as_uuid(), with.as_uuid()),
            |row| share_from_row(row, 0),
        )
        .optional()?)
}

/// Records sharing `item` with `with`, changing their access to `level`,
/// or stopping.
fn record(
    conn: &Connection,
    actor: Actor,
    item: &Item,
    with: UserId,
    action: Action,
    level: Option<ShareLevel>,
) -> Result<(), Error> {
    let mut event = NewEvent::about(action, item.id, item.owner).other(with);
    if let Some(level) = level {
        event = event.details(serde_json::json!({ "level": level.as_str() }));
    }
    super::changes::record_event(conn, &event)?;
    Ok(events::record(conn, actor, &event)?)
}

/// Records sharing `item` with `group`, changing its access to `level`, or
/// stopping. The details carry the group's name, for after it's deleted.
fn record_group(
    conn: &Connection,
    actor: Actor,
    item: &Item,
    group: GroupId,
    action: Action,
    level: Option<ShareLevel>,
) -> Result<(), Error> {
    let name = identity::name_of(conn, group)?.unwrap_or_default();
    let mut details = serde_json::json!({ "group": group, "name": name });
    if let Some(level) = level {
        details["level"] = level.as_str().into();
    }
    let event = NewEvent::about(action, item.id, item.owner).details(details);
    changes::record_event(conn, &event)?;
    Ok(events::record(conn, actor, &event)?)
}

/// Storage's [`identity::GroupHook`]: tells the devices of people who
/// joined or left a group about each item shared with it, and removes a
/// group's shares before it's deleted.
pub(crate) fn group_changed(
    tx: &Transaction<'_>,
    actor: Actor,
    change: &GroupChange<'_>,
) -> rusqlite::Result<()> {
    group_reach_changed(tx, actor, change).map_err(|err| match err {
        Error::Database(db::Error::Sqlite(err)) => err,
        other => rusqlite::Error::ToSqlConversionFailure(Box::new(other)),
    })
}

fn group_reach_changed(
    tx: &Transaction<'_>,
    actor: Actor,
    change: &GroupChange<'_>,
) -> Result<(), Error> {
    let shared: Vec<ItemId> = tx
        .prepare("SELECT item_id FROM storage_group_shares WHERE group_id = ?1")?
        .query_map([change.group.as_uuid()], |row| {
            Ok(ItemId::from_uuid(row.get(0)?))
        })?
        .collect::<Result<_, _>>()?;
    for id in shared {
        let Some(item) = item(tx, id)? else { continue };
        if change.deleting {
            tx.execute(
                "DELETE FROM storage_group_shares WHERE item_id = ?1 AND group_id = ?2",
                (id.as_uuid(), change.group.as_uuid()),
            )?;
            record_group(tx, actor, &item, change.group, Action::Unshared, None)?;
            continue;
        }
        let people = change
            .joined
            .iter()
            .map(|&user| (user, true))
            .chain(change.left.iter().map(|&user| (user, false)))
            .filter(|&(user, _)| user != item.owner);
        changes::note(tx, id, people)?;
        // What's shared with them changed, and their lists of the folders
        // inside it.
        db::hint(Hint::item(live::DRIVE_ITEMS, id));
    }
    for &user in change.joined.iter().chain(change.left) {
        db::hint(Hint::person(live::DRIVE_SHARED, user));
    }
    Ok(())
}

/// Checks that `by` may change a share on `item` from `before` to `after`,
/// where `None` is no share. The owner may do anything. A manager may give,
/// change, and remove shares below manager. Anyone else who can open it gets
/// [`Error::NotSharer`], and someone who can't gets [`Error::NotFound`].
pub(super) fn check_sharer(
    conn: &Connection,
    item: &Item,
    by: UserId,
    before: Option<ShareLevel>,
    after: Option<ShareLevel>,
) -> Result<(), Error> {
    if item.owner == by {
        return Ok(());
    }
    match access(conn, by, item.id)? {
        None => Err(Error::NotFound),
        Some(access) if access < Access::Manager => Err(Error::NotSharer),
        Some(_) if before == Some(ShareLevel::Manager) || after == Some(ShareLevel::Manager) => {
            Err(Error::ManagersByOwner)
        }
        Some(_) => Ok(()),
    }
}

pub(crate) fn access(conn: &Connection, user: UserId, id: ItemId) -> Result<Option<Access>, Error> {
    let Some(item) = item(conn, id)? else {
        return Ok(None);
    };
    if item.owner == user {
        return Ok(Some(Access::Owner));
    }
    if !location(conn, id)?.visible {
        return Ok(None);
    }
    let mut levels = conn.prepare_cached(&format!(
        "WITH RECURSIVE up (id, parent_id) AS (
             SELECT id, parent_id FROM storage_items WHERE id = ?1
             UNION ALL
             SELECT i.id, i.parent_id FROM storage_items i JOIN up ON i.id = up.parent_id
         )
         SELECT s.level FROM up JOIN storage_shares s ON s.item_id = up.id AND s.user_id = ?2
         UNION ALL
         SELECT g.level FROM up JOIN storage_group_shares g ON g.item_id = up.id
         WHERE g.group_id IN ({})",
        groups_of_sql("?2")
    ))?;
    let levels = levels
        .query_map((id.as_uuid(), user.as_uuid()), |row| {
            ShareLevel::from_column(row, 0)
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(levels.into_iter().max().map(Access::from))
}

/// Everyone who can open `id`: its owner, and while it's outside the
/// trash, whoever it or a folder above it is shared with.
pub(crate) fn people_with_access(conn: &Connection, id: ItemId) -> Result<Vec<UserId>, Error> {
    let Some(item) = item(conn, id)? else {
        return Ok(Vec::new());
    };
    let mut people = vec![item.owner];
    if location(conn, id)?.visible {
        for user in shared_above(conn, id)? {
            if user != item.owner {
                people.push(user);
            }
        }
    }
    Ok(people)
}

/// Everyone `id` or a folder above it is shared with, directly or through
/// a group, in the trash or not.
pub(super) fn shared_above(conn: &Connection, id: ItemId) -> Result<Vec<UserId>, Error> {
    let mut statement = conn.prepare_cached(&format!(
        "WITH RECURSIVE up (id, parent_id) AS (
             SELECT id, parent_id FROM storage_items WHERE id = ?1
             UNION ALL
             SELECT i.id, i.parent_id FROM storage_items i JOIN up ON i.id = up.parent_id
         )
         SELECT s.user_id FROM up JOIN storage_shares s ON s.item_id = up.id
         UNION
         SELECT m.user_id FROM up JOIN storage_group_shares g ON g.item_id = up.id
         JOIN ({MEMBERSHIPS}) m ON m.group_id = g.group_id"
    ))?;
    let people = statement
        .query_map([id.as_uuid()], |row| Ok(UserId::from_uuid(row.get(0)?)))?
        .collect::<Result<_, _>>()?;
    Ok(people)
}

/// Who `id` itself is shared with, directly or through a group, not
/// counting folders above it.
pub(super) fn shared_directly(conn: &Connection, id: ItemId) -> Result<HashSet<UserId>, Error> {
    let people = conn
        .prepare_cached(&format!(
            "SELECT user_id FROM storage_shares WHERE item_id = ?1
             UNION
             SELECT m.user_id FROM storage_group_shares g
             JOIN ({MEMBERSHIPS}) m ON m.group_id = g.group_id
             WHERE g.item_id = ?1"
        ))?
        .query_map([id.as_uuid()], |row| Ok(UserId::from_uuid(row.get(0)?)))?
        .collect::<Result<_, _>>()?;
    Ok(people)
}

/// Who's in `group` now, for the changes and notices a share with it
/// makes.
pub(crate) fn group_members(conn: &Connection, group: GroupId) -> Result<Vec<UserId>, Error> {
    Ok(identity::members_of(conn, group)?)
}

/// The items `owner` shared with `with` themselves, or with a group they're
/// in, not counting what's inside shared folders.
pub(super) fn shared_by_with(
    conn: &Connection,
    owner: UserId,
    with: UserId,
) -> Result<HashSet<ItemId>, Error> {
    let ids = conn
        .prepare(&format!(
            "SELECT s.item_id FROM storage_shares s
             JOIN storage_items i ON i.id = s.item_id
             WHERE i.owner_id = ?1 AND s.user_id = ?2
             UNION
             SELECT g.item_id FROM storage_group_shares g
             JOIN storage_items i ON i.id = g.item_id
             WHERE i.owner_id = ?1 AND g.group_id IN ({})",
            groups_of_sql("?2")
        ))?
        .query_map((owner.as_uuid(), with.as_uuid()), |row| {
            Ok(ItemId::from_uuid(row.get(0)?))
        })?
        .collect::<Result<_, _>>()?;
    Ok(ids)
}

/// Which of `owner`'s items they shared with anyone or any group.
pub(super) fn shared_by_anyone(conn: &Connection, owner: UserId) -> Result<HashSet<ItemId>, Error> {
    let ids = conn
        .prepare(
            "SELECT s.item_id FROM storage_shares s
             JOIN storage_items i ON i.id = s.item_id WHERE i.owner_id = ?1
             UNION
             SELECT g.item_id FROM storage_group_shares g
             JOIN storage_items i ON i.id = g.item_id WHERE i.owner_id = ?1",
        )?
        .query_map([owner.as_uuid()], |row| Ok(ItemId::from_uuid(row.get(0)?)))?
        .collect::<Result<_, _>>()?;
    Ok(ids)
}

/// Where everything `user` can reach starts: their top folders, My Drive
/// first, and each item shared with them, directly or through a group,
/// that's outside the trash.
pub(super) fn roots(conn: &Connection, user: UserId) -> Result<Vec<ItemId>, Error> {
    let mut roots = tops(conn, user)?;
    let shared: Vec<ItemId> = conn
        .prepare_cached(&format!(
            "SELECT item_id FROM storage_shares WHERE user_id = ?1
             UNION
             SELECT g.item_id FROM storage_group_shares g
             JOIN storage_items i ON i.id = g.item_id
             WHERE i.owner_id != ?1 AND g.group_id IN ({})",
            groups_of_sql("?1")
        ))?
        .query_map([user.as_uuid()], |row| Ok(ItemId::from_uuid(row.get(0)?)))?
        .collect::<Result<_, _>>()?;
    for id in shared {
        if location(conn, id)?.visible {
            roots.push(id);
        }
    }
    Ok(roots)
}

#[cfg(test)]
mod tests {
    use super::super::{MIGRATIONS, OWNER};
    use super::*;
    use crate::db::Database;
    use crate::identity::{Identity, NewUser};
    use accordion_types::Role;

    #[tokio::test]
    async fn the_manager_level_keeps_every_share() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db.clone()).await.unwrap();
        let mut people = Vec::new();
        for name in ["alex", "sam"] {
            let user = identity
                .create_user(NewUser {
                    username: name.into(),
                    display_name: name.into(),
                    role: Role::User,
                    password: "correct horse".into(),
                })
                .await
                .unwrap();
            people.push(user.id);
        }
        let (alex, sam) = (people[0], people[1]);

        // Shares as they were before the manager level.
        events::migrate(&db).await.unwrap();
        db.migrate(OWNER, &MIGRATIONS[..12]).await.unwrap();
        let (top, folder) = (ItemId::generate(), ItemId::generate());
        db.write(move |tx| {
            tx.execute(
                "INSERT INTO storage_items
                 (id, owner_id, parent_id, name, kind, created_at, modified_at, place)
                 VALUES (?1, ?2, NULL, '', 'folder', 't', 't', 'drive')",
                (top.as_uuid(), alex.as_uuid()),
            )?;
            tx.execute(
                "INSERT INTO storage_items
                 (id, owner_id, parent_id, name, kind, created_at, modified_at)
                 VALUES (?1, ?2, ?3, 'Holiday', 'folder', 't', 't')",
                (folder.as_uuid(), alex.as_uuid(), top.as_uuid()),
            )?;
            tx.execute(
                "INSERT INTO storage_shares (item_id, user_id, level, shared_by, created_at)
                 VALUES (?1, ?2, 'commenter', ?3, 't')",
                (folder.as_uuid(), sam.as_uuid(), alex.as_uuid()),
            )?;
            tx.execute(
                "INSERT INTO storage_group_shares (item_id, group_id, level, shared_by, created_at)
                 SELECT ?1, id, 'editor', ?2, 't' FROM identity_groups",
                (folder.as_uuid(), alex.as_uuid()),
            )
        })
        .await
        .unwrap();

        let storage = Storage::open(db, identity, &dir.path().join("storage"))
            .await
            .unwrap();
        let shares = storage.shares(folder).await.unwrap();
        assert_eq!(shares.len(), 1);
        assert_eq!(shares[0].level, ShareLevel::Commenter);
        let groups = storage.group_shares(folder).await.unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].level, ShareLevel::Editor);
        assert_eq!(
            storage.access(sam, folder).await.unwrap(),
            Some(Access::Editor)
        );

        // Both tables take a manager now.
        storage
            .share(folder, sam, ShareLevel::Manager, alex)
            .await
            .unwrap();
        storage
            .share_with_group(folder, groups[0].group, ShareLevel::Manager, alex)
            .await
            .unwrap();
        assert_eq!(
            storage.access(sam, folder).await.unwrap(),
            Some(Access::Manager)
        );
    }
}
