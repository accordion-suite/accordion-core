//! Shortcuts in My Drive to items, often ones shared with the person, so a
//! shared folder sits beside their own (decision 35).
//!
//! A shortcut belongs to the person who made it, and only they see it. It
//! goes in My Drive or one of their folders in it, and has a name of its
//! own, the item's name when it was made. When they can't open the item
//! any more, the shortcut stays, without the item, and opening it asks for
//! access. Sync and WebDAV leave shortcuts out.
//!
//! Removing a shortcut keeps it for a day, so it can be undone.

use accordion_types::{ItemId, ShortcutId, UserId};
use rusqlite::{Connection, OptionalExtension, Row};

use super::shares::access;
use super::{Access, Error, Item, ItemKind, MY_DRIVE, Storage, check_name, item, location};
use crate::db;
use crate::live::{self, Audience, Hint};
use crate::sql_now;

/// A shortcut, with the item it leads to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Shortcut {
    pub id: ShortcutId,
    /// Who made it, the only person who sees it.
    pub owner: UserId,
    /// The folder it's in.
    pub parent: ItemId,
    /// The item it leads to.
    pub target: ItemId,
    pub name: String,
    /// Whether it leads to a folder.
    pub folder: bool,
    pub created_at: String,
    /// The item, and what the owner may do with it, while they can open
    /// it. `None` once it's unshared, in the trash, or deleted.
    pub item: Option<(Item, Access)>,
}

impl Storage {
    /// Adds a shortcut to `target` in `folder`, named as the item is.
    /// `user` must be able to open the item, and `folder` must be My Drive
    /// or one of their folders in it.
    pub async fn add_shortcut(
        &self,
        user: UserId,
        target: ItemId,
        folder: ItemId,
    ) -> Result<Shortcut, Error> {
        self.inner
            .db
            .write(move |tx| {
                let Some((item, _)) = opened(tx, user, target)? else {
                    return Err(Error::NotFound);
                };
                if item.parent.is_none() {
                    return Err(Error::TopFolder);
                }
                check_folder(tx, user, folder)?;
                check_free(tx, user, folder, target)?;
                let id = ShortcutId::generate();
                tx.execute(
                    concat!(
                        "INSERT INTO storage_shortcuts
                             (id, owner_id, parent_id, target_id, name, folder, created_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ",
                        sql_now!(),
                        ")"
                    ),
                    (
                        id.as_uuid(),
                        user.as_uuid(),
                        folder.as_uuid(),
                        target.as_uuid(),
                        &item.name,
                        item.kind == ItemKind::Folder,
                    ),
                )?;
                changed(user, folder);
                shortcut(tx, user, id)
            })
            .await
    }

    /// The shortcuts `user` made in `folder`, by name.
    pub async fn shortcuts(&self, user: UserId, folder: ItemId) -> Result<Vec<Shortcut>, Error> {
        self.inner
            .db
            .read(move |conn| {
                let rows = conn
                    .prepare(&format!(
                        "{SELECT} WHERE owner_id = ?1 AND parent_id = ?2 AND removed_at IS NULL
                         ORDER BY name, id"
                    ))?
                    .query_map((user.as_uuid(), folder.as_uuid()), row)?
                    .collect::<Result<Vec<_>, _>>()?;
                rows.into_iter()
                    .map(|found| with_item(conn, found))
                    .collect()
            })
            .await
    }

    /// One of `user`'s shortcuts.
    pub async fn shortcut(&self, user: UserId, id: ShortcutId) -> Result<Shortcut, Error> {
        self.inner
            .db
            .read(move |conn| shortcut(conn, user, id))
            .await
    }

    /// Gives one of `user`'s shortcuts a new name. Its item keeps its own.
    pub async fn rename_shortcut(
        &self,
        user: UserId,
        id: ShortcutId,
        name: &str,
    ) -> Result<Shortcut, Error> {
        let name = check_name(name)?;
        self.inner
            .db
            .write(move |tx| {
                let found = shortcut(tx, user, id)?;
                if !location(tx, found.parent)?.visible {
                    return Err(Error::InTrash);
                }
                tx.execute(
                    "UPDATE storage_shortcuts SET name = ?2 WHERE id = ?1",
                    (id.as_uuid(), &name),
                )?;
                changed(user, found.parent);
                shortcut(tx, user, id)
            })
            .await
    }

    /// Moves one of `user`'s shortcuts to `folder`, My Drive or one of
    /// their folders in it.
    pub async fn move_shortcut(
        &self,
        user: UserId,
        id: ShortcutId,
        folder: ItemId,
    ) -> Result<Shortcut, Error> {
        self.inner
            .db
            .write(move |tx| {
                let found = shortcut(tx, user, id)?;
                if found.parent == folder {
                    return Ok(found);
                }
                if !location(tx, found.parent)?.visible {
                    return Err(Error::InTrash);
                }
                check_folder(tx, user, folder)?;
                check_free(tx, user, folder, found.target)?;
                tx.execute(
                    "UPDATE storage_shortcuts SET parent_id = ?2 WHERE id = ?1",
                    (id.as_uuid(), folder.as_uuid()),
                )?;
                changed(user, found.parent);
                changed(user, folder);
                shortcut(tx, user, id)
            })
            .await
    }

    /// Removes one of `user`'s shortcuts. The item stays as it is.
    /// [`Storage::restore_shortcut`] puts it back for a day.
    pub async fn remove_shortcut(&self, user: UserId, id: ShortcutId) -> Result<(), Error> {
        self.inner
            .db
            .write(move |tx| {
                let found = shortcut(tx, user, id)?;
                tx.execute(
                    concat!(
                        "UPDATE storage_shortcuts SET removed_at = ",
                        sql_now!(),
                        " WHERE id = ?1"
                    ),
                    [id.as_uuid()],
                )?;
                changed(user, found.parent);
                Ok(())
            })
            .await
    }

    /// Puts back a shortcut `user` removed in the last day, where it was.
    pub async fn restore_shortcut(&self, user: UserId, id: ShortcutId) -> Result<Shortcut, Error> {
        self.inner
            .db
            .write(move |tx| {
                let found = tx
                    .query_row(
                        &format!(
                            "{SELECT} WHERE id = ?1 AND owner_id = ?2 AND removed_at IS NOT NULL"
                        ),
                        (id.as_uuid(), user.as_uuid()),
                        row,
                    )
                    .optional()?
                    .ok_or(Error::NoShortcut)?;
                if !location(tx, found.parent)?.visible {
                    return Err(Error::InTrash);
                }
                check_free(tx, user, found.parent, found.target)?;
                tx.execute(
                    "UPDATE storage_shortcuts SET removed_at = NULL WHERE id = ?1",
                    [id.as_uuid()],
                )?;
                changed(user, found.parent);
                shortcut(tx, user, id)
            })
            .await
    }
}

/// Forgets shortcuts removed more than a day ago. Part of upkeep.
pub(super) fn forget_removed(conn: &Connection) -> rusqlite::Result<usize> {
    conn.execute(
        concat!(
            "DELETE FROM storage_shortcuts WHERE removed_at < ",
            sql_now!("-1 day")
        ),
        [],
    )
}

const SELECT: &str = "SELECT id, owner_id, parent_id, target_id, name, folder, created_at
                      FROM storage_shortcuts";

fn row(row: &Row<'_>) -> rusqlite::Result<Shortcut> {
    Ok(Shortcut {
        id: ShortcutId::from_uuid(row.get(0)?),
        owner: UserId::from_uuid(row.get(1)?),
        parent: ItemId::from_uuid(row.get(2)?),
        target: ItemId::from_uuid(row.get(3)?),
        name: row.get(4)?,
        folder: row.get(5)?,
        created_at: row.get(6)?,
        item: None,
    })
}

/// One of `user`'s shortcuts that isn't removed, with its item.
fn shortcut(conn: &Connection, user: UserId, id: ShortcutId) -> Result<Shortcut, Error> {
    let found = conn
        .query_row(
            &format!("{SELECT} WHERE id = ?1 AND owner_id = ?2 AND removed_at IS NULL"),
            (id.as_uuid(), user.as_uuid()),
            row,
        )
        .optional()?
        .ok_or(Error::NoShortcut)?;
    with_item(conn, found)
}

fn with_item(conn: &Connection, mut found: Shortcut) -> Result<Shortcut, Error> {
    found.item = opened(conn, found.owner, found.target)?;
    Ok(found)
}

/// The item and what `user` may do with it, if they can open it outside
/// the trash. Owners can open their own items in the trash, but a shortcut
/// doesn't lead there.
fn opened(conn: &Connection, user: UserId, id: ItemId) -> Result<Option<(Item, Access)>, Error> {
    let Some(level) = access(conn, user, id)? else {
        return Ok(None);
    };
    if !location(conn, id)?.visible {
        return Ok(None);
    }
    Ok(item(conn, id)?.map(|item| (item, level)))
}

/// Checks that a shortcut of `user`'s can go in `folder`: My Drive, or one
/// of their folders in it, outside the trash.
fn check_folder(conn: &Connection, user: UserId, folder: ItemId) -> Result<(), Error> {
    let found = item(conn, folder)?.ok_or(Error::NotFound)?;
    if found.owner != user {
        return Err(match access(conn, user, folder)? {
            Some(_) => Error::ShortcutPlace,
            None => Error::NotFound,
        });
    }
    if found.kind != ItemKind::Folder {
        return Err(Error::NotAFolder);
    }
    let place = location(conn, folder)?;
    if !place.visible {
        return Err(Error::InTrash);
    }
    if place.place.as_deref() != Some(MY_DRIVE) {
        return Err(Error::ShortcutPlace);
    }
    Ok(())
}

/// Checks that `folder` has no shortcut of `user`'s to `target` yet.
fn check_free(
    conn: &Connection,
    user: UserId,
    folder: ItemId,
    target: ItemId,
) -> Result<(), Error> {
    let taken: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM storage_shortcuts
             WHERE owner_id = ?1 AND parent_id = ?2 AND target_id = ?3 AND removed_at IS NULL)",
        (user.as_uuid(), folder.as_uuid(), target.as_uuid()),
        |row| row.get(0),
    )?;
    if taken {
        Err(Error::ShortcutExists)
    } else {
        Ok(())
    }
}

/// Tells `user`'s other tabs that `folder`'s list changed. Only they see
/// their shortcuts.
fn changed(user: UserId, folder: ItemId) {
    db::hint(Hint {
        kind: live::DRIVE_ITEMS,
        id: Some(folder.to_string()),
        audience: Audience::People(vec![user]),
    });
}
