//! Groups: named sets of people, made by admins (decision 35 in the
//! `accordion` repo's `docs/decisions`).
//!
//! A group receives a share the same way a person does, and is a member of
//! shared drives. Groups hold only people, never other groups.
//!
//! **Everyone** is built in. Its members aren't stored: it's every account
//! except guests, so people added later are in it from the start. It can't
//! be renamed, changed, or deleted.
//!
//! Who may manage groups is the server's call: admins, on the People page.

use std::collections::BTreeSet;

use accordion_types::{GroupId, Role, UserId};
use rusqlite::{Connection, OptionalExtension, Transaction};

use super::{Error, Identity, record};
use crate::events::{Action, Actor, NewEvent};

/// The longest a group's name can be, in characters.
pub const MAX_GROUP_NAME_LEN: usize = 50;

/// The roles **Everyone** includes: every account but guests.
macro_rules! everyone_roles {
    () => {
        "('owner', 'admin', 'user')"
    };
}
const EVERYONE_ROLES: &str = everyone_roles!();

/// Every group's members, as `(group_id, user_id)` rows, with
/// **Everyone**'s worked out from roles, for storage's queries.
pub(crate) const MEMBERSHIPS: &str = concat!(
    "SELECT group_id, user_id FROM identity_group_members
     UNION ALL
     SELECT g.id, u.id FROM identity_groups g JOIN identity_users u
     ON g.everyone = 1 AND u.role IN ",
    everyone_roles!()
);

/// The groups the person in SQL parameter `param` (such as `?2`) is in, as
/// a list of group IDs for `IN (...)`.
pub(crate) fn groups_of_sql(param: &str) -> String {
    format!(
        "SELECT group_id FROM identity_group_members WHERE user_id = {param}
         UNION ALL
         SELECT id FROM identity_groups WHERE everyone = 1 AND EXISTS (
             SELECT 1 FROM identity_users WHERE id = {param} AND role IN {EVERYONE_ROLES})"
    )
}

/// A change to who's in a group, for [`GroupHook`].
pub(crate) struct GroupChange<'a> {
    pub group: GroupId,
    pub joined: &'a [UserId],
    pub left: &'a [UserId],
    /// Whether the group is about to be deleted. Its members are still in
    /// it, and are in `left` too.
    pub deleting: bool,
}

/// Told inside the transaction that changes who's in a group, or deletes
/// one, so storage can change what the group's shares reach and tell
/// people's devices. Storage sets it when it opens, so identity on its own,
/// as in its tests, has none.
pub(crate) type GroupHook = fn(&Transaction<'_>, Actor, &GroupChange<'_>) -> rusqlite::Result<()>;

/// A group and who's in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Group {
    pub id: GroupId,
    pub name: String,
    /// Whether it's **Everyone**, the built-in group of every account but
    /// guests.
    pub everyone: bool,
    /// Its members, by name.
    pub members: Vec<UserId>,
    pub created_at: String,
}

impl Identity {
    /// Every group, **Everyone** first, then by name.
    pub async fn groups(&self) -> Result<Vec<Group>, Error> {
        self.db.read(all_groups).await
    }

    /// One group, or `None` if there's no such group.
    pub async fn group(&self, id: GroupId) -> Result<Option<Group>, Error> {
        self.db.read(move |conn| read_group(conn, id)).await
    }

    /// The groups `user` is in, including **Everyone** unless they're a
    /// guest.
    pub async fn groups_of(&self, user: UserId) -> Result<Vec<GroupId>, Error> {
        self.db.read(move |conn| groups_of(conn, user)).await
    }

    /// Makes a group of `members`. Each of them hears about it.
    pub async fn make_group(&self, name: &str, members: &[UserId]) -> Result<Group, Error> {
        let name = validate_group_name(name)?;
        let members: BTreeSet<UserId> = members.iter().copied().collect();
        let actor = self.actor;
        self.db
            .write(move |tx| {
                check_name_free(tx, &name, None)?;
                for &user in &members {
                    check_can_join(tx, user)?;
                }
                let id = GroupId::generate();
                tx.execute(
                    concat!(
                        "INSERT INTO identity_groups (id, name, created_at) VALUES (?1, ?2, ",
                        crate::sql_now!(),
                        ")"
                    ),
                    (id.as_uuid(), &name),
                )?;
                record(
                    tx,
                    actor,
                    NewEvent::new(Action::GroupCreated)
                        .details(serde_json::json!({ "group": id, "name": name })),
                )?;
                for &user in &members {
                    join(tx, actor, id, &name, user)?;
                }
                read_group(tx, id)?.ok_or(Error::GroupNotFound)
            })
            .await
    }

    /// Renames a group.
    pub async fn rename_group(&self, id: GroupId, name: &str) -> Result<Group, Error> {
        let name = validate_group_name(name)?;
        let actor = self.actor;
        self.db
            .write(move |tx| {
                let group = changeable(tx, id)?;
                if group.name != name {
                    check_name_free(tx, &name, Some(id))?;
                    tx.execute(
                        "UPDATE identity_groups SET name = ?2 WHERE id = ?1",
                        (id.as_uuid(), &name),
                    )?;
                    record(
                        tx,
                        actor,
                        NewEvent::new(Action::GroupRenamed).details(serde_json::json!({
                            "group": id,
                            "from": group.name,
                            "to": name,
                        })),
                    )?;
                }
                read_group(tx, id)?.ok_or(Error::GroupNotFound)
            })
            .await
    }

    /// Makes `members` the group's members. Each person who joins hears
    /// about it, and the admin log records each person who joins or
    /// leaves.
    pub async fn set_group_members(&self, id: GroupId, members: &[UserId]) -> Result<Group, Error> {
        let members: BTreeSet<UserId> = members.iter().copied().collect();
        let actor = self.actor;
        let hook = self.group_hook.get().copied();
        self.db
            .write(move |tx| {
                let group = changeable(tx, id)?;
                let before: BTreeSet<UserId> = group.members.iter().copied().collect();
                let joined: Vec<UserId> = members.difference(&before).copied().collect();
                let left: Vec<UserId> = before.difference(&members).copied().collect();
                for &user in &joined {
                    check_can_join(tx, user)?;
                    join(tx, actor, id, &group.name, user)?;
                }
                for &user in &left {
                    tx.execute(
                        "DELETE FROM identity_group_members WHERE group_id = ?1 AND user_id = ?2",
                        (id.as_uuid(), user.as_uuid()),
                    )?;
                    record(
                        tx,
                        actor,
                        NewEvent::new(Action::GroupLeft)
                            .other(user)
                            .details(serde_json::json!({ "group": id, "name": group.name })),
                    )?;
                }
                if let Some(hook) = hook {
                    let change = GroupChange {
                        group: id,
                        joined: &joined,
                        left: &left,
                        deleting: false,
                    };
                    hook(tx, actor, &change)?;
                }
                read_group(tx, id)?.ok_or(Error::GroupNotFound)
            })
            .await
    }

    /// Deletes a group. Its members stay, and only lose what the group was
    /// given.
    pub async fn delete_group(&self, id: GroupId) -> Result<(), Error> {
        let actor = self.actor;
        let hook = self.group_hook.get().copied();
        self.db
            .write(move |tx| {
                let group = changeable(tx, id)?;
                if let Some(hook) = hook {
                    let change = GroupChange {
                        group: id,
                        joined: &[],
                        left: &group.members,
                        deleting: true,
                    };
                    hook(tx, actor, &change)?;
                }
                tx.execute("DELETE FROM identity_groups WHERE id = ?1", [id.as_uuid()])?;
                record(
                    tx,
                    actor,
                    NewEvent::new(Action::GroupDeleted)
                        .details(serde_json::json!({ "group": id, "name": group.name })),
                )?;
                Ok(())
            })
            .await
    }
}

/// Trims a group's name and checks its length.
fn validate_group_name(input: &str) -> Result<String, Error> {
    let name = input.trim();
    let len = name.chars().count();
    if len == 0 || len > MAX_GROUP_NAME_LEN || name.chars().any(char::is_control) {
        return Err(Error::InvalidGroupName);
    }
    Ok(name.to_owned())
}

/// Refuses a name another group has, ignoring case in any language, which
/// SQLite's `NOCASE` can't do. Servers have a few dozen groups at most.
fn check_name_free(conn: &Connection, name: &str, except: Option<GroupId>) -> Result<(), Error> {
    let wanted = name.to_lowercase();
    let mut statement = conn.prepare("SELECT id, name FROM identity_groups")?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let id = GroupId::from_uuid(row.get(0)?);
        let name: String = row.get(1)?;
        if Some(id) != except && name.to_lowercase() == wanted {
            return Err(Error::GroupNameTaken);
        }
    }
    Ok(())
}

/// Refuses someone who doesn't exist, or a guest.
fn check_can_join(conn: &Connection, user: UserId) -> Result<(), Error> {
    let role: Option<String> = conn
        .query_row(
            "SELECT role FROM identity_users WHERE id = ?1",
            [user.as_uuid()],
            |row| row.get(0),
        )
        .optional()?;
    match role.as_deref() {
        None => Err(Error::UserNotFound),
        Some(role) if role == Role::Guest.as_str() => Err(Error::GuestInGroup),
        Some(_) => Ok(()),
    }
}

fn join(
    tx: &Transaction<'_>,
    actor: Actor,
    id: GroupId,
    name: &str,
    user: UserId,
) -> Result<(), Error> {
    tx.execute(
        concat!(
            "INSERT INTO identity_group_members (group_id, user_id, added_at) VALUES (?1, ?2, ",
            crate::sql_now!(),
            ")"
        ),
        (id.as_uuid(), user.as_uuid()),
    )?;
    record(
        tx,
        actor,
        NewEvent::new(Action::GroupJoined)
            .other(user)
            .details(serde_json::json!({ "group": id, "name": name })),
    )
}

/// A group that admins can change, which is any but **Everyone**.
fn changeable(conn: &Connection, id: GroupId) -> Result<Group, Error> {
    let group = read_group(conn, id)?.ok_or(Error::GroupNotFound)?;
    if group.everyone {
        return Err(Error::EveryoneGroup);
    }
    Ok(group)
}

fn read_group(conn: &Connection, id: GroupId) -> Result<Option<Group>, Error> {
    Ok(all_groups(conn)?.into_iter().find(|group| group.id == id))
}

fn all_groups(conn: &Connection) -> Result<Vec<Group>, Error> {
    let mut groups: Vec<Group> = conn
        .prepare(
            "SELECT id, name, everyone, created_at FROM identity_groups
             ORDER BY everyone DESC, name COLLATE NOCASE",
        )?
        .query_map([], |row| {
            Ok(Group {
                id: GroupId::from_uuid(row.get(0)?),
                name: row.get(1)?,
                everyone: row.get(2)?,
                members: Vec::new(),
                created_at: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<_>>()?;
    let everyone: Vec<UserId> = conn
        .prepare(&format!(
            "SELECT id FROM identity_users WHERE role IN {EVERYONE_ROLES}
             ORDER BY display_name COLLATE NOCASE, username"
        ))?
        .query_map([], |row| Ok(UserId::from_uuid(row.get(0)?)))?
        .collect::<rusqlite::Result<_>>()?;
    let mut statement = conn.prepare(
        "SELECT m.user_id FROM identity_group_members m
         JOIN identity_users u ON u.id = m.user_id
         WHERE m.group_id = ?1 ORDER BY u.display_name COLLATE NOCASE, u.username",
    )?;
    for group in &mut groups {
        group.members = if group.everyone {
            everyone.clone()
        } else {
            statement
                .query_map([group.id.as_uuid()], |row| {
                    Ok(UserId::from_uuid(row.get(0)?))
                })?
                .collect::<rusqlite::Result<_>>()?
        };
    }
    Ok(groups)
}

/// Who's in a group, in no particular order. None for a group that doesn't
/// exist.
pub(crate) fn members_of(conn: &Connection, id: GroupId) -> rusqlite::Result<Vec<UserId>> {
    conn.prepare_cached(&format!(
        "SELECT user_id FROM ({MEMBERSHIPS}) WHERE group_id = ?1"
    ))?
    .query_map([id.as_uuid()], |row| Ok(UserId::from_uuid(row.get(0)?)))?
    .collect()
}

/// A group's name, or `None` if there's no such group.
pub(crate) fn name_of(conn: &Connection, id: GroupId) -> rusqlite::Result<Option<String>> {
    conn.query_row(
        "SELECT name FROM identity_groups WHERE id = ?1",
        [id.as_uuid()],
        |row| row.get(0),
    )
    .optional()
}

pub(crate) fn groups_of(conn: &Connection, user: UserId) -> Result<Vec<GroupId>, Error> {
    let mut statement = conn.prepare(&format!(
        "SELECT g.id FROM identity_groups g
         WHERE (g.everyone = 1 AND EXISTS (
                    SELECT 1 FROM identity_users WHERE id = ?1 AND role IN {EVERYONE_ROLES}))
            OR EXISTS (SELECT 1 FROM identity_group_members
                       WHERE group_id = g.id AND user_id = ?1)
         ORDER BY g.everyone DESC, g.name COLLATE NOCASE"
    ))?;
    let ids = statement
        .query_map([user.as_uuid()], |row| Ok(GroupId::from_uuid(row.get(0)?)))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(ids)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::events::{Events, Via};

    async fn identity() -> (tempfile::TempDir, Identity, Events, UserId, UserId, UserId) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db.clone()).await.unwrap();
        let events = Events::open(db).await.unwrap();
        let owner = add(&identity, "owner", "Olive", Role::Owner).await;
        let sam = add(&identity, "sam", "Sam", Role::User).await;
        let guest = add(&identity, "visitor", "Visitor", Role::Guest).await;
        (dir, identity, events, owner, sam, guest)
    }

    async fn add(identity: &Identity, username: &str, name: &str, role: Role) -> UserId {
        identity
            .create_user(super::super::NewUser {
                username: username.into(),
                display_name: name.into(),
                role,
                password: "a long password".into(),
            })
            .await
            .unwrap()
            .id
    }

    #[tokio::test]
    async fn everyone_is_every_account_but_guests() {
        let (_dir, identity, _, owner, sam, guest) = identity().await;
        let groups = identity.groups().await.unwrap();
        assert_eq!(groups.len(), 1);
        assert!(groups[0].everyone);
        assert_eq!(groups[0].name, "Everyone");
        assert_eq!(groups[0].members, vec![owner, sam]);

        let later = add(&identity, "ada", "Ada", Role::Admin).await;
        let everyone = identity.groups().await.unwrap().remove(0);
        assert_eq!(everyone.members, vec![later, owner, sam]);
        assert_eq!(identity.groups_of(sam).await.unwrap(), vec![everyone.id]);
        assert!(identity.groups_of(guest).await.unwrap().is_empty());

        assert!(matches!(
            identity.rename_group(everyone.id, "All").await,
            Err(Error::EveryoneGroup)
        ));
        assert!(matches!(
            identity.set_group_members(everyone.id, &[sam]).await,
            Err(Error::EveryoneGroup)
        ));
        assert!(matches!(
            identity.delete_group(everyone.id).await,
            Err(Error::EveryoneGroup)
        ));
    }

    #[tokio::test]
    async fn makes_renames_changes_and_deletes_a_group() {
        let (_dir, identity, events, owner, sam, guest) = identity().await;
        let admin = identity.acting_as(Actor::person(owner, Via::Web));
        let kids = admin.make_group("  Kids ", &[sam]).await.unwrap();
        assert_eq!(kids.name, "Kids");
        assert_eq!(kids.members, vec![sam]);
        assert!(!kids.everyone);

        // Names are unique, ignoring case in any language.
        let parents = admin.make_group("Élders", &[]).await.unwrap();
        assert!(matches!(
            admin.make_group("kids", &[]).await,
            Err(Error::GroupNameTaken)
        ));
        admin.rename_group(parents.id, "éLDERS").await.unwrap();
        assert!(matches!(
            admin.rename_group(parents.id, "KIDS").await,
            Err(Error::GroupNameTaken)
        ));
        assert!(matches!(
            admin.make_group(" ", &[]).await,
            Err(Error::InvalidGroupName)
        ));
        assert!(matches!(
            admin.make_group(&"x".repeat(51), &[]).await,
            Err(Error::InvalidGroupName)
        ));
        assert!(matches!(
            admin.make_group("Visitors", &[guest]).await,
            Err(Error::GuestInGroup)
        ));
        assert!(matches!(
            admin.make_group("Nobody", &[UserId::generate()]).await,
            Err(Error::UserNotFound)
        ));

        let kids = admin.rename_group(kids.id, "Children").await.unwrap();
        assert_eq!(kids.name, "Children");
        let kids = admin.set_group_members(kids.id, &[owner]).await.unwrap();
        assert_eq!(kids.members, vec![owner]);
        let names: Vec<String> = identity
            .groups()
            .await
            .unwrap()
            .into_iter()
            .map(|group| group.name)
            .collect();
        assert_eq!(names, ["Everyone", "Children", "éLDERS"]);
        assert_eq!(identity.groups_of(owner).await.unwrap().len(), 2);
        assert_eq!(identity.groups_of(sam).await.unwrap().len(), 1);

        admin.delete_group(kids.id).await.unwrap();
        assert_eq!(identity.group(kids.id).await.unwrap(), None);
        assert!(matches!(
            admin.delete_group(kids.id).await,
            Err(Error::GroupNotFound)
        ));

        // The admin log has each step, and Sam's bell has joining, but not
        // leaving. Olive added herself, so her bell is quiet.
        let log: Vec<&str> = events
            .admin_log(None, 50)
            .await
            .unwrap()
            .iter()
            .map(|event| event.action.as_str())
            .filter(|action| action.starts_with("group"))
            .collect();
        assert_eq!(
            log,
            [
                "group_deleted",
                "group_left",
                "group_joined",
                "group_renamed",
                "group_renamed",
                "group_created",
                "group_joined",
                "group_created",
            ]
        );
        let sams: Vec<Action> = events
            .notifications(sam, 10)
            .await
            .unwrap()
            .iter()
            .map(|notice| notice.event.action)
            .collect();
        assert_eq!(sams, [Action::GroupJoined]);
        assert!(events.notifications(owner, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn deleting_an_account_takes_it_out_of_its_groups() {
        let (_dir, identity, _, owner, sam, _) = identity().await;
        let admin = identity.acting_as(Actor::person(owner, Via::Web));
        let kids = admin.make_group("Kids", &[sam, owner]).await.unwrap();
        admin.delete_member(sam).await.unwrap();
        let kids = identity.group(kids.id).await.unwrap().unwrap();
        assert_eq!(kids.members, vec![owner]);
        assert_eq!(identity.groups().await.unwrap()[0].members, vec![owner]);
    }
}
