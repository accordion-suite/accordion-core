//! Setups an admin makes for someone else's computer (decision 25 in the
//! `accordion` repo's `docs/decisions`).
//!
//! An admin selects **Set up a computer** next to a person on the People
//! page, and sends the setup to them. The person pastes it into Accordion's
//! app, which opens their browser at the sign-in page, or at the welcome
//! page if the setup carries a link to set a first password. They sign in
//! as themselves and approve the app, as they would at home.
//!
//! The setup holds no session, so the admin learns nothing that lets them
//! in. It carries a secret, which the app sends with its sign-in so the
//! server knows which setup it finishes, and, on a server with remote
//! access, a temporary tunnel key. The server lets that key reach only
//! signing in, the welcome page, and approving an app.
//!
//! Each setup is for one person, works once, for 7 days, and each person
//! has at most one waiting. Signing in as someone else through it cancels
//! it. The database stores only a SHA-256 hash of the secret.

use std::fmt;

use accordion_types::{DeviceSetupId, SessionId, UserId};
use rusqlite::{OptionalExtension, Row};
use sha2::{Digest, Sha256};

use super::remote_device::free_temporary_host;
use super::{Error, Identity, Session, exists, record};
use crate::events::{Action, NewEvent};
use crate::{random, sql_now};

/// Letters in a secret: 26^16 is about 2^75.
const LEN: usize = 16;

/// A setup's secret. Show it once, inside the setup, and never log it.
pub struct SetupSecret(String);

impl SetupSecret {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SetupSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SetupSecret(..)")
    }
}

macro_rules! setup_columns {
    () => {
        "s.id, s.user_id, s.made_by, s.welcome, s.tunnel_host, s.created_at, s.expires_at"
    };
}

/// A setup that's waiting to be used.
///
/// Times are ISO 8601 in UTC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceSetup {
    pub id: DeviceSetupId,
    /// Whose computer it's for.
    pub user_id: UserId,
    /// The admin who made it, unless their account has since been deleted.
    pub made_by: Option<UserId>,
    /// Whether it carries a link to set a first password.
    pub welcome: bool,
    /// The last part of its temporary key's address in the tunnel's /24,
    /// if it carries one.
    pub tunnel_host: Option<u8>,
    pub created_at: String,
    pub expires_at: String,
}

/// A setup that was just made.
#[derive(Debug)]
pub struct MadeDeviceSetup {
    pub setup: DeviceSetup,
    pub secret: SetupSecret,
}

/// What came of an app signing in with a setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetupUse {
    /// The person it was for signed in, so it's used up.
    Used,
    /// Someone else signed in, so the setup is canceled and their new
    /// session ended.
    SomeoneElse,
    /// No setup that's waiting has that secret.
    NotValid,
}

/// Which setup, for [`Identity::use_device_setup`].
enum Which {
    Secret(Vec<u8>),
    Id(DeviceSetupId),
}

impl Identity {
    /// Makes a setup for `user_id`'s computer, replacing any setup that's
    /// waiting for them. With `tunnel_key`, it carries that temporary
    /// tunnel key, which gets an address of its own. `welcome` says whether
    /// the caller puts a link to set a first password in it.
    ///
    /// Only admins may make setups, which is up to the caller to check, as
    /// is a recent sign-in.
    pub async fn make_device_setup(
        &self,
        user_id: UserId,
        tunnel_key: Option<[u8; 32]>,
        welcome: bool,
    ) -> Result<MadeDeviceSetup, Error> {
        let secret = random::letters(LEN);
        let hash = Sha256::digest(secret.as_bytes()).to_vec();
        let id = DeviceSetupId::generate();
        let actor = self.actor;
        let setup = self
            .db
            .write(move |tx| {
                if !exists(tx, "id = ?1", [user_id.as_uuid()])? {
                    return Err(Error::UserNotFound);
                }
                if !exists(tx, "id = ?1 AND turned_off_at IS NULL", [user_id.as_uuid()])? {
                    return Err(Error::TurnedOff);
                }
                // The setup it replaces gives up its address first.
                tx.execute(
                    "DELETE FROM identity_device_setups WHERE user_id = ?1",
                    [user_id.as_uuid()],
                )?;
                let tunnel_host = match tunnel_key {
                    Some(_) => Some(free_temporary_host(tx)?.ok_or(Error::NoRemoteAddressLeft)?),
                    None => None,
                };
                tx.execute(
                    concat!(
                        "INSERT INTO identity_device_setups (id, user_id, made_by, secret_hash, \
                         welcome, tunnel_key, tunnel_host, created_at, expires_at)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ",
                        sql_now!(),
                        ", ",
                        sql_now!("+7 days"),
                        ")"
                    ),
                    (
                        id.as_uuid(),
                        user_id.as_uuid(),
                        actor.user.map(|user| user.as_uuid()),
                        hash,
                        welcome,
                        tunnel_key.map(Vec::from),
                        tunnel_host,
                    ),
                )?;
                record(
                    tx,
                    actor,
                    NewEvent::new(Action::AccountChanged)
                        .other(user_id)
                        .details(serde_json::json!({ "change": "device_setup" })),
                )?;
                Ok(tx.query_row(
                    concat!(
                        "SELECT ",
                        setup_columns!(),
                        " FROM identity_device_setups s WHERE s.id = ?1"
                    ),
                    [id.as_uuid()],
                    setup_from_row,
                )?)
            })
            .await?;
        // The tunnel lets the new key in, and the replaced one out.
        self.remote_devices_changed
            .send_modify(|version| *version += 1);
        Ok(MadeDeviceSetup {
            setup,
            secret: SetupSecret(secret),
        })
    }

    /// The setups waiting to be used, for `user_id` or, with `None`, for
    /// everyone, oldest first.
    pub async fn device_setups(&self, user_id: Option<UserId>) -> Result<Vec<DeviceSetup>, Error> {
        self.db
            .read(move |conn| {
                conn.prepare(concat!(
                    "SELECT ",
                    setup_columns!(),
                    " FROM identity_device_setups s
                     WHERE (?1 IS NULL OR s.user_id = ?1) AND s.used_at IS NULL
                       AND s.expires_at > ",
                    sql_now!(),
                    " ORDER BY s.created_at, s.id"
                ))?
                .query_map([user_id.map(|user| user.as_uuid())], setup_from_row)?
                .collect()
            })
            .await
            .map_err(Error::from)
    }

    /// Cancels `user_id`'s setup before it's used, which cuts its key off
    /// at once. Returns `false` if they have no such setup.
    ///
    /// Checking that the caller may do this is up to the caller: people can
    /// cancel their own, and admins anyone's.
    pub async fn cancel_device_setup(
        &self,
        user_id: UserId,
        id: DeviceSetupId,
    ) -> Result<bool, Error> {
        let actor = self.actor_or(user_id);
        let canceled = self
            .db
            .write(move |tx| {
                let deleted = tx.execute(
                    "DELETE FROM identity_device_setups
                     WHERE user_id = ?1 AND id = ?2 AND used_at IS NULL",
                    (user_id.as_uuid(), id.as_uuid()),
                )?;
                if deleted == 0 {
                    return Ok::<_, Error>(false);
                }
                record(
                    tx,
                    actor,
                    NewEvent::new(Action::AccountChanged)
                        .other(user_id)
                        .details(serde_json::json!({ "change": "device_setup_canceled" })),
                )?;
                Ok(true)
            })
            .await?;
        if canceled {
            self.remote_devices_changed
                .send_modify(|version| *version += 1);
        }
        Ok(canceled)
    }

    /// Finishes the setup with `secret` for the app signed in as `session`.
    /// If the setup is for someone else, it's canceled and the session
    /// ended, so a setup never signs in anyone but the person it names.
    pub async fn use_device_setup(
        &self,
        secret: &str,
        session: &Session,
    ) -> Result<SetupUse, Error> {
        let Some(secret) = random::parse_letters(secret, LEN) else {
            return Ok(SetupUse::NotValid);
        };
        let hash = Sha256::digest(secret.as_bytes()).to_vec();
        self.finish_setup(Which::Secret(hash), session).await
    }

    /// The same, for the setup whose temporary key the app came through,
    /// such as an app that didn't send the secret.
    pub async fn use_device_setup_by_id(
        &self,
        id: DeviceSetupId,
        session: &Session,
    ) -> Result<SetupUse, Error> {
        self.finish_setup(Which::Id(id), session).await
    }

    async fn finish_setup(&self, which: Which, session: &Session) -> Result<SetupUse, Error> {
        let session_user = session.user_id;
        let actor = self.actor_or(session_user);
        let (outcome, setup_for) = self
            .db
            .write(move |tx| {
                let (condition, key): (&str, Vec<u8>) = match &which {
                    Which::Secret(hash) => ("secret_hash = ?1", hash.clone()),
                    Which::Id(id) => ("id = ?1", id.as_uuid().as_bytes().to_vec()),
                };
                let found: Option<uuid::Uuid> = tx
                    .query_row(
                        &format!(
                            "SELECT user_id FROM identity_device_setups
                             WHERE {condition} AND used_at IS NULL AND expires_at > {}",
                            sql_now!()
                        ),
                        [&key],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(setup_for) = found else {
                    return Ok::<_, Error>((SetupUse::NotValid, None));
                };
                let setup_for = UserId::from_uuid(setup_for);
                if setup_for == session_user {
                    // Its key works a minute longer, so the answer gets back
                    // to the app through the tunnel it came in.
                    tx.execute(
                        &format!(
                            "UPDATE identity_device_setups
                             SET used_at = {}, expires_at = {} WHERE {condition}",
                            sql_now!(),
                            sql_now!("+1 minute")
                        ),
                        [&key],
                    )?;
                    return Ok((SetupUse::Used, Some(setup_for)));
                }
                tx.execute(
                    &format!("DELETE FROM identity_device_setups WHERE {condition}"),
                    [&key],
                )?;
                record(
                    tx,
                    actor,
                    NewEvent::new(Action::AccountChanged)
                        .other(setup_for)
                        .details(serde_json::json!({
                            "change": "device_setup_canceled",
                            "someone_else": true,
                        })),
                )?;
                Ok((SetupUse::SomeoneElse, Some(setup_for)))
            })
            .await?;
        if setup_for.is_some() {
            self.remote_devices_changed
                .send_modify(|version| *version += 1);
        }
        if outcome == SetupUse::SomeoneElse {
            self.end_session(session_user, session.id).await?;
        }
        Ok(outcome)
    }

    /// Cancels the setup whose temporary key someone else signed in
    /// through, and ends `session`, the session they signed in with.
    pub async fn refuse_device_setup(
        &self,
        id: DeviceSetupId,
        session: Option<(UserId, SessionId)>,
    ) -> Result<(), Error> {
        let actor = self.actor;
        let canceled = self
            .db
            .write(move |tx| {
                let setup_for: Option<uuid::Uuid> = tx
                    .query_row(
                        "DELETE FROM identity_device_setups WHERE id = ?1 RETURNING user_id",
                        [id.as_uuid()],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(setup_for) = setup_for else {
                    return Ok::<_, Error>(false);
                };
                record(
                    tx,
                    actor,
                    NewEvent::new(Action::AccountChanged)
                        .other(UserId::from_uuid(setup_for))
                        .details(serde_json::json!({
                            "change": "device_setup_canceled",
                            "someone_else": true,
                        })),
                )?;
                Ok(true)
            })
            .await?;
        if canceled {
            self.remote_devices_changed
                .send_modify(|version| *version += 1);
        }
        if let Some((user_id, session_id)) = session {
            self.end_session(user_id, session_id).await?;
        }
        Ok(())
    }
}

fn setup_from_row(row: &Row<'_>) -> rusqlite::Result<DeviceSetup> {
    Ok(DeviceSetup {
        id: DeviceSetupId::from_uuid(row.get(0)?),
        user_id: UserId::from_uuid(row.get(1)?),
        made_by: row.get::<_, Option<uuid::Uuid>>(2)?.map(UserId::from_uuid),
        welcome: row.get(3)?,
        tunnel_host: row.get(4)?,
        created_at: row.get(5)?,
        expires_at: row.get(6)?,
    })
}

#[cfg(test)]
mod tests {
    use accordion_types::Role;

    use super::*;
    use crate::db::Database;
    use crate::events::{Actor, Via};
    use crate::identity::{AuthMethod, Client, NewUser};

    async fn start() -> (tempfile::TempDir, Identity, UserId, UserId) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db).await.unwrap();
        let mut ids = Vec::new();
        for (username, role) in [("admin", Role::Admin), ("sam", Role::User)] {
            let user = identity
                .create_user(NewUser {
                    username: username.into(),
                    display_name: username.into(),
                    role,
                    password: "correct horse battery".into(),
                })
                .await
                .unwrap();
            ids.push(user.id);
        }
        let admin = identity.acting_as(Actor {
            user: Some(ids[0]),
            via: Via::Web,
            address: None,
        });
        (dir, admin, ids[0], ids[1])
    }

    async fn app_session(identity: &Identity, user: UserId) -> Session {
        let (token, _) = identity
            .create_session(user, Client::App, "Sam's laptop", AuthMethod::Password)
            .await
            .unwrap();
        identity
            .check_session(token.as_str())
            .await
            .unwrap()
            .unwrap()
            .session
    }

    #[tokio::test]
    async fn a_setup_signs_in_its_person_once() {
        let (_dir, identity, admin, sam) = start().await;
        let made = identity
            .make_device_setup(sam, Some([7; 32]), true)
            .await
            .unwrap();
        assert_eq!(made.setup.user_id, sam);
        assert_eq!(made.setup.made_by, Some(admin));
        assert!(made.setup.welcome);
        assert_eq!(made.setup.tunnel_host, Some(254));
        assert_eq!(identity.device_setups(Some(sam)).await.unwrap().len(), 1);
        assert!(
            identity
                .device_setups(Some(admin))
                .await
                .unwrap()
                .is_empty()
        );

        // Its key is a temporary peer for the setup's person.
        let peers = identity.tunnel_peers().await.unwrap();
        let peer = peers.iter().find(|peer| peer.host == 254).unwrap();
        assert!(peer.temporary);
        assert_eq!(peer.setup, Some((made.setup.id, sam)));

        let session = app_session(&identity, sam).await;
        assert_eq!(
            identity
                .use_device_setup(made.secret.as_str(), &session)
                .await
                .unwrap(),
            SetupUse::Used
        );
        assert!(identity.device_setups(Some(sam)).await.unwrap().is_empty());
        // The key stays a minute, so the answer gets back.
        assert!(
            identity
                .tunnel_peers()
                .await
                .unwrap()
                .iter()
                .any(|peer| peer.host == 254)
        );
        assert_eq!(
            identity
                .use_device_setup(made.secret.as_str(), &session)
                .await
                .unwrap(),
            SetupUse::NotValid,
            "a setup works once"
        );
    }

    #[tokio::test]
    async fn someone_else_signing_in_cancels_it() {
        let (_dir, identity, admin, sam) = start().await;
        let made = identity
            .make_device_setup(sam, Some([7; 32]), false)
            .await
            .unwrap();
        let session = app_session(&identity, admin).await;
        assert_eq!(
            identity
                .use_device_setup(made.secret.as_str(), &session)
                .await
                .unwrap(),
            SetupUse::SomeoneElse
        );
        assert!(identity.device_setups(None).await.unwrap().is_empty());
        assert!(identity.tunnel_peers().await.unwrap().is_empty());
        assert!(
            identity.sessions(admin).await.unwrap().is_empty(),
            "their session ended"
        );

        // Through the key, without the secret.
        let made = identity
            .make_device_setup(sam, Some([7; 32]), false)
            .await
            .unwrap();
        let session = app_session(&identity, admin).await;
        assert_eq!(
            identity
                .use_device_setup_by_id(made.setup.id, &session)
                .await
                .unwrap(),
            SetupUse::SomeoneElse
        );
        assert!(identity.device_setups(None).await.unwrap().is_empty());

        // Signing in through the key in the browser.
        let made = identity
            .make_device_setup(sam, Some([7; 32]), false)
            .await
            .unwrap();
        let session = app_session(&identity, admin).await;
        identity
            .refuse_device_setup(made.setup.id, Some((admin, session.id)))
            .await
            .unwrap();
        assert!(identity.device_setups(None).await.unwrap().is_empty());
        assert!(identity.sessions(admin).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn each_person_has_one_and_can_cancel_it() {
        let (_dir, identity, _admin, sam) = start().await;
        let old = identity
            .make_device_setup(sam, Some([7; 32]), false)
            .await
            .unwrap();
        let new = identity
            .make_device_setup(sam, Some([8; 32]), false)
            .await
            .unwrap();
        let waiting = identity.device_setups(None).await.unwrap();
        assert_eq!(waiting.len(), 1);
        assert_eq!(waiting[0].id, new.setup.id);
        // The replaced setup gave up its address.
        assert_eq!(new.setup.tunnel_host, Some(254));
        let session = app_session(&identity, sam).await;
        assert_eq!(
            identity
                .use_device_setup(old.secret.as_str(), &session)
                .await
                .unwrap(),
            SetupUse::NotValid
        );

        assert!(
            identity
                .cancel_device_setup(sam, new.setup.id)
                .await
                .unwrap()
        );
        assert!(
            !identity
                .cancel_device_setup(sam, new.setup.id)
                .await
                .unwrap()
        );
        assert!(identity.tunnel_peers().await.unwrap().is_empty());
        assert_eq!(
            identity
                .use_device_setup(new.secret.as_str(), &session)
                .await
                .unwrap(),
            SetupUse::NotValid
        );

        // Expired setups don't wait or let their key in.
        identity
            .make_device_setup(sam, Some([7; 32]), false)
            .await
            .unwrap();
        identity
            .db
            .write(|tx| {
                tx.execute(
                    "UPDATE identity_device_setups SET expires_at = '2000-01-01T00:00:00.000Z'",
                    [],
                )
            })
            .await
            .unwrap();
        assert!(identity.device_setups(None).await.unwrap().is_empty());
        assert!(identity.tunnel_peers().await.unwrap().is_empty());
    }
}
