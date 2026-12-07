//! Identity: user accounts, roles, and sign-in checks.
//!
//! This is the one place that knows who users are. Modules ask it, through
//! this API, and never read the `identity_` tables directly.

mod app_code;
mod app_password;
mod appearance;
mod device_setup;
mod groups;
pub mod limits;
mod members;
mod oauth;
pub mod password;
mod pictures;
mod remote_device;
mod session;
mod welcome;

pub use app_code::{AppCode, MadeAppCode};
pub use app_password::{AppPassword, AppPasswordSecret, AppPasswordUse, UsingAppPassword};
pub use appearance::{Appearance, Color, Style, Vision};
pub use device_setup::{DeviceSetup, MadeDeviceSetup, SetupSecret, SetupUse};
pub use groups::{Group, MAX_GROUP_NAME_LEN};
pub(crate) use groups::{GroupChange, GroupHook, MEMBERSHIPS, groups_of_sql, members_of, name_of};
pub use limits::SignInFrom;
pub use members::{AppPasswords, LinkPurpose, LinkToken, Member, PasswordLink};
pub use oauth::{AppRequest, AuthorizationCode, is_challenge};
pub use pictures::{MAX_PICTURE_BYTES, NewPicture, PRESETS, Picture, PictureFile};
pub use remote_device::{
    MAX_PER_PERSON as MAX_REMOTE_DEVICES, NewRemoteDevice, RemoteDevice, TunnelPeer,
};
pub use session::{AuthMethod, Client, Session, SessionToken, SignedIn};

use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use accordion_types::{Role, SessionId, UserId};
use rusqlite::{Connection, OptionalExtension, Row, Transaction};
use tokio::sync::{broadcast, watch};

use crate::db::{self, Database, Migration};
use crate::events::{self, Action, Actor, NewEvent};

const OWNER: &str = "identity";

static MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "Create users",
        sql: "
        CREATE TABLE identity_users (
            id BLOB PRIMARY KEY CHECK (length(id) = 16),
            username TEXT NOT NULL UNIQUE,
            display_name TEXT NOT NULL,
            role TEXT NOT NULL CHECK (role IN ('owner', 'admin', 'user', 'guest')),
            -- NULL until the user sets a password. Passkey-only accounts may
            -- never have one.
            password_hash TEXT,
            created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
        ) STRICT, WITHOUT ROWID;

        -- Backs up the check in create_user: there's only ever one owner.
        CREATE UNIQUE INDEX identity_users_one_owner ON identity_users (role)
            WHERE role = 'owner';
    ",
    },
    Migration {
        version: 2,
        name: "Create sessions",
        sql: "
        CREATE TABLE identity_sessions (
            id BLOB PRIMARY KEY CHECK (length(id) = 16),
            user_id BLOB NOT NULL REFERENCES identity_users (id) ON DELETE CASCADE,
            -- SHA-256 of the token. The token itself is never stored.
            token_hash BLOB NOT NULL UNIQUE CHECK (length(token_hash) = 32),
            client TEXT NOT NULL CHECK (client IN ('browser', 'app')),
            device_name TEXT NOT NULL,
            auth_method TEXT NOT NULL
                CHECK (auth_method IN ('password', 'password_totp', 'passkey')),
            -- When the user last proved who they are, for sensitive actions.
            authenticated_at TEXT NOT NULL,
            created_at TEXT NOT NULL,
            -- Updated at most once an hour, so checks stay reads.
            last_used_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;

        CREATE INDEX identity_sessions_user ON identity_sessions (user_id);
    ",
    },
    Migration {
        version: 3,
        name: "Create app passwords",
        sql: "
        CREATE TABLE identity_app_passwords (
            id BLOB PRIMARY KEY CHECK (length(id) = 16),
            user_id BLOB NOT NULL REFERENCES identity_users (id) ON DELETE CASCADE,
            -- SHA-256 of the password. The password itself is never stored.
            password_hash BLOB NOT NULL UNIQUE CHECK (length(password_hash) = 32),
            -- Mail (IMAP and SMTP), or files, calendars, and contacts (WebDAV,
            -- CalDAV, and CardDAV).
            use_for TEXT NOT NULL CHECK (use_for IN ('mail', 'dav')),
            device_name TEXT NOT NULL,
            created_at TEXT NOT NULL,
            -- NULL until first used. Updated at most once an hour.
            last_used_at TEXT
        ) STRICT, WITHOUT ROWID;

        CREATE INDEX identity_app_passwords_user ON identity_app_passwords (user_id);
    ",
    },
    Migration {
        version: 4,
        name: "Add password links and turning accounts off",
        sql: "
        -- Set while an admin has turned the account off. It can't sign in,
        -- but its files and settings stay.
        ALTER TABLE identity_users ADD COLUMN turned_off_at TEXT;

        -- One unused link per account, for setting a first password or a
        -- new one after a reset.
        CREATE TABLE identity_password_links (
            user_id BLOB PRIMARY KEY REFERENCES identity_users (id) ON DELETE CASCADE,
            -- SHA-256 of the link's secret. The secret itself is never stored.
            token_hash BLOB NOT NULL UNIQUE CHECK (length(token_hash) = 32),
            purpose TEXT NOT NULL CHECK (purpose IN ('new_account', 'reset')),
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;
    ",
    },
    Migration {
        version: 5,
        name: "Create remote access devices",
        sql: "
        CREATE TABLE identity_remote_devices (
            id BLOB PRIMARY KEY CHECK (length(id) = 16),
            user_id BLOB NOT NULL REFERENCES identity_users (id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            -- The device's WireGuard public key. Its private key is never
            -- stored.
            public_key BLOB NOT NULL UNIQUE CHECK (length(public_key) = 32),
            -- The last part of its address in the tunnel's /24.
            host INTEGER NOT NULL UNIQUE CHECK (host BETWEEN 2 AND 254),
            -- The server's home address and the UDP port in its setup, so
            -- a setup that's out of date shows.
            home_address TEXT NOT NULL,
            port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
            created_at TEXT NOT NULL,
            -- When it last connected from away.
            last_connected_at TEXT
        ) STRICT, WITHOUT ROWID;

        CREATE INDEX identity_remote_devices_user ON identity_remote_devices (user_id);
    ",
    },
    Migration {
        version: 6,
        name: "Create codes for adding apps",
        sql: "
        -- One unused code per person, made in the session that's signed in,
        -- for adding one of Accordion's apps (decision 23).
        CREATE TABLE identity_app_codes (
            user_id BLOB PRIMARY KEY REFERENCES identity_users (id) ON DELETE CASCADE,
            -- SHA-256 of the code. The code itself is never stored.
            code_hash BLOB NOT NULL UNIQUE CHECK (length(code_hash) = 32),
            -- Not a reference: the code stops working when the session ends,
            -- which redeeming checks.
            session_id BLOB NOT NULL,
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;
    ",
    },
    Migration {
        version: 7,
        name: "Add tunnels for Accordion's apps",
        sql: "
        -- An Accordion app's own tunnel key, which works only while the
        -- app's session does (decision 23). Devices set up for the
        -- WireGuard apps have none.
        ALTER TABLE identity_remote_devices
            ADD COLUMN session_id BLOB REFERENCES identity_sessions (id) ON DELETE CASCADE;
        CREATE UNIQUE INDEX identity_remote_devices_session
            ON identity_remote_devices (session_id);

        -- The temporary tunnel key a code carries, so an app away from home
        -- can reach the address that redeems it, and its address in the
        -- tunnel's /24.
        ALTER TABLE identity_app_codes ADD COLUMN tunnel_key BLOB
            CHECK (tunnel_key IS NULL OR length(tunnel_key) = 32);
        ALTER TABLE identity_app_codes ADD COLUMN tunnel_host INTEGER
            CHECK (tunnel_host IS NULL OR tunnel_host BETWEEN 2 AND 254);
    ",
    },
    Migration {
        version: 8,
        name: "Create codes for signing in apps through the browser",
        sql: "
        -- Codes from allowing one of Accordion's apps in the browser, which
        -- the app trades for a session with its PKCE secret (decision 3).
        CREATE TABLE identity_oauth_codes (
            -- SHA-256 of the code. The code itself is never stored.
            code_hash BLOB PRIMARY KEY CHECK (length(code_hash) = 32),
            -- The browser session that allowed the app. Not a reference: the
            -- code stops working when the session ends, which trading it
            -- checks.
            session_id BLOB NOT NULL,
            client_id TEXT NOT NULL,
            redirect_uri TEXT NOT NULL,
            -- SHA-256 of the app's secret, in base64url.
            code_challenge TEXT NOT NULL,
            device_name TEXT NOT NULL,
            expires_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;
    ",
    },
    Migration {
        version: 9,
        name: "Create setups for someone else's computer",
        sql: "
        -- Setups an admin made for someone else's computer (decision 25),
        -- at most one waiting for each person. Each works once, for 7 days.
        CREATE TABLE identity_device_setups (
            id BLOB PRIMARY KEY,
            user_id BLOB NOT NULL UNIQUE REFERENCES identity_users (id) ON DELETE CASCADE,
            made_by BLOB REFERENCES identity_users (id) ON DELETE SET NULL,
            -- SHA-256 of the setup's secret. The secret itself is never
            -- stored.
            secret_hash BLOB NOT NULL UNIQUE CHECK (length(secret_hash) = 32),
            -- Whether it carries a link to set a first password.
            welcome INTEGER NOT NULL CHECK (welcome IN (0, 1)),
            -- Its temporary tunnel key, which reaches only signing in,
            -- the welcome page, and approving an app, and its address in
            -- the tunnel's /24.
            tunnel_key BLOB CHECK (tunnel_key IS NULL OR length(tunnel_key) = 32),
            tunnel_host INTEGER CHECK (tunnel_host IS NULL OR tunnel_host BETWEEN 2 AND 254),
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            -- When its app signed in. Its key works a minute longer, so the
            -- answer gets back.
            used_at TEXT
        ) STRICT, WITHOUT ROWID;
    ",
    },
    Migration {
        version: 10,
        name: "Create groups",
        sql: "
        -- Named sets of people, made by admins (decision 35). Everyone is
        -- built in: its members aren't stored, since it's every account
        -- except guests.
        CREATE TABLE identity_groups (
            id BLOB PRIMARY KEY CHECK (length(id) = 16),
            name TEXT NOT NULL,
            everyone INTEGER NOT NULL DEFAULT 0 CHECK (everyone IN (0, 1)),
            created_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;
        CREATE UNIQUE INDEX identity_groups_everyone ON identity_groups (everyone)
            WHERE everyone = 1;

        CREATE TABLE identity_group_members (
            group_id BLOB NOT NULL REFERENCES identity_groups (id) ON DELETE CASCADE,
            user_id BLOB NOT NULL REFERENCES identity_users (id) ON DELETE CASCADE,
            added_at TEXT NOT NULL,
            PRIMARY KEY (group_id, user_id)
        ) STRICT, WITHOUT ROWID;
        CREATE INDEX identity_group_members_user ON identity_group_members (user_id);

        INSERT INTO identity_groups (id, name, everyone, created_at)
            VALUES (randomblob(16), 'Everyone', 1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
    ",
    },
    Migration {
        version: 11,
        name: "Create each person's style and color",
        sql: "
        -- Each person's style and color (decision 36), kept on the account
        -- so every device draws the same. No row means Bubble and Blue.
        -- Stored by name, without a check, so a value from a newer server
        -- reads back as the default instead of failing.
        CREATE TABLE identity_appearance (
            user_id BLOB PRIMARY KEY REFERENCES identity_users (id) ON DELETE CASCADE,
            style TEXT NOT NULL,
            color TEXT NOT NULL,
            changed_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;
    ",
    },
    Migration {
        version: 12,
        name: "Create each person's picture",
        sql: "
        -- Each person's picture (decision 37): a preset the web app draws,
        -- by name, or an uploaded picture already passed through the
        -- sandbox. No row means their initial. The version changes with the
        -- picture, so browsers can cache it for good.
        CREATE TABLE identity_pictures (
            user_id BLOB PRIMARY KEY REFERENCES identity_users (id) ON DELETE CASCADE,
            preset TEXT,
            image BLOB,
            media_type TEXT,
            version TEXT NOT NULL,
            changed_at TEXT NOT NULL,
            CHECK ((preset IS NULL) = (image IS NOT NULL)),
            CHECK ((image IS NULL) = (media_type IS NULL))
        ) STRICT;
    ",
    },
    Migration {
        version: 13,
        name: "Add each person's color vision",
        sql: "
        -- Whether the person sees the color-blind friendly palettes
        -- (decision 38). Stored by name like style and color, so a newer
        -- server's value reads back as the default.
        ALTER TABLE identity_appearance ADD COLUMN vision TEXT NOT NULL DEFAULT 'standard';
    ",
    },
    Migration {
        version: 14,
        name: "Remember who has seen the welcome",
        sql: "
        -- Who has seen the web app's welcome (decision 39), so it shows
        -- once per account rather than once per browser. People who
        -- already had an account when this arrived know their way around,
        -- so they count as welcomed.
        CREATE TABLE identity_welcomed (
            user_id BLOB PRIMARY KEY REFERENCES identity_users (id) ON DELETE CASCADE,
            welcomed_at TEXT NOT NULL
        ) STRICT, WITHOUT ROWID;
        INSERT INTO identity_welcomed (user_id, welcomed_at)
            SELECT id, strftime('%Y-%m-%dT%H:%M:%fZ', 'now') FROM identity_users;
    ",
    },
];

/// Names that can't be usernames. Storage's plain view keeps each user's
/// files in a folder named after them, next to a `shared` folder for shared
/// drives (decision 6).
const RESERVED_USERNAMES: &[&str] = &["shared"];

const MAX_USERNAME_LEN: usize = 32;
const MAX_DISPLAY_NAME_LEN: usize = 100;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "Usernames can be up to {MAX_USERNAME_LEN} characters: lowercase letters and \
         numbers, with single periods, hyphens, or underscores between them."
    )]
    InvalidUsername,

    #[error("That username is already taken. Try a different one.")]
    UsernameTaken,

    #[error("That username is reserved for Accordion's own use. Try a different one.")]
    UsernameReserved,

    #[error("Names can be up to {MAX_DISPLAY_NAME_LEN} characters and can't be blank.")]
    InvalidDisplayName,

    #[error("Passwords need at least {} characters.", password::MIN_LEN)]
    PasswordTooShort,

    #[error("Passwords can be up to {} characters.", password::MAX_LEN)]
    PasswordTooLong,

    #[error("This server already has an owner. Choose a different role.")]
    OwnerExists,

    #[error("That account doesn't exist.")]
    UserNotFound,

    #[error("Choose a picture from the list, or upload a JPEG, PNG, or WebP.")]
    UnknownPicture,

    #[error("Choose admin or standard user for this account.")]
    RoleNotAllowed,

    #[error("The owner's account can't be turned off, deleted, or given another role.")]
    OwnerAccount,

    #[error("This account is turned off. An admin can turn it back on.")]
    TurnedOff,

    #[error("This link has expired or was already used. Ask your admin for a new one.")]
    LinkNotValid,

    #[error(
        "You can add up to {} devices for remote access. Remove one you don't use, then try \
         again.",
        remote_device::MAX_PER_PERSON
    )]
    TooManyRemoteDevices,

    #[error(
        "The server has no room for another remote access device. Ask your admin to remove \
         devices nobody uses."
    )]
    NoRemoteAddressLeft,

    /// Deliberately vague, so sign-in pages don't reveal which usernames exist.
    #[error("The username or password is incorrect.")]
    WrongCredentials,

    /// Sign-ins are paused after too many wrong passwords. See [`limits`].
    #[error(
        "There have been too many wrong passwords. Wait {}, then try again.",
        minutes_in_words(*wait)
    )]
    TooManyTries { wait: Duration },

    #[error(
        "Group names can be up to {} characters and can't be blank.",
        groups::MAX_GROUP_NAME_LEN
    )]
    InvalidGroupName,

    #[error("There's already a group with that name. Try a different one.")]
    GroupNameTaken,

    #[error("That group doesn't exist.")]
    GroupNotFound,

    #[error("Everyone always includes everyone, so it can't be renamed, changed, or deleted.")]
    EveryoneGroup,

    #[error("Guests can't be in groups.")]
    GuestInGroup,

    #[error(transparent)]
    Database(#[from] db::Error),

    #[error(transparent)]
    Hash(#[from] password::HashError),
}

impl From<rusqlite::Error> for Error {
    fn from(err: rusqlite::Error) -> Self {
        Self::Database(err.into())
    }
}

/// A user account.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct User {
    pub id: UserId,
    /// Lowercase ASCII, so it also works as an email address and an IMAP or
    /// WebDAV sign-in name. Users can change it, so refer to users by `id`.
    pub username: String,
    /// The name people see, in any language or script.
    pub display_name: String,
    pub role: Role,
}

/// The details needed to create an account.
pub struct NewUser {
    pub username: String,
    pub display_name: String,
    pub role: Role,
    pub password: String,
}

/// The identity service. Cloning it is cheap.
///
/// Sign-ins and changes to accounts are recorded in the event log as the
/// handle's actor, which is the server unless the handle came from
/// [`Identity::acting_as`].
#[derive(Clone)]
pub struct Identity {
    db: Database,
    ended: broadcast::Sender<SessionId>,
    /// Counts changes to the devices that may use remote access.
    remote_devices_changed: Arc<watch::Sender<u64>>,
    limits: Arc<Mutex<limits::Limits>>,
    /// Set by storage, which keeps what groups are given.
    group_hook: Arc<OnceLock<groups::GroupHook>>,
    actor: Actor,
}

impl Identity {
    /// Starts the identity service, creating or updating its tables first.
    pub async fn new(db: Database) -> Result<Self, Error> {
        db.migrate(OWNER, MIGRATIONS).await?;
        events::migrate(&db).await?;
        // Sign-outs come in bursts of at most a few dozen, such as signing
        // out everywhere, so this is plenty.
        let (ended, _) = broadcast::channel(256);
        Ok(Self {
            db,
            ended,
            remote_devices_changed: Arc::new(watch::Sender::new(0)),
            limits: Arc::default(),
            group_hook: Arc::default(),
            actor: Actor::SERVER,
        })
    }

    /// Has storage told of changes to who's in each group. Only the first
    /// call counts.
    pub(crate) fn set_group_hook(&self, hook: GroupHook) {
        let _ = self.group_hook.set(hook);
    }

    /// A handle that records sign-ins and account changes as `actor`, such
    /// as the person making a request and where it came from.
    pub fn acting_as(&self, actor: Actor) -> Self {
        Self {
            actor,
            ..self.clone()
        }
    }

    /// The handle's actor, or `user` acting for themselves if the handle
    /// has nobody, such as the server.
    fn actor_or(&self, user: UserId) -> Actor {
        Actor {
            user: self.actor.user.or(Some(user)),
            ..self.actor
        }
    }

    /// Whether the server has an owner yet. The setup wizard runs until it
    /// does.
    pub async fn has_owner(&self) -> Result<bool, Error> {
        self.db
            .read(|conn| {
                conn.query_row(
                    "SELECT EXISTS (SELECT 1 FROM identity_users WHERE role = 'owner')",
                    [],
                    |row| row.get(0),
                )
            })
            .await
            .map_err(Error::from)
    }

    pub async fn create_user(&self, new: NewUser) -> Result<User, Error> {
        let user = new_account(&new.username, &new.display_name, new.role)?;
        check_password_rules(&new.password)?;
        let hash = password::hash(new.password).await?;

        let created = user.clone();
        let actor = self.actor;
        self.db
            .write(move |tx| {
                insert_user(tx, &user, Some(&hash))?;
                record(tx, actor, account_created(&user))
            })
            .await?;
        Ok(created)
    }

    pub async fn user(&self, id: UserId) -> Result<Option<User>, Error> {
        self.db
            .read(move |conn| {
                conn.query_row(
                    "SELECT id, username, display_name, role FROM identity_users WHERE id = ?1",
                    [id.as_uuid()],
                    |row| user_from_row(row, 0),
                )
                .optional()
            })
            .await
            .map_err(Error::from)
    }

    /// Finds a user by username, ignoring case and surrounding spaces.
    pub async fn user_by_username(&self, username: &str) -> Result<Option<User>, Error> {
        let Ok(username) = normalize_username(username) else {
            return Ok(None);
        };
        self.db
            .read(move |conn| {
                conn.query_row(
                    "SELECT id, username, display_name, role FROM identity_users WHERE username = ?1",
                    [username],
                    |row| user_from_row(row, 0),
                )
                .optional()
            })
            .await
            .map_err(Error::from)
    }

    /// Checks a username and password, and returns the account if they match.
    ///
    /// Every failure returns [`Error::WrongCredentials`] after the same amount
    /// of work, whether the username exists or not. After too many failures,
    /// it returns [`Error::TooManyTries`] without checking the password.
    pub async fn check_password(
        &self,
        username: &str,
        password: &str,
        from: SignInFrom,
    ) -> Result<User, Error> {
        self.limits()
            .start(username, from, Instant::now())
            .map_err(|wait| Error::TooManyTries { wait })?;
        let user = match self.verify_password(username, password).await {
            Err(Failed::Wrong(Some(id))) => {
                let actor = Actor {
                    user: None,
                    address: Some(from.address),
                    ..self.actor
                };
                self.db
                    .write(move |tx| {
                        record(
                            tx,
                            actor,
                            NewEvent::new(Action::SignInFailed)
                                .other(id)
                                .details(serde_json::json!({ "address": from.address })),
                        )
                    })
                    .await?;
                return Err(Error::WrongCredentials);
            }
            Err(Failed::Wrong(None)) => return Err(Error::WrongCredentials),
            Err(Failed::Other(err)) => return Err(err),
            Ok(user) => user,
        };
        self.limits().succeeded(username, from);
        Ok(user)
    }

    fn limits(&self) -> MutexGuard<'_, limits::Limits> {
        self.limits
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    async fn verify_password(&self, username: &str, password: &str) -> Result<User, Failed> {
        let found: Result<_, rusqlite::Error> = match normalize_username(username) {
            Ok(username) => {
                self.db
                    .read(move |conn| {
                        conn.query_row(
                            "SELECT id, username, display_name, role, password_hash,
                                    turned_off_at IS NOT NULL
                             FROM identity_users WHERE username = ?1",
                            [username],
                            |row| {
                                Ok((
                                    user_from_row(row, 0)?,
                                    row.get::<_, Option<String>>(4)?,
                                    row.get::<_, bool>(5)?,
                                ))
                            },
                        )
                        .optional()
                    })
                    .await
            }
            Err(_) => Ok(None),
        };
        let found = found.map_err(|err| Failed::Other(err.into()))?;
        let (user, hash, turned_off) = match found {
            Some((user, hash, turned_off)) => (Some(user), hash, turned_off),
            None => (None, None, false),
        };
        // Overlong input can't match a stored hash. Hashing it anyway keeps
        // the timing the same as any other wrong password.
        let password = password.chars().take(password::MAX_LEN + 1).collect();
        let matched = password::verify(password, hash).await;
        match user {
            // Only someone with the right password learns the account is off.
            Some(_) if matched && turned_off => Err(Failed::Other(Error::TurnedOff)),
            Some(user) if matched => Ok(user),
            user => Err(Failed::Wrong(user.map(|user| user.id))),
        }
    }

    /// Sets a user's password and signs out their other sessions, in case
    /// someone else knew the old password.
    ///
    /// When users change their own password, pass the session they're using
    /// as `keep`. When an admin resets it, pass `None` to sign out everywhere.
    pub async fn set_password(
        &self,
        id: UserId,
        password: String,
        keep: Option<SessionId>,
    ) -> Result<(), Error> {
        check_password_rules(&password)?;
        let hash = password::hash(password).await?;
        let actor = self.actor;
        let ended = self
            .db
            .write(move |tx| {
                let changed = tx.execute(
                    "UPDATE identity_users SET password_hash = ?2 WHERE id = ?1",
                    (id.as_uuid(), hash),
                )?;
                if changed == 0 {
                    return Err(Error::UserNotFound);
                }
                record(tx, actor, NewEvent::new(Action::PasswordChanged).other(id))?;
                // A nil UUID matches no session, so `None` keeps none.
                let keep = keep.map_or(uuid::Uuid::nil(), |keep| keep.as_uuid());
                Ok(session::delete_sessions(
                    tx,
                    "user_id = ?1 AND id != ?2",
                    (id.as_uuid(), keep),
                )?)
            })
            .await?;
        self.announce_ended(&ended);
        Ok(())
    }
}

/// Why a password check failed.
enum Failed {
    /// The username or password was wrong, with the account if there's one
    /// by that username.
    Wrong(Option<UserId>),
    Other(Error),
}

impl From<rusqlite::Error> for Failed {
    fn from(err: rusqlite::Error) -> Self {
        Self::Other(err.into())
    }
}

pub(super) fn record(conn: &Connection, actor: Actor, event: NewEvent) -> Result<(), Error> {
    Ok(events::record(conn, actor, &event)?)
}

pub(super) fn account_created(user: &User) -> NewEvent {
    NewEvent::new(Action::AccountCreated)
        .other(user.id)
        .details(serde_json::json!({ "role": user.role.as_str() }))
}

/// Checks the details of a new account, before it has a password.
fn new_account(username: &str, display_name: &str, role: Role) -> Result<User, Error> {
    let username = normalize_username(username)?;
    if RESERVED_USERNAMES.contains(&username.as_str()) {
        return Err(Error::UsernameReserved);
    }
    Ok(User {
        id: UserId::generate(),
        username,
        display_name: validate_display_name(display_name)?,
        role,
    })
}

/// Adds an account checked by [`new_account`]. `hash` is `None` for an
/// account whose owner sets the password from a link.
fn insert_user(tx: &Transaction<'_>, user: &User, hash: Option<&str>) -> Result<(), Error> {
    if user.role == Role::Owner && exists(tx, "role = 'owner'", ())? {
        return Err(Error::OwnerExists);
    }
    if exists(tx, "username = ?1", [&user.username])? {
        return Err(Error::UsernameTaken);
    }
    tx.execute(
        "INSERT INTO identity_users (id, username, display_name, role, password_hash)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        (
            user.id.as_uuid(),
            &user.username,
            &user.display_name,
            user.role.as_str(),
            hash,
        ),
    )?;
    Ok(())
}

fn exists(
    conn: &Connection,
    condition: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<bool> {
    conn.query_row(
        &format!("SELECT EXISTS (SELECT 1 FROM identity_users WHERE {condition})"),
        params,
        |row| row.get(0),
    )
}

/// Reads a user from four columns, starting at `first`: id, username,
/// display name, and role.
fn user_from_row(row: &Row<'_>, first: usize) -> rusqlite::Result<User> {
    let role: String = row.get(first + 3)?;
    Ok(User {
        id: UserId::from_uuid(row.get(first)?),
        username: row.get(first + 1)?,
        display_name: row.get(first + 2)?,
        role: role.parse().map_err(|err| {
            rusqlite::Error::FromSqlConversionFailure(
                first + 3,
                rusqlite::types::Type::Text,
                Box::new(err),
            )
        })?,
    })
}

/// Usernames are lowercase ASCII letters and digits, with single periods,
/// hyphens, or underscores between them. That keeps every username valid as
/// the local part of an email address, and as a sign-in name in IMAP and
/// WebDAV clients, which handle other characters inconsistently.
fn normalize_username(input: &str) -> Result<String, Error> {
    let username = input.trim().to_ascii_lowercase();
    let bytes = username.as_bytes();
    let valid = !bytes.is_empty()
        && bytes.len() <= MAX_USERNAME_LEN
        && bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-' | b'_')
        })
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && !bytes
            .windows(2)
            .any(|pair| !pair[0].is_ascii_alphanumeric() && !pair[1].is_ascii_alphanumeric());
    if valid {
        Ok(username)
    } else {
        Err(Error::InvalidUsername)
    }
}

fn validate_display_name(input: &str) -> Result<String, Error> {
    let name = input.trim();
    let len = name.chars().count();
    if len == 0 || len > MAX_DISPLAY_NAME_LEN || name.chars().any(char::is_control) {
        return Err(Error::InvalidDisplayName);
    }
    Ok(name.to_owned())
}

/// "a minute", "two minutes", or "15 minutes", rounding up.
fn minutes_in_words(wait: Duration) -> String {
    const WORDS: [&str; 10] = [
        "zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine",
    ];
    let minutes = wait.as_secs().div_ceil(60).max(1);
    match minutes {
        1 => "a minute".to_owned(),
        2..=9 => format!("{} minutes", WORDS[minutes as usize]),
        _ => format!("{minutes} minutes"),
    }
}

/// Counts characters, not bytes, so a password in any script gets the same
/// limits.
fn check_password_rules(password: &str) -> Result<(), Error> {
    let len = password.chars().count();
    if len < password::MIN_LEN {
        Err(Error::PasswordTooShort)
    } else if len > password::MAX_LEN {
        Err(Error::PasswordTooLong)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOME: SignInFrom = SignInFrom {
        address: std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        home_network: true,
    };

    async fn start() -> (tempfile::TempDir, Identity) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        (dir, Identity::new(db).await.unwrap())
    }

    fn new_user(username: &str, role: Role) -> NewUser {
        NewUser {
            username: username.into(),
            display_name: "Alex Kim".into(),
            role,
            password: "correct horse".into(),
        }
    }

    #[test]
    fn username_rules() {
        assert_eq!(normalize_username("  Alex.Kim ").unwrap(), "alex.kim");
        for ok in ["a", "al", "alex-kim", "alex_kim2", "2alex", &"a".repeat(32)] {
            assert!(normalize_username(ok).is_ok(), "{ok:?} should be valid");
        }
        for bad in [
            "",
            " ",
            ".alex",
            "alex.",
            "alex..kim",
            "alex.-kim",
            "alex kim",
            "álex",
            "alex@home",
            &"a".repeat(33),
        ] {
            assert!(
                normalize_username(bad).is_err(),
                "{bad:?} should be invalid"
            );
        }
    }

    #[test]
    fn display_name_rules() {
        assert_eq!(
            validate_display_name("  Zoë Müller ").unwrap(),
            "Zoë Müller"
        );
        assert!(validate_display_name("   ").is_err());
        assert!(validate_display_name("Alex\nKim").is_err());
        assert!(validate_display_name(&"é".repeat(101)).is_err());
    }

    #[test]
    fn password_rules_count_characters() {
        assert!(matches!(
            check_password_rules("seven77"),
            Err(Error::PasswordTooShort)
        ));
        assert!(check_password_rules("ééééééé").is_err());
        assert!(check_password_rules("éééééééé").is_ok());
        assert!(matches!(
            check_password_rules(&"é".repeat(257)),
            Err(Error::PasswordTooLong)
        ));
    }

    #[tokio::test]
    async fn creates_and_finds_users() {
        let (_dir, identity) = start().await;
        assert!(!identity.has_owner().await.unwrap());

        let owner = identity
            .create_user(new_user("Alex", Role::Owner))
            .await
            .unwrap();
        assert_eq!(owner.username, "alex");
        assert!(identity.has_owner().await.unwrap());

        assert_eq!(identity.user(owner.id).await.unwrap(), Some(owner.clone()));
        assert_eq!(
            identity.user_by_username(" ALEX ").await.unwrap(),
            Some(owner)
        );
        assert_eq!(identity.user_by_username("sam").await.unwrap(), None);
        assert_eq!(identity.user(UserId::generate()).await.unwrap(), None);
    }

    #[tokio::test]
    async fn allows_only_one_owner() {
        let (_dir, identity) = start().await;
        identity
            .create_user(new_user("alex", Role::Owner))
            .await
            .unwrap();
        let err = identity
            .create_user(new_user("sam", Role::Owner))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::OwnerExists));
        identity
            .create_user(new_user("sam", Role::Admin))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn usernames_are_unique_ignoring_case() {
        let (_dir, identity) = start().await;
        identity
            .create_user(new_user("alex", Role::User))
            .await
            .unwrap();
        let err = identity
            .create_user(new_user("ALEX", Role::User))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::UsernameTaken));
    }

    #[tokio::test]
    async fn reserves_names_that_storage_uses() {
        let (_dir, identity) = start().await;
        let err = identity
            .create_user(new_user("Shared", Role::User))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::UsernameReserved));
    }

    #[tokio::test]
    async fn checks_passwords() {
        let (_dir, identity) = start().await;
        let alex = identity
            .create_user(new_user("alex", Role::User))
            .await
            .unwrap();

        assert_eq!(
            identity
                .check_password("Alex", "correct horse", HOME)
                .await
                .unwrap(),
            alex
        );
        for (username, password) in [
            ("alex", "wrong horse"),
            ("sam", "correct horse"),
            ("not a username", "correct horse"),
            ("alex", &"x".repeat(10_000)),
        ] {
            let err = identity
                .check_password(username, password, HOME)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::WrongCredentials), "{username:?}");
        }
    }

    #[tokio::test]
    async fn changes_passwords() {
        let (_dir, identity) = start().await;
        let alex = identity
            .create_user(new_user("alex", Role::User))
            .await
            .unwrap();
        identity
            .set_password(alex.id, "battery staple".into(), None)
            .await
            .unwrap();

        assert!(
            identity
                .check_password("alex", "correct horse", HOME)
                .await
                .is_err()
        );
        assert!(
            identity
                .check_password("alex", "battery staple", HOME)
                .await
                .is_ok()
        );

        let err = identity
            .set_password(UserId::generate(), "battery staple".into(), None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::UserNotFound));
    }

    #[tokio::test]
    async fn keeps_users_across_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("accordion.db");
        let identity = Identity::new(Database::open(&path).unwrap()).await.unwrap();
        let alex = identity
            .create_user(new_user("alex", Role::Owner))
            .await
            .unwrap();
        drop(identity);

        let identity = Identity::new(Database::open(&path).unwrap()).await.unwrap();
        assert_eq!(identity.user(alex.id).await.unwrap(), Some(alex));
    }

    #[tokio::test]
    async fn pauses_sign_ins_after_too_many_wrong_passwords() {
        let (_dir, identity) = start().await;
        identity
            .create_user(new_user("alex", Role::User))
            .await
            .unwrap();
        let stranger = SignInFrom {
            address: "203.0.113.5".parse().unwrap(),
            home_network: false,
        };
        for _ in 0..limits::ADDRESS_LIMIT {
            let err = identity
                .check_password("alex", "wrong horse", stranger)
                .await
                .unwrap_err();
            assert!(matches!(err, Error::WrongCredentials));
        }
        // Even the right password waits, or guessing could carry on.
        let err = identity
            .check_password("alex", "correct horse", stranger)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::TooManyTries { .. }));
        assert_eq!(
            err.to_string(),
            "There have been too many wrong passwords. Wait 15 minutes, then try again."
        );

        // The home network has its own count.
        assert!(
            identity
                .check_password("alex", "correct horse", HOME)
                .await
                .is_ok()
        );
    }

    #[test]
    fn says_how_long_to_wait() {
        for (secs, words) in [
            (1, "a minute"),
            (60, "a minute"),
            (61, "two minutes"),
            (9 * 60, "nine minutes"),
            (15 * 60, "15 minutes"),
        ] {
            assert_eq!(minutes_in_words(Duration::from_secs(secs)), words);
        }
    }
}
