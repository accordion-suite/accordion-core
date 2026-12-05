//! Each person's picture (decision 37 in the `accordion` repo's
//! `docs/decisions`): one of the presets the web app draws, or a picture
//! they uploaded. Whoever stores an uploaded one has already passed it
//! through the sandbox, so what's here is safe to show anyone signed in.

use accordion_types::UserId;
use rusqlite::OptionalExtension;
use sha2::{Digest, Sha256};

use super::members::current_user;
use super::{Error, Identity, record};
use crate::events::{Action, NewEvent};

/// The presets' names, as the web app knows them.
pub const PRESETS: [&str; 12] = [
    "fox",
    "owl",
    "cat",
    "panda",
    "mountains",
    "wave",
    "sunset",
    "planet",
    "rings",
    "shapes",
    "stripes",
    "triangles",
];

/// The most an uploaded picture may take once it's been shrunk. Shrunk to
/// 256 pixels, a photo takes a few tens of kilobytes.
pub const MAX_PICTURE_BYTES: usize = 512 * 1024;

/// A person's picture, as everyone's list shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Picture {
    /// A preset, by name. A name from a newer server is passed on as it is,
    /// and the web app shows the initial for one it doesn't know.
    Preset(String),
    /// An uploaded picture. The version changes with the picture, so its
    /// address can be cached for good.
    Uploaded { version: String },
}

/// What a person chose.
#[derive(Clone, Debug)]
pub enum NewPicture {
    Preset(String),
    /// A picture already checked and shrunk, as `image/png` or
    /// `image/jpeg`.
    Uploaded {
        bytes: Vec<u8>,
        media_type: &'static str,
    },
}

/// An uploaded picture's bytes.
#[derive(Clone, Debug)]
pub struct PictureFile {
    pub bytes: Vec<u8>,
    pub media_type: String,
    pub version: String,
}

fn picture_from(preset: Option<String>, version: String) -> Picture {
    match preset {
        Some(name) => Picture::Preset(name),
        None => Picture::Uploaded { version },
    }
}

impl Identity {
    /// The person's picture, if they have one.
    pub async fn picture(&self, user: UserId) -> Result<Option<Picture>, Error> {
        self.db
            .read(move |conn| {
                conn.query_row(
                    "SELECT preset, version FROM identity_pictures WHERE user_id = ?1",
                    [user.as_uuid()],
                    |row| Ok(picture_from(row.get(0)?, row.get(1)?)),
                )
                .optional()
            })
            .await
            .map_err(Error::from)
    }

    /// Everyone's pictures. People without one are left out.
    pub async fn pictures(&self) -> Result<Vec<(UserId, Picture)>, Error> {
        self.db
            .read(|conn| {
                let mut statement =
                    conn.prepare("SELECT user_id, preset, version FROM identity_pictures")?;
                statement
                    .query_map([], |row| {
                        Ok((
                            UserId::from_uuid(row.get(0)?),
                            picture_from(row.get(1)?, row.get(2)?),
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()
            })
            .await
            .map_err(Error::from)
    }

    /// The person's uploaded picture, if their picture is one.
    pub async fn picture_file(&self, user: UserId) -> Result<Option<PictureFile>, Error> {
        self.db
            .read(move |conn| {
                conn.query_row(
                    "SELECT image, media_type, version FROM identity_pictures
                     WHERE user_id = ?1 AND image IS NOT NULL",
                    [user.as_uuid()],
                    |row| {
                        Ok(PictureFile {
                            bytes: row.get(0)?,
                            media_type: row.get(1)?,
                            version: row.get(2)?,
                        })
                    },
                )
                .optional()
            })
            .await
            .map_err(Error::from)
    }

    /// Gives the person a picture, in place of any they had. A person's
    /// own choice isn't logged, like their style and color; an admin's
    /// change to someone else's is.
    pub async fn set_picture(&self, user: UserId, picture: NewPicture) -> Result<Picture, Error> {
        let (preset, image, media_type, version) = match picture {
            NewPicture::Preset(name) => {
                if !PRESETS.contains(&name.as_str()) {
                    return Err(Error::UnknownPicture);
                }
                (Some(name.clone()), None, None, name)
            }
            NewPicture::Uploaded { bytes, media_type } => {
                if bytes.is_empty() || bytes.len() > MAX_PICTURE_BYTES {
                    return Err(Error::UnknownPicture);
                }
                let hash = Sha256::digest(&bytes);
                let version = hash[..8].iter().map(|b| format!("{b:02x}")).collect();
                (None, Some(bytes), Some(media_type), version)
            }
        };
        let actor = self.actor;
        let picture = picture_from(preset.clone(), version.clone());
        self.db
            .write(move |tx| {
                current_user(tx, user)?;
                tx.execute(
                    "INSERT INTO identity_pictures
                         (user_id, preset, image, media_type, version, changed_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                     ON CONFLICT (user_id) DO UPDATE
                     SET preset = excluded.preset, image = excluded.image,
                         media_type = excluded.media_type, version = excluded.version,
                         changed_at = excluded.changed_at",
                    (user.as_uuid(), &preset, &image, media_type, &version),
                )?;
                if actor.user.is_some_and(|by| by != user) {
                    record(tx, actor, picture_changed(user, "picture"))?;
                }
                Ok::<(), Error>(())
            })
            .await?;
        Ok(picture)
    }

    /// Takes the person's picture away, so their initial shows again.
    /// Answers whether they had one.
    pub async fn remove_picture(&self, user: UserId) -> Result<bool, Error> {
        let actor = self.actor;
        self.db
            .write(move |tx| {
                current_user(tx, user)?;
                let removed = tx.execute(
                    "DELETE FROM identity_pictures WHERE user_id = ?1",
                    [user.as_uuid()],
                )? > 0;
                if removed && actor.user.is_some_and(|by| by != user) {
                    record(tx, actor, picture_changed(user, "picture_removed"))?;
                }
                Ok(removed)
            })
            .await
    }
}

fn picture_changed(user: UserId, change: &str) -> NewEvent {
    NewEvent::new(Action::AccountChanged)
        .other(user)
        .details(serde_json::json!({ "change": change }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::events::{Actor, Events, Via};
    use crate::identity::NewUser;
    use accordion_types::Role;

    async fn start() -> (tempfile::TempDir, Identity, UserId, UserId) {
        let (dir, identity, _, alex, sam) = start_with_events().await;
        (dir, identity, alex, sam)
    }

    async fn start_with_events() -> (tempfile::TempDir, Identity, Events, UserId, UserId) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db.clone()).await.unwrap();
        let events = Events::open(db).await.unwrap();
        let mut ids = Vec::new();
        for (username, role) in [("alex", Role::Owner), ("sam", Role::User)] {
            let user = identity
                .create_user(NewUser {
                    username: username.into(),
                    display_name: username.into(),
                    role,
                    password: "correct horse".into(),
                })
                .await
                .unwrap();
            ids.push(user.id);
        }
        (dir, identity, events, ids[0], ids[1])
    }

    #[tokio::test]
    async fn a_preset_or_an_upload_and_back_to_none() {
        let (_dir, identity, alex, sam) = start().await;
        assert_eq!(identity.picture(alex).await.unwrap(), None);
        let fox = identity
            .set_picture(alex, NewPicture::Preset("fox".into()))
            .await
            .unwrap();
        assert_eq!(fox, Picture::Preset("fox".into()));
        assert!(identity.picture_file(alex).await.unwrap().is_none());

        let uploaded = identity
            .set_picture(
                sam,
                NewPicture::Uploaded {
                    bytes: b"\x89PNG picture".to_vec(),
                    media_type: "image/png",
                },
            )
            .await
            .unwrap();
        let Picture::Uploaded { version } = &uploaded else {
            panic!("{uploaded:?}");
        };
        let file = identity.picture_file(sam).await.unwrap().unwrap();
        assert_eq!(file.bytes, b"\x89PNG picture");
        assert_eq!(file.media_type, "image/png");
        assert_eq!(&file.version, version);

        let mut all = identity.pictures().await.unwrap();
        all.sort_by_key(|(id, _)| *id != alex);
        assert_eq!(all, vec![(alex, fox), (sam, uploaded)]);

        // A preset in place of the upload drops the bytes.
        identity
            .set_picture(sam, NewPicture::Preset("owl".into()))
            .await
            .unwrap();
        assert!(identity.picture_file(sam).await.unwrap().is_none());

        assert!(identity.remove_picture(alex).await.unwrap());
        assert!(!identity.remove_picture(alex).await.unwrap());
        assert_eq!(identity.picture(alex).await.unwrap(), None);
    }

    #[tokio::test]
    async fn the_version_follows_the_picture() {
        let (_dir, identity, alex, _sam) = start().await;
        let upload = |bytes: &[u8]| NewPicture::Uploaded {
            bytes: bytes.to_vec(),
            media_type: "image/jpeg",
        };
        let one = identity.set_picture(alex, upload(b"one")).await.unwrap();
        let again = identity.set_picture(alex, upload(b"one")).await.unwrap();
        let two = identity.set_picture(alex, upload(b"two")).await.unwrap();
        assert_eq!(one, again);
        assert_ne!(one, two);
    }

    #[tokio::test]
    async fn only_known_presets_and_small_pictures() {
        let (_dir, identity, alex, _sam) = start().await;
        for name in ["", "Fox", "dragon", "../fox"] {
            assert!(matches!(
                identity
                    .set_picture(alex, NewPicture::Preset(name.into()))
                    .await,
                Err(Error::UnknownPicture)
            ));
        }
        for bytes in [Vec::new(), vec![0; MAX_PICTURE_BYTES + 1]] {
            assert!(matches!(
                identity
                    .set_picture(
                        alex,
                        NewPicture::Uploaded {
                            bytes,
                            media_type: "image/png"
                        }
                    )
                    .await,
                Err(Error::UnknownPicture)
            ));
        }
        assert!(matches!(
            identity
                .set_picture(UserId::generate(), NewPicture::Preset("fox".into()))
                .await,
            Err(Error::UserNotFound)
        ));
        assert_eq!(identity.picture(alex).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_admins_change_is_logged_and_your_own_isnt() {
        let (_dir, identity, events, alex, sam) = start_with_events().await;
        let fox = || NewPicture::Preset("fox".into());
        identity
            .acting_as(Actor::person(sam, Via::Web))
            .set_picture(sam, fox())
            .await
            .unwrap();
        identity
            .acting_as(Actor::person(sam, Via::Web))
            .remove_picture(sam)
            .await
            .unwrap();
        identity
            .acting_as(Actor::person(alex, Via::Web))
            .set_picture(sam, fox())
            .await
            .unwrap();
        identity
            .acting_as(Actor::person(alex, Via::Web))
            .remove_picture(sam)
            .await
            .unwrap();
        let changes: Vec<_> = events
            .admin_log(None, 50)
            .await
            .unwrap()
            .into_iter()
            .filter(|event| event.action == Action::AccountChanged)
            .map(|event| (event.actor, event.other, event.details["change"].clone()))
            .collect();
        assert_eq!(
            changes,
            vec![
                (Some(alex), Some(sam), "picture_removed".into()),
                (Some(alex), Some(sam), "picture".into()),
            ]
        );
    }

    #[test]
    fn presets_are_plain_names() {
        for name in PRESETS {
            assert!(name.chars().all(|c| c.is_ascii_lowercase()), "{name}");
        }
    }
}
