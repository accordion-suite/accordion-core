//! Whether each person has seen the web app's welcome (decision 39 in the
//! `accordion` repo's `docs/decisions`). It's kept on the account, so the
//! welcome shows once, not again on each new browser.

use accordion_types::UserId;
use rusqlite::OptionalExtension;

use super::members::current_user;
use super::{Error, Identity};

impl Identity {
    /// Whether the person has seen the welcome, or skipped it.
    pub async fn welcomed(&self, user: UserId) -> Result<bool, Error> {
        let seen = self
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT 1 FROM identity_welcomed WHERE user_id = ?1",
                    [user.as_uuid()],
                    |_| Ok(()),
                )
                .optional()
            })
            .await?;
        Ok(seen.is_some())
    }

    /// Remembers that the person has seen the welcome. Seeing it again,
    /// from the account menu, keeps the first time.
    pub async fn set_welcomed(&self, user: UserId) -> Result<(), Error> {
        self.db
            .write(move |tx| {
                current_user(tx, user)?;
                tx.execute(
                    "INSERT INTO identity_welcomed (user_id, welcomed_at)
                     VALUES (?1, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                     ON CONFLICT (user_id) DO NOTHING",
                    [user.as_uuid()],
                )?;
                Ok(())
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::identity::NewUser;
    use accordion_types::Role;

    fn person(username: &str, role: Role) -> NewUser {
        NewUser {
            username: username.into(),
            display_name: username.into(),
            role,
            password: "correct horse".into(),
        }
    }

    #[tokio::test]
    async fn a_new_person_is_welcomed_once() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db).await.unwrap();
        let alex = identity
            .create_user(person("alex", Role::Owner))
            .await
            .unwrap()
            .id;
        assert!(!identity.welcomed(alex).await.unwrap());
        identity.set_welcomed(alex).await.unwrap();
        assert!(identity.welcomed(alex).await.unwrap());
        // Again, as after opening it from the account menu.
        identity.set_welcomed(alex).await.unwrap();
        assert!(identity.welcomed(alex).await.unwrap());
    }

    #[tokio::test]
    async fn people_from_before_count_as_welcomed() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        // The tables as they were before the welcome, with one account.
        db.migrate(super::super::OWNER, &super::super::MIGRATIONS[..13])
            .await
            .unwrap();
        let before = UserId::generate();
        db.write(move |tx| {
            tx.execute(
                "INSERT INTO identity_users (id, username, display_name, role)
                 VALUES (?1, 'gil', 'Gil', 'user')",
                [before.as_uuid()],
            )
        })
        .await
        .unwrap();
        let identity = Identity::new(db).await.unwrap();
        assert!(identity.welcomed(before).await.unwrap());
        let after = identity
            .create_user(person("alex", Role::Owner))
            .await
            .unwrap()
            .id;
        assert!(!identity.welcomed(after).await.unwrap());
    }

    #[tokio::test]
    async fn only_for_someone_who_exists() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db).await.unwrap();
        assert!(matches!(
            identity.set_welcomed(UserId::generate()).await,
            Err(Error::UserNotFound)
        ));
    }
}
