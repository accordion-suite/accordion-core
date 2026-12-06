//! Each person's style and color (decision 36 in the `accordion` repo's
//! `docs/decisions`) and color vision (decision 38), kept on the account so
//! every device draws the same.
//! Light or dark stays with each device, so it isn't here.

use accordion_types::UserId;
use rusqlite::OptionalExtension;

use super::members::current_user;
use super::{Error, Identity};

/// The app's shapes and grays.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Style {
    /// Pills, large rounded panels, tinted grays, roomy rows.
    #[default]
    Bubble,
    /// Small corners, neutral grays, borders, denser rows.
    Slate,
}

impl Style {
    pub const ALL: [Style; 2] = [Style::Bubble, Style::Slate];

    pub fn as_str(self) -> &'static str {
        match self {
            Style::Bubble => "bubble",
            Style::Slate => "slate",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|style| style.as_str() == name)
    }
}

/// The accent color, one of the presets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Color {
    #[default]
    Blue,
    Purple,
    Teal,
    Green,
    Orange,
    Red,
    Pink,
    Graphite,
}

impl Color {
    pub const ALL: [Color; 8] = [
        Color::Blue,
        Color::Purple,
        Color::Teal,
        Color::Green,
        Color::Orange,
        Color::Red,
        Color::Pink,
        Color::Graphite,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Color::Blue => "blue",
            Color::Purple => "purple",
            Color::Teal => "teal",
            Color::Green => "green",
            Color::Orange => "orange",
            Color::Red => "red",
            Color::Pink => "pink",
            Color::Graphite => "graphite",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|color| color.as_str() == name)
    }
}

/// Which palettes the app draws its own colors from: status, file types,
/// folder and note colors, code, and people's carets.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Vision {
    #[default]
    Standard,
    /// Colors that stay apart with color blindness, plus patterns.
    Friendly,
}

impl Vision {
    pub const ALL: [Vision; 2] = [Vision::Standard, Vision::Friendly];

    pub fn as_str(self) -> &'static str {
        match self {
            Vision::Standard => "standard",
            Vision::Friendly => "friendly",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|vision| vision.as_str() == name)
    }
}

/// A person's style, color, and color vision.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Appearance {
    pub style: Style,
    pub color: Color,
    pub vision: Vision,
}

impl Identity {
    /// The person's style, color, and color vision. Someone who never chose
    /// gets the defaults, and so does a value a newer server stored that
    /// this one doesn't know.
    pub async fn appearance(&self, user: UserId) -> Result<Appearance, Error> {
        let row: Option<(String, String, String)> = self
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT style, color, vision FROM identity_appearance WHERE user_id = ?1",
                    [user.as_uuid()],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
            })
            .await?;
        Ok(
            row.map_or_else(Appearance::default, |(style, color, vision)| Appearance {
                style: Style::parse(&style).unwrap_or_default(),
                color: Color::parse(&color).unwrap_or_default(),
                vision: Vision::parse(&vision).unwrap_or_default(),
            }),
        )
    }

    /// Keeps the person's style, color, and color vision. It's their own choice, like a
    /// browser setting, so the admin log doesn't record it.
    pub async fn set_appearance(&self, user: UserId, appearance: Appearance) -> Result<(), Error> {
        self.db
            .write(move |tx| {
                current_user(tx, user)?;
                tx.execute(
                    "INSERT INTO identity_appearance (user_id, style, color, vision, changed_at)
                     VALUES (?1, ?2, ?3, ?4, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
                     ON CONFLICT (user_id) DO UPDATE
                     SET style = excluded.style, color = excluded.color,
                         vision = excluded.vision, changed_at = excluded.changed_at",
                    (
                        user.as_uuid(),
                        appearance.style.as_str(),
                        appearance.color.as_str(),
                        appearance.vision.as_str(),
                    ),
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

    async fn start() -> (tempfile::TempDir, Identity, UserId) {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(&dir.path().join("accordion.db")).unwrap();
        let identity = Identity::new(db).await.unwrap();
        let user = identity
            .create_user(NewUser {
                username: "alex".into(),
                display_name: "Alex Kim".into(),
                role: Role::Owner,
                password: "correct horse".into(),
            })
            .await
            .unwrap();
        (dir, identity, user.id)
    }

    #[tokio::test]
    async fn starts_as_bubble_and_blue_and_keeps_a_choice() {
        let (_dir, identity, alex) = start().await;
        assert_eq!(
            identity.appearance(alex).await.unwrap(),
            Appearance::default()
        );
        let chosen = Appearance {
            style: Style::Slate,
            color: Color::Purple,
            vision: Vision::Friendly,
        };
        identity.set_appearance(alex, chosen).await.unwrap();
        assert_eq!(identity.appearance(alex).await.unwrap(), chosen);
        let again = Appearance {
            style: Style::Bubble,
            color: Color::Graphite,
            vision: Vision::Standard,
        };
        identity.set_appearance(alex, again).await.unwrap();
        assert_eq!(identity.appearance(alex).await.unwrap(), again);
    }

    #[tokio::test]
    async fn an_unknown_value_falls_back() {
        let (_dir, identity, alex) = start().await;
        identity
            .db
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO identity_appearance (user_id, style, color, vision, changed_at)
                     VALUES (?1, 'paper', 'teal', 'sepia', '2026-12-05T00:00:00Z')",
                    [alex.as_uuid()],
                )
            })
            .await
            .unwrap();
        let appearance = identity.appearance(alex).await.unwrap();
        assert_eq!(appearance.style, Style::Bubble);
        assert_eq!(appearance.color, Color::Teal);
        assert_eq!(appearance.vision, Vision::Standard);
    }

    #[tokio::test]
    async fn only_for_someone_who_exists() {
        let (_dir, identity, _alex) = start().await;
        let nobody = UserId::generate();
        assert!(matches!(
            identity.set_appearance(nobody, Appearance::default()).await,
            Err(Error::UserNotFound)
        ));
    }

    #[test]
    fn names_read_back() {
        for style in Style::ALL {
            assert_eq!(Style::parse(style.as_str()), Some(style));
        }
        for color in Color::ALL {
            assert_eq!(Color::parse(color.as_str()), Some(color));
        }
        for vision in Vision::ALL {
            assert_eq!(Vision::parse(vision.as_str()), Some(vision));
        }
        assert_eq!(Color::parse("Blue"), None);
    }
}
