//! What every Accordion module needs to plug into the server: the
//! [`Module`] trait, core's services, sign-in checks, and error responses.
//! Decision 7 in the `accordion` repo's `docs/decisions` explains the
//! design.
//!
//! It's a crate of its own so that `accordion-core` has no web code, and a
//! command-line tool or a sandboxed worker can use core without it.

pub mod auth;
pub mod coedit;
mod error;
pub mod internet;

pub use auth::{Authenticated, DavUser};
pub use error::{ApiError, PASSWORD_NEEDED};
pub use internet::Internet;

use std::error::Error as StdError;
use std::pin::Pin;
use std::sync::Arc;

use accordion_core::coedit::CoEditing;
use accordion_core::db::Database;
use accordion_core::events::Events;
use accordion_core::identity::Identity;
use accordion_core::live::Live;
use accordion_core::packs::Packs;
use accordion_core::storage::Storage;
use accordion_core::takeout::{Imports, Product};
use accordion_core::texts::Texts;
use accordion_core::thumbnails::Thumbnails;
use accordion_core::transcripts::Transcripts;
use axum::Router;
use tokio::sync::watch;

pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// Why a module couldn't start, for the server log.
pub type StartError = Box<dyn StdError + Send + Sync>;

/// A module, such as Drive or Notes.
///
/// The server keeps a list of every module and starts only the ones that are
/// on. A module that's off is never started, so it runs nothing and answers
/// no requests.
pub trait Module: Send + Sync + 'static {
    /// Lowercase letters, such as `drive`. The ID names the module's URLs and
    /// its migrations, so it never changes.
    fn id(&self) -> &'static str;

    /// The name the **Modules** page shows, such as "Drive".
    fn name(&self) -> &'static str;

    /// The IDs of modules that must be on for this one to work. Docs and
    /// Notes require Drive, because their files live there.
    fn requires(&self) -> &'static [&'static str] {
        &[]
    }

    /// Whether the module is on until an admin says otherwise. One that isn't
    /// ready for everyone starts off, so an update doesn't add it.
    fn starts_on(&self) -> bool {
        true
    }

    /// How much space the module's data takes, for the **Modules** page, or
    /// `None` if it keeps none of its own or can't tell. The server asks
    /// while the module is off too, since turning it off keeps its data.
    fn data_size(&self, services: &Services) -> BoxFuture<Option<u64>> {
        let _ = services;
        Box::pin(async { None })
    }

    /// The Google Takeout products the module converts, such as Keep for
    /// Notes (decision 34). They find the product's items in the sandbox,
    /// where the server runs them whether the module is on or not, so they
    /// use nothing of the module's. A module that has any adds an
    /// [`accordion_core::takeout::Importer`] for each when it starts, to
    /// store their items.
    fn takeout_products(&self) -> &'static [&'static dyn Product] {
        &[]
    }

    /// Starts the module: runs its migrations, then returns its routes and
    /// its background work. The server calls it again each time the module
    /// is turned back on.
    fn start(
        &self,
        services: Services,
        stopping: Stopping,
    ) -> BoxFuture<Result<Started, StartError>>;
}

/// Core's services. Modules use them only through their public APIs.
#[derive(Clone)]
pub struct Services {
    /// For the module's own tables. Migrate them with the module's ID as the
    /// owner, and start each table's name with it, such as `drive_shares`.
    pub db: Database,
    pub identity: Identity,
    pub storage: Storage,
    /// The event log, for the module's own events, and for showing activity
    /// and notifications. Changes made through storage record themselves.
    pub events: Events,
    /// Thumbnails of stored files, by their contents' hash.
    pub thumbnails: Thumbnails,
    /// The text inside stored files, for searching it.
    pub texts: Texts,
    /// The words in voice memos, once an admin turns transcribing on
    /// (decision 33).
    pub transcripts: Transcripts,
    /// Live updates, for hints about the module's own changes. Changes made
    /// through storage and the event log send their own.
    pub live: Live,
    /// Co-editing, for files people edit together, such as shared notes
    /// (decision 30). [`coedit::upgrade`] carries it over a WebSocket.
    pub coediting: CoEditing,
    /// Imports from Google Takeout (decision 34). A module that converts a
    /// product adds its importer here when it starts, and keeps the guard
    /// until it stops.
    pub takeout: Imports,
    /// Files a module downloads once an admin turns them on, such as Docs'
    /// font pack (decision 43). A module registers its pack when it starts.
    pub packs: Packs,
    /// Where link pages are, such as `https://f8q2m.ourhome.dedyn.io`, while
    /// an admin has link sharing on (decision 22).
    pub link_origin: watch::Receiver<Option<String>>,
    /// The server's address, such as `home.example.com`, once it has one.
    /// It's what comes after the @ in the email addresses everyone has from
    /// the start (decision 44).
    pub server_address: watch::Receiver<Option<String>>,
    /// Other computers on the internet, such as the mail servers Mail sends
    /// to (decision 44). Tests that need none use [`internet::Offline`].
    pub internet: Arc<dyn Internet>,
}

/// What a module gives the server when it starts.
#[derive(Default)]
pub struct Started {
    pub routes: Routes,
    /// Work the module does in the background. It should finish soon after
    /// [`Stopping`] fires.
    pub background: Option<BoxFuture<()>>,
}

/// A module's routes, each set with its state already applied. The server
/// mounts each set under a path named after the module's ID, so no module
/// can claim another's paths.
#[derive(Default)]
pub struct Routes {
    /// The JSON API for the web app and the desktop and mobile apps, at
    /// `/api/<id>`.
    pub api: Option<Router>,
    /// WebDAV, CalDAV, or CardDAV for standard clients, at `/dav/<id>`.
    pub dav: Option<Router>,
    /// More WebDAV addresses, each at `/dav/<name>`, such as Drive's
    /// `/dav/shared` for what others shared. A name is lowercase letters, and
    /// can't be another module's ID or another module's extra name. The
    /// server stops if it is, so a clash shows up the first time it runs.
    pub more_dav: Vec<(&'static str, Router)>,
    /// The module's pages in the web app, at `/<id>`.
    pub pages: Option<Router>,
    /// Pages for people with a link, on the link sharing listener, which
    /// answers on the internet (decision 22). Nothing else is served
    /// there, so these routes check each link themselves.
    pub links: Option<Router>,
}

/// Fires when the server stops, or when the admin turns the module off.
#[derive(Clone)]
pub struct Stopping(watch::Receiver<bool>);

impl Stopping {
    /// Fires once `receiver` sees `true`, or its sender is dropped.
    pub fn new(receiver: watch::Receiver<bool>) -> Self {
        Self(receiver)
    }

    /// Waits until it's time to stop.
    pub async fn wait(mut self) {
        let _ = self.0.wait_for(|&stopping| stopping).await;
    }
}
