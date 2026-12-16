//! The text inside stored files, for search (decision 20 in the `accordion`
//! repo's `docs/decisions`).
//!
//! [`Texts::run`] reads each file's text in the background, one at a time,
//! newest files first, and keeps it in an SQLite full-text index (FTS5) in
//! `cache/search.db` in the data folder. Text is kept by the hash of the
//! contents it came from, as thumbnails are, so copies share it, and the
//! index never says who can open what: a search finds the contents that
//! match, and storage finds the items with those contents that the person
//! can open. Backups leave the cache out, so after a restore the index is
//! made again.
//!
//! Plain text is read by the server itself, which needs no decoder, and so
//! is an HTML page's, by [`crate::html`], without its markup. Other
//! files are untrusted, so they're read in the sandbox ([`accordion_sandbox`]):
//! poppler's `pdftotext` for PDFs, and a sandboxed copy of the server for
//! Word, Excel, PowerPoint, and OpenDocument files. Older Office files are
//! read from the PDF preview LibreOffice makes for their thumbnails.
//!
//! Scans and pictures, which have no text of their own, wait for OCR
//! ([`ocr`]) in a queue of their own behind the rest.
//!
//! The first [`MAX_TEXT`] bytes of each file's text are kept.

pub mod ocr;
pub mod office;

pub use ocr::{LANGUAGES, Language, OcrState, OcrStatus};

use std::collections::HashMap;
use std::ffi::OsString;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use accordion_sandbox::{Job, Limits, Sandbox};
use rusqlite::{OptionalExtension, Row};
use tokio::sync::{Mutex, watch};

use crate::db::{self, Database, Migration};
use crate::html;
use crate::sql_now;
use crate::storage::{ContentHash, Storage};
use crate::thumbnails::{self, Kind, Thumbnails};
use crate::transcripts::Download;

const OWNER: &str = "texts";

static MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "Create texts",
        sql: "
    -- What happened to each stored file's contents. Contents with no row
    -- are waiting to be read.
    CREATE TABLE texts (
        hash BLOB PRIMARY KEY CHECK (length(hash) = 32),
        -- ready: the text is in the index. none: there's no text to read, or
        -- the file is too large. failed: the worker couldn't read it.
        state TEXT NOT NULL CHECK (state IN ('ready', 'none', 'failed')),
        -- The worker that decided, so a newer one tries again.
        worker INTEGER NOT NULL,
        -- Why there's none, or what went wrong.
        reason TEXT,
        made_at TEXT NOT NULL
    ) STRICT, WITHOUT ROWID;

    CREATE INDEX texts_failed ON texts (state) WHERE state = 'failed';
",
    },
    Migration {
        version: 2,
        name: "Read HTML pages again",
        sql: "
    -- Pages were read with their markup, and Docs documents with their
    -- co-editing state. Now only the text a browser shows is kept.
    DELETE FROM texts WHERE hash IN (
        SELECT v.blob FROM storage_versions v
        JOIN storage_items i ON i.id = v.item_id
        WHERE i.name LIKE '%.htm' OR i.name LIKE '%.html' OR i.name LIKE '%.xhtml');
",
    },
    Migration {
        version: 3,
        name: "Read Docs documents' page numbers again",
        sql: "
    -- A Docs document's page numbers and counts were read as the stand-in
    -- each holds in the file. Now they're left out.
    DELETE FROM texts WHERE hash IN (
        SELECT v.blob FROM storage_versions v
        JOIN storage_items i ON i.id = v.item_id
        WHERE i.name LIKE '%.htm' OR i.name LIKE '%.html' OR i.name LIKE '%.xhtml');
",
    },
    Migration {
        version: 4,
        name: "Read words in scans and pictures",
        sql: "
    -- A new state, ocr: waiting to be read by OCR (decision 42). SQLite
    -- can't change a check, so the table is made again.
    CREATE TABLE texts_new (
        hash BLOB PRIMARY KEY CHECK (length(hash) = 32),
        state TEXT NOT NULL CHECK (state IN ('ready', 'none', 'failed', 'ocr')),
        worker INTEGER NOT NULL,
        reason TEXT,
        made_at TEXT NOT NULL,
        -- The languages OCR read the file in, such as eng+fra, or none if
        -- the text is the file's own. A file read in languages that are no
        -- longer chosen waits to be read again, keeping its words meanwhile.
        languages TEXT
    ) STRICT, WITHOUT ROWID;
    INSERT INTO texts_new (hash, state, worker, reason, made_at)
        SELECT hash, state, worker, reason, made_at FROM texts;
    DROP TABLE texts;
    ALTER TABLE texts_new RENAME TO texts;
    CREATE INDEX texts_failed ON texts (state) WHERE state = 'failed';
    CREATE INDEX texts_waiting_for_ocr ON texts (state) WHERE state = 'ocr';
    CREATE INDEX texts_read_by_ocr ON texts (languages) WHERE languages IS NOT NULL;

    -- The OCR setting. Without a row, it's on in English.
    CREATE TABLE texts_ocr (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        turned_on INTEGER NOT NULL CHECK (turned_on IN (0, 1)),
        -- Tesseract's codes, joined by +, such as eng+fra.
        languages TEXT NOT NULL
    ) STRICT;
",
    },
];

const INDEX_OWNER: &str = "index";

static INDEX_MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    name: "Create the full-text index",
    sql: "
    -- The contents whose text is indexed, numbered for the index.
    CREATE TABLE contents (
        id INTEGER PRIMARY KEY,
        hash BLOB NOT NULL UNIQUE CHECK (length(hash) = 32)
    ) STRICT;

    -- Each one's text, by its number. Case and accents are ignored.
    CREATE VIRTUAL TABLE words USING fts5 (
        text,
        tokenize = 'unicode61 remove_diacritics 2'
    );
",
}];

/// The version of what reads text. Raise it when it can read files it
/// couldn't before, so they get another try. 2 reads scans and pictures,
/// and 3 reads them through the worker service, which 2 couldn't.
pub const WORKER: u32 = 3;

/// The most text kept from each file, about 500 pages.
pub const MAX_TEXT: usize = 1024 * 1024;

/// Larger files aren't read, except plain text, of which only the start is.
const MAX_FILE: u64 = 200 * 1024 * 1024;

/// What a worker may use for each file.
const LIMITS: Limits = Limits {
    memory: 512 * 1024 * 1024,
    cpu: Duration::from_secs(30),
    time: Duration::from_secs(60),
    output: MAX_TEXT as u64,
};

/// Why an older Office file has no text yet: it's read from its preview,
/// which the thumbnail worker makes when LibreOffice is installed.
const NO_PREVIEW: &str = "waiting for the document's preview";

/// How many waiting files each look at the database fetches.
const BATCH: usize = 20;

/// How often the index loses the text of contents that are gone, and how
/// long the worker waits for a new file before looking anyway.
const TIDY_EVERY: Duration = Duration::from_secs(60 * 60);

/// Marks the start and end of matching words in a line of text. Text is
/// kept without control characters, so these never appear in it.
const MARK_START: char = '\u{1}';
const MARK_END: char = '\u{2}';

/// How many words a line of text around a match has.
const SNIPPET_WORDS: u32 = 16;

/// The programs that read text.
#[derive(Clone)]
pub struct Tools {
    /// The program that answers `sandbox` and [`office::COMMAND`]: the
    /// server itself.
    pub launcher: PathBuf,
    /// The worker service, which runs workers as users of their own
    /// (decision 29). Without it, the server runs them itself.
    pub workers: Option<accordion_sandbox::Workers>,
    pub pdftotext: PathBuf,
    /// For OCR: poppler's page counter and drawer, libvips, and Tesseract.
    pub pdfinfo: PathBuf,
    pub pdftoppm: PathBuf,
    pub vips: PathBuf,
    pub tesseract: PathBuf,
    /// Tesseract's own folders of languages, whose files are copied
    /// rather than downloaded when they're the same.
    pub tessdata: Vec<PathBuf>,
    /// Downloads the languages that aren't there. Without it, as in tests,
    /// only those are read.
    pub download: Option<Arc<dyn Download>>,
    /// The folder of language files, usually [`ocr::LANGUAGES_URL`].
    pub ocr_url: String,
}

impl std::fmt::Debug for Tools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tools")
            .field("launcher", &self.launcher)
            .field("pdftotext", &self.pdftotext)
            .field("tesseract", &self.tesseract)
            .field("ocr_url", &self.ocr_url)
            .finish_non_exhaustive()
    }
}

impl Tools {
    /// The programs from the system's packages, with `launcher` as the
    /// sandbox.
    pub fn installed(launcher: impl Into<PathBuf>) -> Self {
        Self {
            launcher: launcher.into(),
            workers: None,
            pdftotext: "/usr/bin/pdftotext".into(),
            pdfinfo: "/usr/bin/pdfinfo".into(),
            pdftoppm: "/usr/bin/pdftoppm".into(),
            vips: "/usr/bin/vips".into(),
            tesseract: "/usr/bin/tesseract".into(),
            // Debian 12 and Ubuntu 24.04 and later, then Ubuntu 22.04.
            tessdata: vec![
                "/usr/share/tesseract-ocr/5/tessdata".into(),
                "/usr/share/tesseract-ocr/4.00/tessdata".into(),
            ],
            download: None,
            ocr_url: ocr::LANGUAGES_URL.to_owned(),
        }
    }
}

/// How reading text is doing, for the health page.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TextStatus {
    /// Why no text is read, such as a missing program.
    pub unavailable: Option<String>,
    /// Files waiting to be read.
    pub waiting: u64,
    /// Files the worker couldn't read.
    pub failed: u64,
    /// Why older Office files have no text, such as LibreOffice not being
    /// installed. Their text comes from their previews.
    pub documents: Option<String>,
    /// The last error from the database or the index, if the last round
    /// had one.
    pub last_error: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Db(#[from] db::Error),

    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),

    #[error("Accordion couldn't open its search index: {0}")]
    Io(#[from] io::Error),

    #[error("Accordion doesn't know the language \"{0}\".")]
    UnknownLanguage(String),

    #[error("Choose at least one language.")]
    NoLanguages,

    #[error("Choose at most {} languages.", ocr::MAX_LANGUAGES)]
    TooManyLanguages,
}

/// What a search looks for: words and phrases, as someone typed them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Words(Vec<Term>);

/// One word, or a phrase in quotes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Term {
    text: String,
    phrase: bool,
}

impl Words {
    /// The words in what someone typed. Text in double quotes is a phrase.
    /// Words are taken as words, never as commands.
    pub fn parse(typed: &str) -> Self {
        let mut terms = Vec::new();
        for (index, part) in typed.split('"').enumerate() {
            // Every other part is inside quotes. A quote with no partner
            // still starts a phrase, up to the end.
            if index % 2 == 1 {
                if part.chars().any(char::is_alphanumeric) {
                    terms.push(Term {
                        text: part.split_whitespace().collect::<Vec<_>>().join(" "),
                        phrase: true,
                    });
                }
            } else {
                terms.extend(
                    part.split_whitespace()
                        .filter(|word| word.chars().any(char::is_alphanumeric))
                        .map(|word| Term {
                            text: word.to_owned(),
                            phrase: false,
                        }),
                );
            }
        }
        Self(terms)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether every word is in `name`, ignoring case and accents, and any
    /// marks around it, such as the `*` in `budget*`.
    pub fn in_name(&self, name: &str) -> bool {
        let name = fold(name);
        self.0.iter().all(|term| {
            let word = term.text.trim_matches(|c: char| !c.is_alphanumeric());
            name.contains(&fold(word))
        })
    }

    /// The words as an FTS5 query: each word and phrase quoted, so nothing
    /// in it is taken as a command, and the last word matching the start of
    /// words, so results appear while someone is still typing. A start
    /// shorter than [`MIN_START`] matches only the whole word: "s" would
    /// match most of the index, which took over a minute on a Raspberry Pi.
    ///
    /// Modules with an index of their own ([`Texts::module_index`]) use it
    /// too, so every search takes words the same way.
    pub fn query(&self) -> String {
        let last = self.0.len().saturating_sub(1);
        self.0
            .iter()
            .enumerate()
            .map(|(index, term)| {
                let quoted = format!("\"{}\"", term.text.replace('"', "\"\""));
                if index == last && !term.phrase && starts_long_enough(&term.text) {
                    format!("{quoted}*")
                } else {
                    quoted
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// The fewest letters or digits a word needs to also match words that start
/// with it.
const MIN_START: usize = 3;

/// Whether the last part of `word` the index sees as a word is long enough
/// to match as a start. The index splits "it's" into "it" and "s", and only
/// "s" would match as a start.
fn starts_long_enough(word: &str) -> bool {
    use unicode_normalization::char::is_combining_mark;
    // Accents typed as separate marks belong to the letter before them.
    word.split(|c: char| !c.is_alphanumeric() && !is_combining_mark(c))
        .rfind(|part| !part.is_empty())
        .is_some_and(|part| part.chars().filter(|&c| !is_combining_mark(c)).count() >= MIN_START)
}

/// `text` in lowercase, without accents, for comparing names.
pub(crate) fn fold(text: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    use unicode_normalization::char::is_combining_mark;
    text.nfd()
        .filter(|&c| !is_combining_mark(c))
        .flat_map(char::to_lowercase)
        .collect()
}

/// The contents whose text matched a search, with how well.
#[derive(Clone, Debug, Default)]
pub struct Matched(HashMap<ContentHash, f64>);

impl Matched {
    /// How well the contents with `hash` matched, lower being better, or
    /// `None` if they didn't.
    pub fn rank(&self, hash: ContentHash) -> Option<f64> {
        self.0.get(&hash).copied()
    }
}

/// A line of text around where a search matched, in pieces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Piece {
    pub text: String,
    /// Whether this piece is a word that matched.
    pub matched: bool,
}

/// The text service. Cloning it is cheap.
#[derive(Clone)]
pub struct Texts {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    /// `cache/search.db`.
    index: Database,
    storage: Storage,
    thumbnails: Thumbnails,
    tools: Tools,
    sandbox: Sandbox,
    /// The data folder's `cache/`.
    cache: PathBuf,
    status: watch::Sender<TextStatus>,
    /// The OCR setting and how it's doing.
    ocr: watch::Sender<OcrStatus>,
    /// `cache/ocr/`, the chosen languages' files.
    ocr_dir: PathBuf,
    /// `cache/ocr-partial/`, for pictures on their way to Tesseract.
    scratch: PathBuf,
    /// Counts changes to the OCR setting, so preparing languages that are
    /// no longer chosen doesn't finish as if they were.
    choice: AtomicU64,
    /// One change to the OCR setting at a time.
    choosing: Mutex<()>,
}

/// What became of one file.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Ready(String),
    None(&'static str),
    Failed(String),
    /// It has no text of its own, so it waits for OCR.
    Ocr,
}

impl Texts {
    /// Starts the service, with its index in `cache/search.db` under
    /// `data_dir`. Without the sandbox or `pdftotext`, it starts anyway and
    /// reads only plain text, and [`Texts::status`] says why.
    pub async fn open(
        db: Database,
        storage: Storage,
        thumbnails: Thumbnails,
        data_dir: &Path,
        tools: Tools,
    ) -> Result<Self, Error> {
        db.migrate(OWNER, MIGRATIONS).await?;
        let cache = data_dir.join("cache");
        std::fs::create_dir_all(&cache)?;
        let path = cache.join("search.db");
        let existed = path.exists();
        let index = open_index(&path, INDEX_OWNER, INDEX_MIGRATIONS).await?;
        // A new index, such as after a restore, has none of the text read
        // before. A newer worker may manage what an older one couldn't.
        let fresh = !existed || index_is_empty(&index).await?;
        db.write(move |tx| {
            if fresh {
                tx.execute("DELETE FROM texts WHERE state = 'ready'", [])?;
            }
            tx.execute(
                "DELETE FROM texts WHERE state != 'ready' AND worker < ?1",
                [WORKER],
            )
        })
        .await?;
        let sandbox = Sandbox::new(&tools.launcher).with_workers(tools.workers.as_ref());
        let unavailable = unavailable(&tools, &sandbox);
        if let Some(reason) = &unavailable {
            tracing::warn!("only plain text is searched: {reason}");
        }
        let ocr_dir = cache.join("ocr");
        let scratch = cache.join("ocr-partial");
        std::fs::create_dir_all(&ocr_dir)?;
        std::fs::create_dir_all(&scratch)?;
        let setting = ocr::read_setting(&db).await?;
        let ocr_unavailable = ocr::unavailable(&tools, unavailable.as_ref());
        if let (true, Some(reason)) = (setting.on, &ocr_unavailable) {
            tracing::info!("words in scans and pictures aren't searched: {reason}");
        }
        let ocr = OcrStatus {
            on: setting.on,
            // Checked once the server runs it.
            state: if setting.on {
                OcrState::Preparing {
                    done: 0,
                    total: setting.languages.iter().map(|language| language.size).sum(),
                }
            } else {
                OcrState::Off
            },
            languages: setting.languages,
            unavailable: ocr_unavailable,
            waiting: 0,
        };
        Ok(Self {
            inner: Arc::new(Inner {
                db,
                index,
                storage,
                thumbnails,
                sandbox,
                tools,
                cache,
                status: watch::Sender::new(TextStatus {
                    unavailable,
                    ..TextStatus::default()
                }),
                ocr: watch::Sender::new(ocr),
                ocr_dir,
                scratch,
                choice: AtomicU64::new(0),
                choosing: Mutex::new(()),
            }),
        })
    }

    pub fn status(&self) -> watch::Receiver<TextStatus> {
        self.inner.status.subscribe()
    }

    /// Opens a module's own full-text index, `cache/{module}-search.db`,
    /// for what it searches that isn't a file, such as Mail's messages. It
    /// has the module's tables, from `migrations`.
    ///
    /// Like `search.db`, it's left out of backups, and started again when
    /// it's damaged. So the module must notice when it's empty, and fill
    /// it from what it keeps in the main database.
    pub async fn module_index(
        &self,
        module: &'static str,
        migrations: &'static [Migration],
    ) -> Result<Database, Error> {
        let path = self.inner.cache.join(format!("{module}-search.db"));
        open_index(&path, module, migrations).await
    }

    /// Reads text until `stopped` finishes: the newest waiting files
    /// first, then each new file as it's saved.
    pub async fn run(self, stopped: impl Future<Output = ()>) {
        let mut stopped = std::pin::pin!(stopped);
        let mut saved = self.inner.storage.saved();
        // Older Office files wait for their previews.
        let mut previews = self.inner.thumbnails.status();
        let mut ocr = self.inner.ocr.subscribe();
        let mut tidied_at: Option<tokio::time::Instant> = None;
        // The chosen languages are checked, and had if they're missing,
        // such as after a restore.
        let preparing = {
            let this = self.clone();
            let choice = self.inner.choice.load(std::sync::atomic::Ordering::SeqCst);
            AbortOnDrop(tokio::spawn(async move { this.prepare(choice).await }))
        };
        let _preparing = preparing;
        loop {
            // Before looking, so a file saved after the look wakes the
            // worker below.
            saved.mark_unchanged();
            previews.mark_unchanged();
            ocr.mark_unchanged();
            if tidied_at.is_none_or(|at| at.elapsed() >= TIDY_EVERY) {
                let result = self.tidy().await;
                self.note(result.err());
                tidied_at = Some(tokio::time::Instant::now());
            }
            let result = self.previews_made().await;
            self.note(result.err());
            let waiting = match self.waiting(BATCH).await {
                Ok(waiting) => waiting,
                Err(err) => {
                    self.note(Some(err));
                    Vec::new()
                }
            };
            for hash in &waiting {
                let outcome = tokio::select! {
                    () = &mut stopped => return,
                    outcome = self.read(*hash) => outcome,
                };
                let result = self.record(*hash, outcome, None).await;
                self.note(result.err());
            }
            // Then one scan or picture, once nothing else is waiting, so
            // new files' text never waits behind a folder of photos.
            let mut recognized = false;
            if waiting.is_empty() && self.inner.ocr.borrow().is_ready() {
                match self.next_for_ocr().await {
                    Ok(Some(hash)) => {
                        let (outcome, languages) = tokio::select! {
                            () = &mut stopped => return,
                            read = self.recognize(hash) => read,
                        };
                        recognized = !matches!(outcome, Outcome::Ocr);
                        let result = self.record(hash, outcome, Some(languages)).await;
                        self.note(result.err());
                    }
                    Ok(None) => {}
                    Err(err) => self.note(Some(err)),
                }
            }
            let result = self.count().await;
            self.note(result.err());
            if waiting.is_empty() && !recognized {
                tokio::select! {
                    () = &mut stopped => return,
                    _ = saved.changed() => {}
                    _ = previews.changed() => {}
                    _ = ocr.changed() => {}
                    () = tokio::time::sleep(TIDY_EVERY) => {}
                }
            }
        }
    }

    /// Reads the text of the contents with `hash` now, whether or not
    /// they're waiting, and records how it went. Returns whether there's
    /// text.
    pub async fn make_now(&self, hash: ContentHash) -> Result<bool, Error> {
        let outcome = self.read(hash).await;
        let ready = matches!(outcome, Outcome::Ready(_));
        self.record(hash, outcome, None).await?;
        Ok(ready)
    }

    /// The contents whose text has every one of `words`.
    pub async fn matching(&self, words: &Words) -> Result<Matched, Error> {
        if words.is_empty() {
            return Ok(Matched::default());
        }
        let query = words.query();
        self.inner
            .index
            .read(move |conn| {
                let mut statement = conn.prepare(
                    "SELECT c.hash, bm25(words) FROM words
                     JOIN contents c ON c.id = words.rowid
                     WHERE words MATCH ?1",
                )?;
                let ranks = statement
                    .query_map([&query], |row| Ok((hash(row, 0)?, row.get::<_, f64>(1)?)))?
                    .collect::<Result<HashMap<_, _>, _>>()?;
                Ok(Matched(ranks))
            })
            .await
    }

    /// A line of text from each of `hashes` around where `words` matched.
    /// Contents the words don't match have none.
    pub async fn snippets(
        &self,
        words: &Words,
        hashes: Vec<ContentHash>,
    ) -> Result<HashMap<ContentHash, Vec<Piece>>, Error> {
        if words.is_empty() || hashes.is_empty() {
            return Ok(HashMap::new());
        }
        let query = words.query();
        self.inner
            .index
            .read(move |conn| {
                let mut id_of = conn.prepare("SELECT id FROM contents WHERE hash = ?1")?;
                let mut hash_of = HashMap::new();
                for hash in hashes {
                    let id: Option<i64> = id_of
                        .query_row([&hash.0[..]], |row| row.get(0))
                        .optional()?;
                    if let Some(id) = id {
                        hash_of.insert(id, hash);
                    }
                }
                if hash_of.is_empty() {
                    return Ok(HashMap::new());
                }
                let ids = format!(
                    "[{}]",
                    hash_of
                        .keys()
                        .map(i64::to_string)
                        .collect::<Vec<_>>()
                        .join(",")
                );
                // One pass over the matches. Looking up each content on
                // its own made FTS5 read every match again each time, which
                // took 5 seconds for a common word on a Raspberry Pi. The
                // `+` keeps SQLite from turning the list into lookups.
                let mut statement = conn.prepare(&format!(
                    "SELECT rowid, {} FROM words
                     WHERE words MATCH ?1
                       AND +rowid IN (SELECT value FROM json_each(?2))",
                    snippet_sql("words", 0),
                ))?;
                let mut snippets = HashMap::new();
                let mut rows = statement.query((&query, &ids))?;
                while let Some(row) = rows.next()? {
                    let id: i64 = row.get(0)?;
                    let line: String = row.get(1)?;
                    if let Some(hash) = hash_of.get(&id) {
                        snippets.insert(*hash, pieces(&line));
                    }
                }
                Ok(snippets)
            })
            .await
    }

    fn note(&self, err: Option<Error>) {
        if let Some(err) = &err {
            tracing::warn!(%err, "reading text for search ran into a problem");
        }
        self.inner.status.send_if_modified(|status| {
            let last_error = err.as_ref().map(ToString::to_string);
            let changed = status.last_error != last_error;
            status.last_error = last_error;
            changed
        });
    }

    /// The newest stored contents that a file has now, with no decision
    /// yet. Older versions aren't searched.
    async fn waiting(&self, limit: usize) -> Result<Vec<ContentHash>, Error> {
        self.inner
            .db
            .read(move |conn| {
                conn.prepare(&format!(
                    "SELECT b.hash FROM storage_blobs b
                     WHERE {WAITING}
                     ORDER BY b.created_at DESC
                     LIMIT ?1"
                ))?
                .query_map([limit as i64], |row| hash(row, 0))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(Error::from)
            })
            .await
    }

    async fn count(&self) -> Result<(), Error> {
        let languages = self.inner.ocr.borrow().key();
        let (waiting, failed, ocr_waiting) = self
            .inner
            .db
            .read(move |conn| {
                conn.query_row(
                    &format!(
                        "SELECT
                           (SELECT count(*) FROM storage_blobs b WHERE {WAITING}),
                           (SELECT count(*) FROM texts WHERE state = 'failed'),
                           (SELECT count(*) FROM texts WHERE state = 'ocr')
                           + (SELECT count(*) FROM texts
                              WHERE languages IS NOT NULL AND languages != ?1 AND state != 'ocr')"
                    ),
                    [&languages],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)? as u64,
                            row.get::<_, i64>(1)? as u64,
                            row.get::<_, i64>(2)? as u64,
                        ))
                    },
                )
                .map_err(Error::from)
            })
            .await?;
        self.inner.ocr.send_if_modified(|status| {
            let changed = status.waiting != ocr_waiting;
            status.waiting = ocr_waiting;
            changed
        });
        let documents = self.inner.thumbnails.status().borrow().documents.clone();
        self.inner.status.send_if_modified(|status| {
            let changed =
                (status.waiting, status.failed, &status.documents) != (waiting, failed, &documents);
            status.waiting = waiting;
            status.failed = failed;
            status.documents = documents;
            changed
        });
        Ok(())
    }

    /// Keeps what came of reading the contents with `hash`, read by OCR
    /// in `languages` if they're given.
    async fn record(
        &self,
        hash: ContentHash,
        outcome: Outcome,
        languages: Option<String>,
    ) -> Result<(), Error> {
        // Words read before, such as in other languages, go if there are
        // none now.
        if matches!(outcome, Outcome::None(_) | Outcome::Failed(_)) {
            self.forget(vec![hash]).await?;
        }
        let (state, reason) = match outcome {
            Outcome::Ready(text) => {
                // The index first, so the text is there before it's said
                // to be. If the server stops between the two, it's read
                // again.
                self.inner
                    .index
                    .write(move |tx| {
                        tx.execute(
                            "INSERT INTO contents (hash) VALUES (?1) ON CONFLICT DO NOTHING",
                            [&hash.0[..]],
                        )?;
                        let id: i64 = tx.query_row(
                            "SELECT id FROM contents WHERE hash = ?1",
                            [&hash.0[..]],
                            |row| row.get(0),
                        )?;
                        tx.execute("DELETE FROM words WHERE rowid = ?1", [id])?;
                        tx.execute(
                            "INSERT INTO words (rowid, text) VALUES (?1, ?2)",
                            (id, text),
                        )?;
                        Ok::<_, rusqlite::Error>(())
                    })
                    .await?;
                ("ready", None)
            }
            Outcome::None(reason) => ("none", Some(reason.to_owned())),
            Outcome::Failed(problem) => {
                tracing::info!(contents = %hash, %problem, "couldn't read a file's text");
                ("failed", Some(problem))
            }
            Outcome::Ocr => ("ocr", None),
        };
        self.inner
            .db
            .write(move |tx| {
                tx.execute(
                    concat!(
                        "INSERT INTO texts (hash, state, worker, reason, made_at, languages)
                         VALUES (?1, ?2, ?3, ?4, ",
                        sql_now!(),
                        ", ?5) ON CONFLICT (hash) DO UPDATE SET
                             state = excluded.state, worker = excluded.worker,
                             reason = excluded.reason, made_at = excluded.made_at,
                             languages = CASE WHEN excluded.state = 'ocr' THEN texts.languages
                                              ELSE excluded.languages END"
                    ),
                    (&hash.0[..], state, WORKER, reason, &languages),
                )
                // Read in languages that changed meanwhile, it's waiting
                // again, as next_for_ocr sees.
            })
            .await?;
        Ok(())
    }

    /// Lets older Office files and DjVu scans whose previews are ready be
    /// read, and pictures whose viewer picture may be made.
    async fn previews_made(&self) -> Result<(), Error> {
        self.inner
            .db
            .write(|tx| {
                tx.execute(
                    "DELETE FROM texts
                     WHERE state = 'none' AND reason = ?1
                       AND hash IN (SELECT hash FROM thumbnails WHERE state = 'ready')",
                    [NO_PREVIEW],
                )?;
                tx.execute(
                    "UPDATE texts SET state = 'ocr', reason = NULL
                     WHERE state = 'none' AND reason = ?1
                       AND hash IN (SELECT hash FROM thumbnails WHERE state = 'ready')",
                    [ocr::NO_PICTURE],
                )
            })
            .await?;
        Ok(())
    }

    /// Forgets contents that are gone from storage, and removes their text.
    async fn tidy(&self) -> Result<(), Error> {
        let gone = self
            .inner
            .db
            .write(|tx| {
                // Contents waiting to be read again by OCR still have words.
                tx.prepare(
                    "DELETE FROM texts
                     WHERE NOT EXISTS (SELECT 1 FROM storage_blobs b WHERE b.hash = texts.hash)
                     RETURNING hash, state, languages IS NOT NULL",
                )?
                .query_map([], |row| {
                    Ok((
                        hash(row, 0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, bool>(2)?,
                    ))
                })?
                .filter_map(|row| match row {
                    Ok((hash, state, read)) => (state == "ready" || read).then_some(Ok(hash)),
                    Err(err) => Some(Err(err)),
                })
                .collect::<Result<Vec<_>, _>>()
            })
            .await?;
        self.forget(gone).await
    }

    /// Removes the words of `hashes` from the index.
    async fn forget(&self, hashes: Vec<ContentHash>) -> Result<(), Error> {
        if hashes.is_empty() {
            return Ok(());
        }
        self.inner
            .index
            .write(move |tx| {
                let mut find = tx.prepare("SELECT id FROM contents WHERE hash = ?1")?;
                for hash in &hashes {
                    let Some(id) = find
                        .query_row([&hash.0[..]], |row| row.get::<_, i64>(0))
                        .optional()?
                    else {
                        continue;
                    };
                    tx.execute("DELETE FROM words WHERE rowid = ?1", [id])?;
                    tx.execute("DELETE FROM contents WHERE id = ?1", [id])?;
                }
                Ok::<_, rusqlite::Error>(())
            })
            .await?;
        Ok(())
    }

    async fn read(&self, hash: ContentHash) -> Outcome {
        let file = self.inner.storage.contents_file(hash);
        let (kind, size, head) = match thumbnails::sniff(&file) {
            Ok(sniffed) => sniffed,
            Err(err) => return Outcome::Failed(format!("couldn't read the file: {err}")),
        };
        // A document is known by its name as well as its first bytes.
        let kind = if thumbnails::FORMATS
            .iter()
            .any(|format| head.starts_with(format.signature))
        {
            let name = self
                .inner
                .db
                .read(move |conn| thumbnails::newest_name(conn, hash))
                .await;
            match name {
                Ok(name) => name
                    .and_then(|name| thumbnails::format(&name, &head))
                    .map(Kind::Document)
                    .or(kind),
                Err(err) => {
                    return Outcome::Failed(format!("couldn't read the file's name: {err}"));
                }
            }
        } else {
            kind
        };
        let page = match kind {
            Some(Kind::Text) if !html::is_html(&head) => {
                let name = self
                    .inner
                    .db
                    .read(move |conn| thumbnails::newest_name(conn, hash))
                    .await;
                match name {
                    Ok(name) => name.is_some_and(|name| html::is_html_name(&name)),
                    Err(err) => {
                        return Outcome::Failed(format!("couldn't read the file's name: {err}"));
                    }
                }
            }
            Some(Kind::Text) => true,
            _ => false,
        };
        let available = self.inner.status.borrow().unavailable.is_none();
        let text = match kind {
            // Only the text is read, so pages of any size have text.
            Some(Kind::Text) if page => tokio::task::spawn_blocking(move || page_text(&file))
                .await
                .unwrap_or_else(|err| Err(format!("couldn't read the page: {err}"))),
            // Only the start is read, so text files of any size have text.
            Some(Kind::Text) => plain_text(&file),
            Some(Kind::Pdf | Kind::Document(_)) if !available => {
                return Outcome::None("the sandbox or pdftotext isn't available");
            }
            Some(Kind::Pdf | Kind::Document(_)) if size > MAX_FILE => {
                return Outcome::None("over 200 MB");
            }
            Some(Kind::Pdf) => self.pdf(&file).await,
            Some(Kind::Document(format)) if office::EXTENSIONS.contains(&format.extension) => {
                self.office(&file, format.extension).await
            }
            Some(Kind::Document(_)) => match self.inner.thumbnails.preview(hash) {
                Some(preview) => self.pdf(&preview.path).await,
                None => return Outcome::None(NO_PREVIEW),
            },
            // A DjVu book's preview is a PDF of pictures of its pages.
            Some(Kind::Djvu) => match self.inner.thumbnails.preview(hash) {
                Some(_) => return Outcome::Ocr,
                None => return Outcome::None(NO_PREVIEW),
            },
            Some(Kind::Image) => return Outcome::Ocr,
            Some(kind) if ocr::is_picture(kind) => return Outcome::Ocr,
            _ => return Outcome::None("not a kind of file with text"),
        };
        match text {
            Ok(text) => {
                let text = clean(&text);
                if text.trim().is_empty() {
                    // Such as a scanned PDF, which has only pictures.
                    if kind == Some(Kind::Pdf) {
                        Outcome::Ocr
                    } else {
                        Outcome::None("no text in it")
                    }
                } else {
                    Outcome::Ready(text)
                }
            }
            Err(problem) => Outcome::Failed(problem),
        }
    }

    /// A PDF's text, from poppler.
    async fn pdf(&self, file: &Path) -> Result<String, String> {
        let input =
            std::fs::File::open(file).map_err(|err| format!("couldn't open the file: {err}"))?;
        let args = ["-q", "-enc", "UTF-8", "-", "-"].map(OsString::from);
        let output = self.work(&self.inner.tools.pdftotext, &args, input).await?;
        Ok(lossy(&output))
    }

    /// An Office file's text, from a sandboxed copy of the server.
    async fn office(&self, file: &Path, extension: &str) -> Result<String, String> {
        let input =
            std::fs::File::open(file).map_err(|err| format!("couldn't open the file: {err}"))?;
        let args = [office::COMMAND, extension].map(OsString::from);
        let output = self.work(&self.inner.tools.launcher, &args, input).await?;
        Ok(lossy(&output))
    }

    /// Runs a program in the sandbox, keeping the first [`MAX_TEXT`] bytes
    /// it writes.
    async fn work(
        &self,
        program: &Path,
        args: &[OsString],
        input: std::fs::File,
    ) -> Result<Vec<u8>, String> {
        self.inner
            .sandbox
            .run_up_to(Job {
                program,
                args,
                env: &[("MALLOC_ARENA_MAX", "2")],
                input,
                read: &[],
                folder: None,
                sockets: None,
                limits: LIMITS,
            })
            .await
            .map_err(|err| err.to_string())
    }
}

/// Files with contents that a file has now and that have no decision yet,
/// as `b`.
const WAITING: &str = "b.damage IS NULL
    AND EXISTS (SELECT 1 FROM storage_versions v
                WHERE v.blob = b.hash
                  AND v.number = (SELECT max(number) FROM storage_versions
                                  WHERE item_id = v.item_id))
    AND NOT EXISTS (SELECT 1 FROM texts t WHERE t.hash = b.hash)";

/// Opens an index in the cache. It can be made again, so a damaged one is
/// started afresh.
async fn open_index(
    path: &Path,
    owner: &'static str,
    migrations: &'static [Migration],
) -> Result<Database, Error> {
    let open = async || {
        let index = Database::open(path)?;
        index.migrate(owner, migrations).await?;
        Ok::<_, Error>(index)
    };
    let existed = path.exists();
    match open().await {
        Err(err) if existed => {
            tracing::warn!(%err, index = %path.display(), "starting a search index again");
            for suffix in ["", "-wal", "-shm"] {
                let mut name = path.as_os_str().to_owned();
                name.push(suffix);
                match std::fs::remove_file(&name) {
                    Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(err.into()),
                    _ => {}
                }
            }
            open().await
        }
        opened => opened,
    }
}

async fn index_is_empty(index: &Database) -> Result<bool, Error> {
    index
        .read(|conn| {
            conn.query_row("SELECT NOT EXISTS (SELECT 1 FROM contents)", [], |row| {
                row.get(0)
            })
            .map_err(Error::from)
        })
        .await
}

/// Why only plain text can be read here, if that's the case.
fn unavailable(tools: &Tools, sandbox: &Sandbox) -> Option<String> {
    if let Err(err) = sandbox.check() {
        return Some(format!("{err}."));
    }
    (!tools.pdftotext.is_file())
        .then(|| "pdftotext isn't installed. Install poppler-utils with apt.".to_owned())
}

/// The start of a text file, up to [`MAX_TEXT`] bytes. Reading text needs
/// no decoder, so it skips the sandbox, as text thumbnails do.
fn plain_text(file: &Path) -> Result<String, String> {
    let mut bytes = Vec::new();
    std::fs::File::open(file)
        .and_then(|opened| opened.take(MAX_TEXT as u64).read_to_end(&mut bytes))
        .map_err(|err| format!("couldn't read the file: {err}"))?;
    Ok(lossy(&bytes))
}

/// The text a browser shows of the HTML page `file`, up to [`MAX_TEXT`]
/// bytes, from at most [`MAX_FILE`] bytes of the page.
fn page_text(file: &Path) -> Result<String, String> {
    let opened =
        std::fs::File::open(file).map_err(|err| format!("couldn't open the file: {err}"))?;
    html::text(opened, MAX_FILE, MAX_TEXT, usize::MAX)
        .map_err(|err| format!("couldn't read the file: {err}"))
}

/// `bytes` as text, without a character cut off at the end, and with any
/// that aren't UTF-8 replaced.
fn lossy(bytes: &[u8]) -> String {
    let end = match std::str::from_utf8(bytes) {
        Ok(_) => bytes.len(),
        Err(err) if err.error_len().is_none() => err.valid_up_to(),
        Err(_) => bytes.len(),
    };
    String::from_utf8_lossy(&bytes[..end]).into_owned()
}

/// Text as it's kept: without a byte order mark or control characters,
/// such as the page breaks `pdftotext` writes, and no longer than
/// [`MAX_TEXT`].
fn clean(text: &str) -> String {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut kept: String = text
        .chars()
        .map(|c| {
            if c.is_control() && !matches!(c, '\n' | '\t') {
                ' '
            } else {
                c
            }
        })
        .collect();
    let mut end = kept.len().min(MAX_TEXT);
    while !kept.is_char_boundary(end) {
        end -= 1;
    }
    kept.truncate(end);
    kept
}

/// The SQL for a line of the text in a full-text `table`'s `column` around
/// where a search matched, for [`pieces`]. What's indexed must have no
/// control characters, which mark the words.
pub fn snippet_sql(table: &str, column: usize) -> String {
    format!(
        "snippet({table}, {column}, char({}), char({}), '…', {SNIPPET_WORDS})",
        u32::from(MARK_START),
        u32::from(MARK_END),
    )
}

/// A line from [`snippet_sql`], split at the marks around matching words.
pub fn pieces(line: &str) -> Vec<Piece> {
    let mut pieces = Vec::new();
    let mut matched = false;
    let mut text = String::new();
    for c in line.chars() {
        let mark = match c {
            MARK_START => Some(true),
            MARK_END => Some(false),
            // Lines run together, as they do in search results.
            '\n' | '\t' => {
                if !text.ends_with(' ') {
                    text.push(' ');
                }
                None
            }
            c => {
                text.push(c);
                None
            }
        };
        if let Some(next) = mark {
            if !text.is_empty() {
                pieces.push(Piece {
                    text: std::mem::take(&mut text),
                    matched,
                });
            }
            matched = next;
        }
    }
    if !text.is_empty() {
        pieces.push(Piece { text, matched });
    }
    pieces
}

/// Stops a task when the service stops.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn hash(row: &Row<'_>, index: usize) -> rusqlite::Result<ContentHash> {
    let bytes: Vec<u8> = row.get(index)?;
    bytes.try_into().map(ContentHash).map_err(|_| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Blob,
            "a content hash isn't 32 bytes".into(),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_words_as_words() {
        let words = Words::parse(r#"  tax "Tax return"  AND budg* - "#);
        assert_eq!(words.query(), r#""tax" "Tax return" "AND" "budg*"*"#);
        // A quote with no partner still makes a phrase, and quotes inside
        // a word are doubled, as FTS5 wants.
        assert_eq!(Words::parse(r#"say"hi"#).query(), r#""say" "hi""#);
        assert!(Words::parse(r#" " - * "#).is_empty());
    }

    #[test]
    fn matches_starts_of_words_from_three_letters() {
        assert_eq!(Words::parse("s").query(), r#""s""#);
        assert_eq!(Words::parse("st").query(), r#""st""#);
        assert_eq!(Words::parse("ste").query(), r#""ste"*"#);
        assert_eq!(Words::parse("tax st").query(), r#""tax" "st""#);
        // The index splits "it's" into "it" and "s", so only "s" would
        // match as a start.
        assert_eq!(Words::parse("it's").query(), r#""it's""#);
        assert_eq!(Words::parse("2026-q1").query(), r#""2026-q1""#);
        assert_eq!(Words::parse("2026-qtr").query(), r#""2026-qtr"*"#);
        // Letters count, not bytes or separate accent marks.
        assert_eq!(Words::parse("né").query(), r#""né""#);
        assert_eq!(Words::parse("ne\u{301}e").query(), "\"ne\u{301}e\"*");
        assert_eq!(Words::parse("日本語").query(), r#""日本語"*"#);
    }

    #[test]
    fn finds_words_in_names_ignoring_case_and_accents() {
        let words = Words::parse("resume CAFE");
        assert!(words.in_name("Café Résumé.docx"));
        assert!(!words.in_name("Résumé.docx"));
        assert!(Words::parse(r#""2025 tax""#).in_name("Our 2025 Taxes.pdf"));
        assert!(!Words::parse(r#""tax 2025""#).in_name("Our 2025 Taxes.pdf"));
        assert!(Words::default().in_name("anything"));
    }

    #[test]
    fn keeps_text_without_control_characters() {
        assert_eq!(
            clean("\u{feff}Page one\u{c}Page two\r\n"),
            "Page one Page two \n"
        );
        let long = "é".repeat(MAX_TEXT);
        assert_eq!(clean(&long).len(), MAX_TEXT);
        assert_eq!(lossy(b"Caf\xc3"), "Caf");
        assert_eq!(lossy(b"Caf\xe9 au lait"), "Caf\u{fffd} au lait");
    }

    #[test]
    fn splits_snippets_at_the_marks() {
        let line = "…the \u{1}budget\u{2} for\nthe \u{1}lake\u{2}";
        let pieces = pieces(line);
        let found: Vec<(&str, bool)> = pieces
            .iter()
            .map(|piece| (piece.text.as_str(), piece.matched))
            .collect();
        assert_eq!(
            found,
            [
                ("…the ", false),
                ("budget", true),
                (" for the ", false),
                ("lake", true)
            ]
        );
    }
}
