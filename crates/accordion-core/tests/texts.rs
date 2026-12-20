//! Reading the text inside files, and searching it (decision 20). These run
//! the real sandbox, pdftotext, and LibreOffice, which CI installs.

mod workers;

use std::collections::HashSet;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use accordion_core::db::{Database, Migration, rusqlite};
use accordion_core::events::{Actor, Via};
use accordion_core::identity::{Identity, NewUser};
use accordion_core::storage::{
    ContentHash, Hit, ItemKind, Owner, Place, Search, ShareLevel, Storage,
};
use accordion_core::texts::{self, Piece, Texts, Words};
use accordion_core::thumbnails::{self, Thumbnails};
use accordion_types::{ItemId, Role, UserId};

const LAUNCHER: &str = env!("CARGO_BIN_EXE_accordion-core-sandbox");

struct Server {
    dir: tempfile::TempDir,
    db: Database,
    storage: Storage,
    identity: Identity,
    thumbnails: Thumbnails,
    texts: Texts,
    alex: UserId,
    top: ItemId,
}

async fn start() -> Server {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open(&dir.path().join("accordion.db")).unwrap();
    let identity = Identity::new(db.clone()).await.unwrap();
    let storage = Storage::open(db.clone(), identity.clone(), &dir.path().join("storage"))
        .await
        .unwrap();
    let alex = user(&identity, "alex", Role::Owner).await;
    let top = storage.top_folder(alex).await.unwrap();
    let thumbnails = Thumbnails::open(
        db.clone(),
        storage.clone(),
        dir.path(),
        thumbnails::Tools {
            workers: workers::workers(dir.path()),
            ..thumbnails::Tools::installed(LAUNCHER)
        },
    )
    .await
    .unwrap();
    let texts = open_texts(&db, &storage, &thumbnails, dir.path()).await;
    Server {
        dir,
        db,
        storage,
        identity,
        thumbnails,
        texts,
        alex,
        top,
    }
}

async fn open_texts(
    db: &Database,
    storage: &Storage,
    thumbnails: &Thumbnails,
    dir: &Path,
) -> Texts {
    Texts::open(
        db.clone(),
        storage.clone(),
        thumbnails.clone(),
        dir,
        texts::Tools {
            workers: workers::workers(dir),
            ..texts::Tools::installed(LAUNCHER)
        },
    )
    .await
    .unwrap()
}

async fn user(identity: &Identity, username: &str, role: Role) -> UserId {
    identity
        .create_user(NewUser {
            username: username.into(),
            display_name: username.into(),
            role,
            password: "correct horse".into(),
        })
        .await
        .unwrap()
        .id
}

impl Server {
    /// Saves `contents` as a file in `folder`, and returns its contents'
    /// hash.
    async fn save_in(&self, folder: ItemId, name: &str, contents: &[u8]) -> ContentHash {
        let item = self
            .storage
            .write_file(folder, name, contents)
            .await
            .unwrap();
        let ItemKind::File { blob, .. } = item.kind else {
            panic!("{name} isn't a file");
        };
        blob.hash
    }

    async fn save(&self, name: &str, contents: &[u8]) -> ContentHash {
        self.save_in(self.top, name, contents).await
    }

    /// Saves a file and reads its text now. Returns whether it has text.
    async fn read(&self, name: &str, contents: &[u8]) -> bool {
        let hash = self.save(name, contents).await;
        self.texts.make_now(hash).await.unwrap()
    }

    /// Makes a document with LibreOffice, outside the sandbox, from a flat
    /// OpenDocument file such as "letter.fodt". `to` is the extension to
    /// save as, such as "docx".
    fn document(&self, source: &str, contents: &str, to: &str) -> Vec<u8> {
        let dir = self.dir.path().join("documents");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(source), contents).unwrap();
        let profile = format!(
            "-env:UserInstallation=file://{}",
            self.dir.path().join("libreoffice").display()
        );
        let made = Command::new("soffice")
            .args([&profile, "--headless", "--norestore", "--convert-to", to])
            .arg("--outdir")
            .arg(&dir)
            .arg(dir.join(source))
            .output()
            .unwrap();
        let (stem, _) = source.rsplit_once('.').unwrap();
        let path = dir.join(format!("{stem}.{to}"));
        assert!(
            made.status.success() && path.is_file(),
            "LibreOffice couldn't make {stem}.{to}: {}",
            String::from_utf8_lossy(&made.stderr)
        );
        std::fs::read(path).unwrap()
    }

    /// The names of `user`'s items that `search` finds, in order.
    async fn find(&self, user: UserId, search: Search) -> Vec<String> {
        names(&self.hits(user, search).await)
    }

    async fn hits(&self, user: UserId, search: Search) -> Vec<Hit> {
        self.storage
            .search(
                user,
                Search {
                    limit: 50,
                    ..search
                },
            )
            .await
            .unwrap()
    }

    /// A search for `typed` in names or text, as the search box does.
    async fn anywhere(&self, typed: &str) -> Search {
        let words = Words::parse(typed);
        let matched = self.texts.matching(&words).await.unwrap();
        Search {
            name_or_text: Some((words, matched)),
            ..Search::default()
        }
    }
}

fn names(hits: &[Hit]) -> Vec<String> {
    hits.iter().map(|hit| hit.found.item.name.clone()).collect()
}

/// A letter, as a flat OpenDocument text file LibreOffice reads.
const LETTER: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0"
  xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"
  office:version="1.3" office:mimetype="application/vnd.oasis.opendocument.text">
 <office:body><office:text>
  <text:h text:outline-level="1">Dear Sam</text:h>
  <text:p>The garden needs watering on Tuesdays &amp; Fridays.</text:p>
  <text:p>Love,<text:s/>Alex</text:p>
 </office:text></office:body>
</office:document>"#;

/// A budget, as a flat OpenDocument spreadsheet.
const BUDGET: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0"
  xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0"
  xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"
  office:version="1.3" office:mimetype="application/vnd.oasis.opendocument.spreadsheet">
 <office:body><office:spreadsheet>
  <table:table table:name="Budget">
   <table:table-row>
    <table:table-cell office:value-type="string"><text:p>Groceries</text:p></table:table-cell>
    <table:table-cell office:value-type="float" office:value="120"><text:p>120</text:p></table:table-cell>
   </table:table-row>
   <table:table-row>
    <table:table-cell office:value-type="string"><text:p>Swimming lessons</text:p></table:table-cell>
   </table:table-row>
  </table:table>
 </office:spreadsheet></office:body>
</office:document>"#;

/// Two slides, as a flat OpenDocument presentation.
const SLIDES: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<office:document xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0"
  xmlns:draw="urn:oasis:names:tc:opendocument:xmlns:drawing:1.0"
  xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"
  xmlns:svg="urn:oasis:names:tc:opendocument:xmlns:svg-compatible:1.0"
  office:version="1.3" office:mimetype="application/vnd.oasis.opendocument.presentation">
 <office:body><office:presentation>
  <draw:page draw:name="One">
   <draw:frame svg:x="2cm" svg:y="2cm" svg:width="20cm" svg:height="3cm">
    <draw:text-box><text:p>Family trip</text:p></draw:text-box>
   </draw:frame>
  </draw:page>
  <draw:page draw:name="Two">
   <draw:frame svg:x="2cm" svg:y="2cm" svg:width="20cm" svg:height="3cm">
    <draw:text-box><text:p>The lake cabin</text:p></draw:text-box>
   </draw:frame>
  </draw:page>
 </office:presentation></office:body>
</office:document>"#;

/// A one-page PDF with only a filled square, as a scan has only pictures.
fn picture_pdf() -> Vec<u8> {
    let objects = [
        "<< /Type /Catalog /Pages 2 0 R >>",
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R >>",
        "<< /Length 24 >>\nstream\n100 100 400 400 re f\nendstream",
    ];
    let mut pdf = b"%PDF-1.4\n".to_vec();
    let mut offsets = Vec::new();
    for (index, object) in objects.iter().enumerate() {
        offsets.push(pdf.len());
        pdf.extend_from_slice(format!("{} 0 obj\n{object}\nendobj\n", index + 1).as_bytes());
    }
    let xref = pdf.len();
    pdf.extend_from_slice(
        format!("xref\n0 {}\n0000000000 65535 f \n", objects.len() + 1).as_bytes(),
    );
    for offset in offsets {
        pdf.extend_from_slice(format!("{offset:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n",
            objects.len() + 1
        )
        .as_bytes(),
    );
    pdf
}

#[tokio::test]
async fn reads_the_text_of_each_kind_of_file() {
    let s = start().await;
    assert!(
        s.read("notes.md", "# Café\nPick up the bread.".as_bytes())
            .await
    );
    assert!(
        s.read("letter.pdf", &s.document("letter.fodt", LETTER, "pdf"))
            .await
    );
    for (source, contents, to) in [
        ("letter.fodt", LETTER, "docx"),
        ("letter.fodt", LETTER, "odt"),
        ("budget.fods", BUDGET, "xlsx"),
        ("budget.fods", BUDGET, "ods"),
        ("slides.fodp", SLIDES, "pptx"),
        ("slides.fodp", SLIDES, "odp"),
    ] {
        let (stem, _) = source.rsplit_once('.').unwrap();
        let name = format!("{stem}.{to}");
        assert!(
            s.read(&name, &s.document(source, contents, to)).await,
            "{name}"
        );
    }
    // Pictures, and a PDF with no text in it, have none.
    assert!(!s.read("scan.pdf", &picture_pdf()).await);
    assert!(!s.read("song.mp3", b"ID3\x04\0\0\0\0\0\0").await);

    let find = async |typed: &str| {
        let mut found = s.find(s.alex, s.anywhere(typed).await).await;
        found.sort();
        found
    };
    assert_eq!(find("bread").await, ["notes.md"]);
    // Accents and case are ignored, in names and text.
    assert_eq!(find("CAFE").await, ["notes.md"]);
    assert_eq!(
        find("tuesdays").await,
        ["letter.docx", "letter.odt", "letter.pdf"]
    );
    // Entities are read as the characters they stand for, and a word that
    // starts with what's typed matches.
    assert_eq!(
        find("tuesdays & frid").await,
        ["letter.docx", "letter.odt", "letter.pdf"]
    );
    assert_eq!(find("swimming").await, ["budget.ods", "budget.xlsx"]);
    // Every slide is read.
    assert_eq!(find("cabin").await, ["slides.odp", "slides.pptx"]);
    // Every word has to match.
    assert_eq!(find("garden lake").await, Vec::<String>::new());
    assert_eq!(find("\"lake cabin\"").await, ["slides.odp", "slides.pptx"]);
    assert_eq!(find("\"cabin lake\"").await, Vec::<String>::new());
}

#[tokio::test]
async fn reads_older_office_files_from_their_previews() {
    let s = start().await;
    let hash = s
        .save("letter.doc", &s.document("letter.fodt", LETTER, "doc"))
        .await;
    // It waits for its preview.
    assert!(!s.texts.make_now(hash).await.unwrap());
    assert!(s.thumbnails.make_now(hash).await.unwrap());
    assert!(s.texts.make_now(hash).await.unwrap());
    assert_eq!(
        s.find(s.alex, s.anywhere("garden").await).await,
        ["letter.doc"]
    );
}

#[tokio::test]
async fn keeps_the_first_megabyte_of_text() {
    let s = start().await;
    let mut long = "filler ".repeat(texts::MAX_TEXT / 7);
    long.push_str("treasure");
    assert!(s.read("long.txt", long.as_bytes()).await);
    assert!(s.read("short.txt", b"treasure map").await);
    assert_eq!(
        s.find(s.alex, s.anywhere("treasure").await).await,
        ["short.txt"]
    );
}

#[tokio::test]
async fn reads_only_the_text_of_a_page() {
    let s = start().await;
    // A Docs document: a large picture before its text, and co-editing
    // state in a data block after it, both longer than the text kept.
    let picture = "A".repeat(2 * texts::MAX_TEXT);
    let page = format!(
        "<!DOCTYPE html>\n<html data-accordion-docs=\"1\">\n<head><title>Ignored</title>\
         <style>.marigold{{color:red}}</style></head>\n<body>\n<main>\n\
         <p><img src=\"data:image/png;base64,{picture}\"></p>\n<h1>Spring</h1>\n\
         <p>Plant the tulips &amp; water the garden.</p>\n</main>\n\
         <script type=\"application/x-accordion-docs\">{{\"state\":\"sunflower {picture}\"}}</script>\n\
         </body>\n</html>\n"
    );
    assert!(s.read("Spring.html", page.as_bytes()).await);
    assert_eq!(
        s.find(s.alex, s.anywhere("tulips garden").await).await,
        ["Spring.html"]
    );
    // A fragment someone saved, known as a page by its name.
    assert!(
        s.read(
            "Info.html",
            b"Welcome, <b>friends</b><br>\n<span class=\"warning\">Rules</span>"
        )
        .await
    );
    assert_eq!(
        s.find(s.alex, s.anywhere("friends rules").await).await,
        ["Info.html"]
    );
    for hidden in [
        "marigold",
        "sunflower",
        "ignored",
        "accordion",
        "script",
        "span",
        "warning",
    ] {
        assert!(
            s.find(s.alex, s.anywhere(hidden).await).await.is_empty(),
            "{hidden}"
        );
    }
}

#[tokio::test]
async fn shows_where_the_words_matched() {
    let s = start().await;
    let hash = s
        .save(
            "plans.txt",
            b"We'll drive to the lake on Saturday.\nBring the budget for fuel.",
        )
        .await;
    s.texts.make_now(hash).await.unwrap();
    let words = Words::parse("budget lake");
    let snippets = s.texts.snippets(&words, vec![hash]).await.unwrap();
    let matched: Vec<&str> = snippets[&hash]
        .iter()
        .filter(|piece| piece.matched)
        .map(|piece| piece.text.as_str())
        .collect();
    assert_eq!(matched, ["lake", "budget"]);
    assert!(
        snippets[&hash].contains(&Piece {
            text: " on Saturday. Bring the ".into(),
            matched: false
        }),
        "{:?}",
        snippets[&hash]
    );
    // Contents the words don't match have no line.
    let snippets = s
        .texts
        .snippets(&Words::parse("ocean"), vec![hash])
        .await
        .unwrap();
    assert!(snippets.is_empty());
}

#[tokio::test]
async fn shows_lines_only_for_the_contents_asked_about() {
    let s = start().await;
    let mut hashes = Vec::new();
    for (name, text) in [
        ("a.txt", "The garden needs water."),
        ("b.txt", "A garden party on Sunday."),
        ("c.txt", "Garden tools in the shed."),
        ("d.txt", "Nothing about plants."),
    ] {
        let hash = s.save(name, text.as_bytes()).await;
        s.texts.make_now(hash).await.unwrap();
        hashes.push(hash);
    }
    let unknown = ContentHash([7; 32]);
    let asked = vec![hashes[0], hashes[2], hashes[3], unknown];
    let snippets = s
        .texts
        .snippets(&Words::parse("garden"), asked)
        .await
        .unwrap();
    let mut found: Vec<_> = snippets.keys().map(|hash| hash.0).collect();
    found.sort();
    let mut expected = vec![hashes[0].0, hashes[2].0];
    expected.sort();
    assert_eq!(found, expected);
    assert!(
        snippets[&hashes[2]]
            .iter()
            .any(|piece| piece.matched && piece.text == "Garden")
    );
}

#[tokio::test]
async fn names_come_first_then_the_best_matches() {
    let s = start().await;
    for (name, text) in [
        ("once.txt", "The budget is tight."),
        ("often.txt", "Budget, budget, budget: the budget again."),
        ("Budget 2026.txt", "Nothing to see."),
        ("other.txt", "Nothing at all."),
    ] {
        assert!(s.read(name, text.as_bytes()).await);
    }
    let hits = s.hits(s.alex, s.anywhere("budget").await).await;
    assert_eq!(names(&hits), ["Budget 2026.txt", "often.txt", "once.txt"]);
    assert!(hits[0].by_name && hits[0].text_rank.is_none());
    assert!(!hits[1].by_name && hits[1].text_rank.is_some());
    // Words only in the text, or only in the name.
    let words = Words::parse("budget");
    let text_only = Search {
        text: Some(s.texts.matching(&words).await.unwrap()),
        ..Search::default()
    };
    assert_eq!(s.find(s.alex, text_only).await, ["often.txt", "once.txt"]);
    let name_only = Search {
        name: words,
        ..Search::default()
    };
    assert_eq!(s.find(s.alex, name_only).await, ["Budget 2026.txt"]);
    // FTS5's own words and marks are searched for, not obeyed.
    for typed in [
        "AND",
        "budget OR",
        "NEAR(budget",
        "budget*",
        "^budget",
        "-budget",
    ] {
        s.texts.matching(&Words::parse(typed)).await.unwrap();
    }
    assert_eq!(
        s.find(s.alex, s.anywhere("budget*").await).await,
        ["Budget 2026.txt", "often.txt", "once.txt"]
    );
}

#[tokio::test]
async fn finds_only_what_someone_can_open() {
    let s = start().await;
    let sam = user(&s.identity, "sam", Role::User).await;
    let storage = s.storage.acting_as(Actor::person(s.alex, Via::Web));
    let shared = storage.create_folder(s.top, "Shared").await.unwrap();
    for (folder, name) in [(shared.id, "inside.txt"), (s.top, "private.txt")] {
        let hash = s.save_in(folder, name, b"the secret recipe").await;
        s.texts.make_now(hash).await.unwrap();
    }
    assert_eq!(
        s.find(sam, s.anywhere("recipe").await).await,
        Vec::<String>::new()
    );
    storage
        .share(shared.id, sam, ShareLevel::Viewer, s.alex)
        .await
        .unwrap();
    assert_eq!(
        s.find(sam, s.anywhere("recipe").await).await,
        ["inside.txt"]
    );
    storage.unshare(shared.id, sam, s.alex).await.unwrap();
    assert_eq!(
        s.find(sam, s.anywhere("recipe").await).await,
        Vec::<String>::new()
    );
    // A deleted file drops out at once, though its text is still indexed.
    let mut found = s.find(s.alex, s.anywhere("recipe").await).await;
    found.sort();
    assert_eq!(found, ["inside.txt", "private.txt"]);
    let private = s.storage.children(s.top).await.unwrap();
    let private = private
        .iter()
        .find(|item| item.name == "private.txt")
        .unwrap();
    storage.delete(private.id).await.unwrap();
    assert_eq!(
        s.find(s.alex, s.anywhere("recipe").await).await,
        ["inside.txt"]
    );
}

#[tokio::test]
async fn narrows_by_owner_place_trash_and_sharing() {
    let s = start().await;
    let sam = user(&s.identity, "sam", Role::User).await;
    let kim = user(&s.identity, "kim", Role::User).await;
    let alex_storage = s.storage.acting_as(Actor::person(s.alex, Via::Web));
    let sam_storage = s.storage.acting_as(Actor::person(sam, Via::Web));
    let sam_top = s.storage.top_folder(sam).await.unwrap();
    let trips = alex_storage.create_folder(s.top, "Trips").await.unwrap();
    let lake = alex_storage.create_folder(trips.id, "Lake").await.unwrap();
    s.save_in(lake.id, "lake.jpg", b"x").await;
    s.save_in(s.top, "list.txt", b"x").await;
    s.save_in(s.top, "old.txt", b"y").await;
    s.save_in(sam_top, "sams.jpg", b"z").await;
    alex_storage
        .share(trips.id, kim, ShareLevel::Viewer, s.alex)
        .await
        .unwrap();
    sam_storage
        .share(
            sam_top_child(&s, sam).await,
            s.alex,
            ShareLevel::Viewer,
            sam,
        )
        .await
        .unwrap();
    let gone = s
        .storage
        .children(s.top)
        .await
        .unwrap()
        .into_iter()
        .find(|item| item.name == "old.txt")
        .unwrap();
    alex_storage.delete(gone.id).await.unwrap();

    let find = async |search: Search| {
        let mut found = s.find(s.alex, search).await;
        found.sort();
        found
    };
    assert_eq!(
        find(Search {
            owner: Some(Owner::Others),
            ..Search::default()
        })
        .await,
        ["Sam's", "sams.jpg"]
    );
    assert_eq!(
        find(Search {
            owner: Some(Owner::Person(sam)),
            place: Some(Place::Shared),
            ..Search::default()
        })
        .await,
        ["Sam's", "sams.jpg"]
    );
    assert_eq!(
        find(Search {
            place: Some(Place::MyDrive),
            ..Search::default()
        })
        .await,
        ["Lake", "Trips", "lake.jpg", "list.txt"]
    );
    // A folder includes the folders inside it, but not itself.
    assert_eq!(
        find(Search {
            place: Some(Place::Folder(trips.id)),
            ..Search::default()
        })
        .await,
        ["Lake", "lake.jpg"]
    );
    // Someone can't look inside a folder they can't open.
    assert_eq!(
        s.find(
            sam,
            Search {
                place: Some(Place::Folder(trips.id)),
                ..Search::default()
            }
        )
        .await,
        Vec::<String>::new()
    );
    assert_eq!(
        find(Search {
            trash: true,
            ..Search::default()
        })
        .await,
        ["old.txt"]
    );
    assert_eq!(
        find(Search {
            shared_with: Some(kim),
            ..Search::default()
        })
        .await,
        ["Trips"]
    );
    // Drive's People filter: what the user shared, and for a person, what
    // they own and what the user shared with them.
    assert_eq!(
        find(Search {
            owner: Some(Owner::SharedByMe),
            ..Search::default()
        })
        .await,
        ["Trips"]
    );
    assert_eq!(
        find(Search {
            owner: Some(Owner::Involving(kim)),
            ..Search::default()
        })
        .await,
        ["Trips"]
    );
    assert_eq!(
        find(Search {
            owner: Some(Owner::Involving(sam)),
            ..Search::default()
        })
        .await,
        ["Sam's", "sams.jpg"]
    );
    assert_eq!(
        find(Search {
            among: Some(HashSet::from([lake.id])),
            ..Search::default()
        })
        .await,
        ["Lake"]
    );
}

/// Makes a folder in Sam's drive with a photo in it, to share with Alex.
async fn sam_top_child(s: &Server, sam: UserId) -> ItemId {
    let sam_top = s.storage.top_folder(sam).await.unwrap();
    let folder = s.storage.create_folder(sam_top, "Sam's").await.unwrap();
    let moved = s
        .storage
        .children(sam_top)
        .await
        .unwrap()
        .into_iter()
        .find(|item| item.name == "sams.jpg")
        .unwrap();
    s.storage
        .move_item(moved.id, folder.id, "sams.jpg")
        .await
        .unwrap();
    folder.id
}

#[tokio::test]
async fn reads_new_files_in_the_background_and_again_after_a_restore() {
    let s = start().await;
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(s.texts.clone().run(async move {
        let _ = stopped.wait_for(|&stopped| stopped).await;
    }));
    s.save("chores.txt", b"Feed the goldfish").await;
    let found = async || s.find(s.alex, s.anywhere("goldfish").await).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while found().await.is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the worker didn't read the file"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    worker.await.unwrap();
    assert_eq!(s.texts.status().borrow().waiting, 0);

    // Backups leave the index out, so after a restore it's empty, and every
    // file waits to be read again.
    let hash = hash_of(&s, "chores.txt").await;
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(
            s.dir
                .path()
                .join("cache")
                .join(format!("search.db{suffix}")),
        );
    }
    let texts = open_texts(&s.db, &s.storage, &s.thumbnails, s.dir.path()).await;
    let words = Words::parse("goldfish");
    assert!(texts.matching(&words).await.unwrap().rank(hash).is_none());
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(texts.clone().run(async move {
        let _ = stopped.wait_for(|&stopped| stopped).await;
    }));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while texts.matching(&words).await.unwrap().rank(hash).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the worker didn't read the file again"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    worker.await.unwrap();
}

async fn hash_of(s: &Server, name: &str) -> ContentHash {
    let item = s
        .storage
        .children(s.top)
        .await
        .unwrap()
        .into_iter()
        .find(|item| item.name == name)
        .unwrap();
    let ItemKind::File { blob, .. } = item.kind else {
        panic!("{name} isn't a file");
    };
    blob.hash
}

/// A picture of three lines of words, as a scanner or a phone's camera
/// makes one, from libvips outside the sandbox: black words on white with
/// a margin, as PNG and JPEG, with its width and height.
fn words_picture(dir: &Path) -> (Vec<u8>, Vec<u8>, u32, u32) {
    let run = |args: &[&str]| {
        let made = Command::new("vips").args(args).output().unwrap();
        assert!(
            made.status.success(),
            "libvips couldn't make the picture: {}",
            String::from_utf8_lossy(&made.stderr)
        );
    };
    let path = |name: &str| dir.join(name).to_str().unwrap().to_owned();
    run(&[
        "text",
        &path("ink.v"),
        "Invoice 2026\nLake house budget for the Rivera family\nTotal due: 1,245.50",
        "--dpi",
        "300",
    ]);
    run(&["invert", &path("ink.v"), &path("paper.v")]);
    let size = |field: &str| -> u32 {
        let out = Command::new("vipsheader")
            .args(["-f", field, &path("paper.v")])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout).trim().parse().unwrap()
    };
    let (width, height) = (size("width") + 200, size("height") + 200);
    run(&[
        "embed",
        &path("paper.v"),
        &path("words.png"),
        "100",
        "100",
        &width.to_string(),
        &height.to_string(),
        "--extend",
        "white",
    ]);
    run(&["copy", &path("words.png"), &path("words.jpg")]);
    (
        std::fs::read(dir.join("words.png")).unwrap(),
        std::fs::read(dir.join("words.jpg")).unwrap(),
        width,
        height,
    )
}

/// A PDF of `pages` pages that are only the gray JPEG `jpeg`, as a
/// scanner makes one.
fn scan_pdf(jpeg: &[u8], width: u32, height: u32, pages: usize) -> Vec<u8> {
    let mut objects: Vec<Vec<u8>> = vec![
        b"<< /Type /Catalog /Pages 2 0 R >>".to_vec(),
        format!(
            "<< /Type /Pages /Kids [{}] /Count {pages} >>",
            (0..pages)
                .map(|page| format!("{} 0 R", 3 + page * 3))
                .collect::<Vec<_>>()
                .join(" ")
        )
        .into_bytes(),
    ];
    let shown = 540.0 * f64::from(height) / f64::from(width);
    for page in 0..pages {
        let first = 3 + page * 3;
        let content = format!("q 540 0 0 {shown:.2} 36 600 cm /Scan Do Q");
        objects.push(
            format!(
                "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] \
                 /Resources << /XObject << /Scan {} 0 R >> >> /Contents {} 0 R >>",
                first + 2,
                first + 1
            )
            .into_bytes(),
        );
        objects.push(
            format!(
                "<< /Length {} >>\nstream\n{content}\nendstream",
                content.len()
            )
            .into_bytes(),
        );
        let mut image = format!(
            "<< /Type /XObject /Subtype /Image /Width {width} /Height {height} \
             /ColorSpace /DeviceGray /BitsPerComponent 8 /Filter /DCTDecode /Length {} >>\nstream\n",
            jpeg.len()
        )
        .into_bytes();
        image.extend_from_slice(jpeg);
        image.extend_from_slice(b"\nendstream");
        objects.push(image);
    }
    let mut pdf = b"%PDF-1.4\n".to_vec();
    let mut offsets = Vec::new();
    for (index, object) in objects.iter().enumerate() {
        offsets.push(pdf.len());
        pdf.extend_from_slice(format!("{} 0 obj\n", index + 1).as_bytes());
        pdf.extend_from_slice(object);
        pdf.extend_from_slice(b"\nendobj\n");
    }
    let xref = pdf.len();
    pdf.extend_from_slice(
        format!("xref\n0 {}\n0000000000 65535 f \n", objects.len() + 1).as_bytes(),
    );
    for offset in offsets {
        pdf.extend_from_slice(format!("{offset:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n",
            objects.len() + 1
        )
        .as_bytes(),
    );
    pdf
}

/// A photo with no words in it: blurred noise, like sky or sand.
fn wordless_photo(dir: &Path) -> Vec<u8> {
    let path = |name: &str| dir.join(name).to_str().unwrap().to_owned();
    for args in [
        vec![
            "gaussnoise",
            &path("noise.v"),
            "1600",
            "1200",
            "--sigma",
            "40",
            // The same noise every run: random noise now and then holds
            // something Tesseract reads as a word.
            "--seed",
            "1",
        ],
        vec!["gaussblur", &path("noise.v"), &path("sky.jpg"), "6"],
    ] {
        let made = Command::new("vips").args(&args).output().unwrap();
        assert!(made.status.success());
    }
    std::fs::read(dir.join("sky.jpg")).unwrap()
}

/// Runs the worker until `done` says what it's waiting for has happened.
async fn run_until<F: AsyncFn() -> bool>(texts: &Texts, what: &str, done: F) {
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(texts.clone().run(async move {
        let _ = stopped.wait_for(|&stopped| stopped).await;
    }));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    while !done().await {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop.send(true).unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn reads_the_words_in_scans_and_pictures() {
    let s = start().await;
    let (png, jpeg, width, height) = words_picture(s.dir.path());
    let receipt = s.save("receipt.png", &png).await;
    // Saved first, so it's read last: newer files come first.
    s.save("scan.pdf", &scan_pdf(&jpeg, width, height, 2)).await;
    let sky = s.save("sky.jpg", &wordless_photo(s.dir.path())).await;
    let notes = s.save("notes.txt", b"Rivera family notes").await;
    // Read without OCR, they're waiting for it.
    assert!(!s.texts.make_now(receipt).await.unwrap());

    run_until(&s.texts, "OCR didn't read the scans", async || {
        s.texts.ocr_status().borrow().waiting == 0
            && s.find(s.alex, s.anywhere("Rivera budget").await)
                .await
                .len()
                == 2
    })
    .await;
    let mut found = s.find(s.alex, s.anywhere("Rivera budget").await).await;
    found.sort();
    assert_eq!(found, ["receipt.png", "scan.pdf"]);
    // A photo with no words has none, rather than made-up ones.
    let words = s.texts.recognized(sky).await.unwrap();
    assert_eq!(words, None);

    // OCR's words are there to copy, a text file's aren't: they're its own.
    let words = s.texts.recognized(receipt).await.unwrap().unwrap();
    assert!(
        words.contains("Lake house budget for the Rivera family"),
        "{words}"
    );
    assert_eq!(s.texts.recognized(notes).await.unwrap(), None);
    let scan = hash_of(&s, "scan.pdf").await;
    let words = s.texts.recognized(scan).await.unwrap().unwrap();
    // Both pages, a paragraph apart.
    assert_eq!(words.matches("Invoice 2026").count(), 2, "{words}");
    assert_eq!(s.texts.status().borrow().waiting, 0);
}

/// Downloads a file that isn't the language asked for.
struct WrongFile;

impl accordion_core::transcripts::Download for WrongFile {
    fn download<'a>(
        &'a self,
        _url: &'a str,
        to: &'a Path,
        _limit: u64,
        _progress: &'a (dyn Fn(u64) + Send + Sync),
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<[u8; 32], String>> + Send + 'a>> {
        Box::pin(async move {
            use sha2::Digest;
            std::fs::write(to, b"not a language").map_err(|err| err.to_string())?;
            Ok(sha2::Sha256::digest(b"not a language").into())
        })
    }
}

#[tokio::test]
async fn reads_again_in_new_languages_and_keeps_only_the_right_files() {
    let s = start().await;
    let (png, ..) = words_picture(s.dir.path());
    let receipt = s.save("receipt.png", &png).await;
    run_until(&s.texts, "OCR didn't read the picture", async || {
        s.texts.recognized(receipt).await.unwrap().is_some()
    })
    .await;
    let ocr = s.dir.path().join("cache").join("ocr");
    assert!(ocr.join("eng.traineddata").is_file());

    let texts = Texts::open(
        s.db.clone(),
        s.storage.clone(),
        s.thumbnails.clone(),
        s.dir.path(),
        texts::Tools {
            workers: workers::workers(s.dir.path()),
            download: Some(std::sync::Arc::new(WrongFile)),
            ..texts::Tools::installed(LAUNCHER)
        },
    )
    .await
    .unwrap();
    for (languages, refused) in [
        (vec!["xx"], "doesn't know the language"),
        (vec![], "at least one"),
        (vec!["eng", "fra", "deu", "spa", "ita", "por"], "at most 5"),
    ] {
        let err = texts.set_ocr(true, &languages).await.unwrap_err();
        assert!(err.to_string().contains(refused), "{err}");
    }
    texts.set_ocr(true, &["eng", "fra"]).await.unwrap();
    // The picture waits to be read in both, and its words stay meanwhile.
    assert_eq!(texts.ocr_status().borrow().waiting, 1);
    let words = Words::parse("Rivera");
    assert!(
        texts
            .matching(&words)
            .await
            .unwrap()
            .rank(receipt)
            .is_some()
    );
    let mut status = texts.ocr_status();
    let failed = status
        .wait_for(|status| matches!(status.state, texts::OcrState::Failed(_)))
        .await
        .unwrap()
        .clone();
    let texts::OcrState::Failed(problem) = failed.state else {
        unreachable!()
    };
    assert!(
        problem.contains("isn't the file Accordion expects"),
        "{problem}"
    );
    assert!(!ocr.join("fra.traineddata").exists());
    assert!(!ocr.join("fra.traineddata.part").exists());

    // Back to English reads nothing again; off removes the languages.
    texts.set_ocr(true, &["eng"]).await.unwrap();
    assert_eq!(texts.ocr_status().borrow().waiting, 0);
    texts.set_ocr(false, &["eng"]).await.unwrap();
    assert_eq!(texts.ocr_status().borrow().state, texts::OcrState::Off);
    assert_eq!(std::fs::read_dir(&ocr).unwrap().count(), 0);
    // And the setting is kept.
    let again = open_texts(&s.db, &s.storage, &s.thumbnails, s.dir.path()).await;
    assert!(!again.ocr_status().borrow().on);
}

/// A module's own index, such as Mail's.
static NOTES: &[Migration] = &[Migration {
    version: 1,
    name: "Create the index",
    sql: "CREATE VIRTUAL TABLE words USING fts5 (text)",
}];

#[tokio::test(flavor = "multi_thread")]
async fn modules_have_indexes_of_their_own() {
    let s = start().await;
    let index = s.texts.module_index("notes", NOTES).await.unwrap();
    index
        .write(|tx| {
            tx.execute(
                "INSERT INTO words (text) VALUES ('Milk, eggs, and bread')",
                [],
            )
        })
        .await
        .unwrap();
    let found = |typed: &str| {
        let query = Words::parse(typed).query();
        index.read(move |conn| {
            conn.prepare(&format!(
                "SELECT {} FROM words WHERE words MATCH ?1",
                texts::snippet_sql("words", 0)
            ))?
            .query_map([query], |row| row.get::<_, String>(0))?
            .map(|line| line.map(|line| texts::pieces(&line)))
            .collect::<Result<Vec<_>, rusqlite::Error>>()
        })
    };
    let lines = found("egg").await.unwrap();
    let matched: Vec<_> = lines[0].iter().filter(|piece| piece.matched).collect();
    assert_eq!(matched[0].text, "eggs");
    assert!(found("jam").await.unwrap().is_empty());

    // It's the module's to fill again, so a damaged one is only emptied.
    let path = s.dir.path().join("cache/tasks-search.db");
    std::fs::write(
        &path,
        b"not a database, but long enough to look at".repeat(40),
    )
    .unwrap();
    let index = s.texts.module_index("tasks", NOTES).await.unwrap();
    let rows: i64 = index
        .read(|conn| conn.query_row("SELECT count(*) FROM words", [], |row| row.get(0)))
        .await
        .map_err(|err: rusqlite::Error| err)
        .unwrap();
    assert_eq!(rows, 0);
}
