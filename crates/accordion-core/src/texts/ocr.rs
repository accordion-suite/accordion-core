//! Reading the words in scans and pictures (decision 42 in the `accordion`
//! repo's `docs/decisions`), so search finds them.
//!
//! Files with no text of their own, pictures and PDFs that are only
//! pictures of pages, wait in a queue of their own behind the files whose
//! text is read straight from them, since reading words in a picture takes
//! a second or more. Tesseract reads them in the sandbox: libvips first
//! turns a picture upright as PNG at most [`OCR_SIZE`] pixels on its longer
//! side, or poppler draws each page of a PDF, so Tesseract only ever reads
//! pictures Accordion made. Words Tesseract isn't sure of are left out, so
//! a photo of a beach doesn't fill the index with made-up words.
//!
//! OCR is on wherever Tesseract is installed, in the languages an admin
//! chooses, English until then. Each language is a file in `cache/ocr/`,
//! which backups leave out: copied from Tesseract's own folder when the
//! system has the same file, as it has English, and otherwise downloaded
//! from Accordion's release through the server's [`Download`], since core
//! makes no connections of its own. Each file is checked against the hash
//! this program knows. Turning OCR off removes them.

use std::ffi::OsString;
use std::io::{self, Read};
use std::path::Path;
use std::sync::atomic::Ordering;

use rusqlite::OptionalExtension;
use sha2::{Digest, Sha256};

use super::{Error, Outcome, Texts, hash, lossy};
use crate::storage::ContentHash;
use crate::thumbnails::{self, Kind};
use accordion_sandbox::{Job, Limits};
use std::time::Duration;

/// A language Tesseract reads, from its `tessdata_fast` models, which are
/// Apache-licensed.
#[derive(Debug, PartialEq, Eq)]
pub struct Language {
    /// Tesseract's name for it, such as `eng` or `chi_sim`.
    pub code: &'static str,
    /// The size of its file, in bytes.
    pub size: u64,
    /// Its SHA-256, in hex.
    sha256: &'static str,
}

impl Language {
    fn file_name(&self) -> String {
        format!("{}.traineddata", self.code)
    }
}

/// The language a server reads until an admin chooses.
pub const DEFAULT_LANGUAGE: &str = "eng";

/// The most languages read at once. Each one makes reading slower.
pub const MAX_LANGUAGES: usize = 5;

/// Where Accordion's release keeps the language files, from
/// `github.com/tesseract-ocr/tessdata_fast` at commit `8741641`.
pub const LANGUAGES_URL: &str =
    "https://github.com/accordion-suite/accordion/releases/download/ocr-languages-1";

/// The longer side of the picture Tesseract reads, in pixels: a Letter
/// page at 300 dots per inch.
pub const OCR_SIZE: u32 = 3300;

/// The most pages of a PDF read. Later pages' words aren't searched.
pub const OCR_PAGES: u32 = 100;

/// How sure Tesseract has to be of a word, out of 100, to keep it.
const MIN_CONFIDENCE: f32 = 60.0;

/// What libvips and poppler may use to make the picture Tesseract reads.
const PICTURE_LIMITS: Limits = Limits {
    memory: 1024 * 1024 * 1024,
    cpu: Duration::from_secs(30),
    time: Duration::from_secs(60),
    output: 64 * 1024 * 1024,
};

/// What Tesseract may use for each picture or page.
const TESSERACT_LIMITS: Limits = Limits {
    memory: 1024 * 1024 * 1024,
    cpu: Duration::from_secs(120),
    // Waiting at low priority behind people's requests takes time too.
    time: Duration::from_secs(5 * 60),
    output: 16 * 1024 * 1024,
};

/// What `pdfinfo` may use to count a PDF's pages.
const INFO_LIMITS: Limits = Limits {
    memory: 512 * 1024 * 1024,
    cpu: Duration::from_secs(30),
    time: Duration::from_secs(60),
    output: 64 * 1024,
};

/// Why a picture a browser can't show, such as a HEIC photo, isn't read
/// yet: its words are read from the large picture the viewer shows of it.
pub(super) const NO_PICTURE: &str = "waiting for the picture's preview";

/// Every language an admin can choose, by code.
pub static LANGUAGES: &[Language] = &[
    Language {
        code: "afr",
        size: 2652786,
        sha256: "126d480bfae95be2a911ed4916465e27bde75fea2da631e21b96762e5f239646",
    },
    Language {
        code: "amh",
        size: 5470094,
        sha256: "3ec3311833a108e07d58a1152b00c0cf1848752e4f85769d46e8ca2b718a2ccc",
    },
    Language {
        code: "ara",
        size: 1432056,
        sha256: "e3206d3dc87fd50c24a0fb9f01838615911d25168f4e64415244b67d2bb3e729",
    },
    Language {
        code: "asm",
        size: 2045427,
        sha256: "299c7f6135ac72ca4820d4c39e3cf65b32b24127fc78c4938d11153adbb9fa77",
    },
    Language {
        code: "aze",
        size: 3524799,
        sha256: "a365310848aecb739f19369cb3831d4660fcd9345d798e91a3042455f9ccc9f0",
    },
    Language {
        code: "aze_cyrl",
        size: 1943672,
        sha256: "2e96ab67817819e14a3a2d6250261130457c8e78dde3077841ab391fe003551c",
    },
    Language {
        code: "bel",
        size: 3692098,
        sha256: "9c6668a0b202f3dcfe074b64620d108e1902ca7498a40b5a11b4a3da6112d58f",
    },
    Language {
        code: "ben",
        size: 855841,
        sha256: "31163084c279aaebd376216f0c3d5c17ad4b5fee8db49dae79c20000b5de5964",
    },
    Language {
        code: "bod",
        size: 1966440,
        sha256: "1aab1db8dae337dfc8fa0f94a1c137c47e4c7857c3e6b30093ec726cef912a0b",
    },
    Language {
        code: "bos",
        size: 2498242,
        sha256: "6cc8cc87cf1afbfa6a41febb725dbadb14bed96a46685906440a6eb8a7892f04",
    },
    Language {
        code: "bre",
        size: 6335007,
        sha256: "db8b31f76b986d63b82dfff9e84e252bf5f7dc53d9128167aaab18b3ec96dd49",
    },
    Language {
        code: "bul",
        size: 1675212,
        sha256: "aebc9b0fcc8cfaf8a9f38a02bb7b85052bd850744696a2c11cf0081820e5b21e",
    },
    Language {
        code: "cat",
        size: 1146012,
        sha256: "250db73cd5b380d2798581295dc12f20d0828cdb335a65d833d12dfdbf57117d",
    },
    Language {
        code: "ceb",
        size: 716214,
        sha256: "346a39de801495c93ece6656d018d7d19d298af7db42d82ebae99dfe8ee14961",
    },
    Language {
        code: "ces",
        size: 3795684,
        sha256: "934bcaf97ef3348413263331131c9fa7f55f30db333c711929c124fb635f7e1b",
    },
    Language {
        code: "chi_sim",
        size: 2469156,
        sha256: "a5fcb6f0db1e1d6d8522f39db4e848f05984669172e584e8d76b6b3141e1f730",
    },
    Language {
        code: "chi_sim_vert",
        size: 1927902,
        sha256: "20590de84725bab69cde93bd6e8ed360a13cc5421a7e7364ddeb93e9af53d6da",
    },
    Language {
        code: "chi_tra",
        size: 2366642,
        sha256: "529c5b5797d64b126065cd55f2bb4c7fd7b15790798091b1ff259941a829330b",
    },
    Language {
        code: "chi_tra_vert",
        size: 1824756,
        sha256: "1df02a4b210e5c217b783819538b63e9dfe6904e2b5e53b62664f1b9f7a989d0",
    },
    Language {
        code: "chr",
        size: 374944,
        sha256: "a4da60d844ebb9dbaeb8843a92290083c1fd275b167fc9c9686d790ccd311fab",
    },
    Language {
        code: "cos",
        size: 2299099,
        sha256: "018952d1b4b3d4fd6ee5ebbacf90603c9cef6221951359937c274fe1f190f8d3",
    },
    Language {
        code: "cym",
        size: 2208919,
        sha256: "7f6ee3374749645a7c92dfe773f5c3d6492194d371712ecfd775edc53c363fb4",
    },
    Language {
        code: "dan",
        size: 2580059,
        sha256: "acb1fd074487a31d1294fcdfd7d7c673467ffd8aeacb2ccd61ebcbf04eb4e2fa",
    },
    Language {
        code: "deu",
        size: 1525436,
        sha256: "19d219bbb6672c869d20a9636c6816a81eb9a71796cb93ebe0cb1530e2cdb22d",
    },
    Language {
        code: "deu_latf",
        size: 6423052,
        sha256: "7cd1b541e9d3884b9546a7d292c4f349cdb45ff646b4b43166dfc5099a8ad1a1",
    },
    Language {
        code: "div",
        size: 1774535,
        sha256: "06051412588963b34b663cc59a468dbf10753329f015ccd574ee711e8c6b84c3",
    },
    Language {
        code: "dzo",
        size: 449596,
        sha256: "364d244fad3f8d4438c9f7ee7642b9b876a4620cf76c0115619b979d6bfef1fa",
    },
    Language {
        code: "ell",
        size: 1419514,
        sha256: "4fba8a0b461038d51f1c20d043d4f2ac38c4e778f1b90830847f7bd8fa3ba726",
    },
    Language {
        code: "eng",
        size: 4113088,
        sha256: "7d4322bd2a7749724879683fc3912cb542f19906c83bcc1a52132556427170b2",
    },
    Language {
        code: "enm",
        size: 3101551,
        sha256: "d312ab5aafc9f99a78082c75e035b0873d2da6cb6d95cde03e219c1b26750034",
    },
    Language {
        code: "epo",
        size: 4728393,
        sha256: "71181a6a07af3812aeedfa1aa993623424f4b8a6aac3e271b36ec11774e674d9",
    },
    Language {
        code: "est",
        size: 4458101,
        sha256: "515d4a773682b286369511e83fe412bcff16a92a886f99c761c1d760a7e30456",
    },
    Language {
        code: "eus",
        size: 5175921,
        sha256: "40e7418296c355d9fd9ca843d115c51e740089e576e887443e61704823cd6624",
    },
    Language {
        code: "fao",
        size: 3439772,
        sha256: "0ed46203c283c952b7de0530d1c6e6ac9a25a79773fb89cadd149275ffea9a80",
    },
    Language {
        code: "fas",
        size: 431500,
        sha256: "db1c0a91208aff00d3cf1ed2c1d23f76419afd5f024688b4f71adc3f2ce4a505",
    },
    Language {
        code: "fil",
        size: 1841715,
        sha256: "2b17f68014ab44b88b5e2334ebcd0ce0090d9af7c6fbef6fab22e0bbd9a934dd",
    },
    Language {
        code: "fin",
        size: 7865732,
        sha256: "61a04cd62b507c3d9ae0e1cda399e6715ebf49dea9df47897c8acdcd3bd3e13c",
    },
    Language {
        code: "fra",
        size: 1130365,
        sha256: "ced037562e8c80c13122dece28dd477d399af80911a28791a66a63ac1e3445ca",
    },
    Language {
        code: "frm",
        size: 2024948,
        sha256: "3fe6eed7108136a85dbbf53baf23d9fb435afe1262323f5fba7711b6c6048728",
    },
    Language {
        code: "fry",
        size: 1906018,
        sha256: "7c9dbc47ef3848e33b623d1b927dd4d998ed39ff750fbc0f14aeb0f627b5da15",
    },
    Language {
        code: "gla",
        size: 3068307,
        sha256: "cb7b206d9f56b601d1666683ea8a516c8bb9c04362dbb874fc9665b339b72adf",
    },
    Language {
        code: "gle",
        size: 1181824,
        sha256: "2fe9ba6119aac7e2a20d6cfb69ed91afe9520f41bc7e3a903f84280f2663858d",
    },
    Language {
        code: "glg",
        size: 2554555,
        sha256: "7947619c5544d86849f563bd737ad90dbea9f5319fbd838c4747a7a1cd40b260",
    },
    Language {
        code: "grc",
        size: 2246328,
        sha256: "57b735557eeb67503803cf9f99786dd0b62417931352601952a0b1a23b6c4759",
    },
    Language {
        code: "guj",
        size: 1418394,
        sha256: "fa69658614b4946a9afae8853d67e0689838803dfa3d12c2e35ec53ee6f8df34",
    },
    Language {
        code: "hat",
        size: 1976902,
        sha256: "842e489a0e0eb12c72b5cb12e9e6624aae5928de1d097d76445474c263ce8b5a",
    },
    Language {
        code: "heb",
        size: 961404,
        sha256: "11f9e43ab227f786352a50f75c94c2e9906f1baba86d93276da19da7ce0904db",
    },
    Language {
        code: "hin",
        size: 1122751,
        sha256: "4c73ffc59d497c186b19d1e90f5d721d678ea6b2e277b719bee4e2af12271825",
    },
    Language {
        code: "hrv",
        size: 4103348,
        sha256: "9e515d9832ce259dbab550b1cc6b998f8b929faf2edacaaca981b05adb130571",
    },
    Language {
        code: "hun",
        size: 5296273,
        sha256: "35067e7cfe102dcdc953f9a758fdfaa6296b17a1ee6d874ee780fa306430b9fb",
    },
    Language {
        code: "hye",
        size: 3463717,
        sha256: "b701d0d95799a716143dedb0197504e56f27a1bb133d6607ff5778c6988cb67c",
    },
    Language {
        code: "iku",
        size: 2802266,
        sha256: "81ef16ee0fa0a3548c8a2d1ff10786e3278b6720e51cefd9a81a506f52660223",
    },
    Language {
        code: "ind",
        size: 1122661,
        sha256: "69786901da87ab8766c1ea7fbb10b28f2110c14da3f6c8f2735df131fba95d88",
    },
    Language {
        code: "isl",
        size: 2278973,
        sha256: "5ec828c363f3f0062c3caf08216677cf5f3c0c981b05fab445123a16b98f10a9",
    },
    Language {
        code: "ita",
        size: 2701314,
        sha256: "b8f89e1e785118dac4d51ae042c029a64edb5c3ee42ef73027a6d412748d8827",
    },
    Language {
        code: "ita_old",
        size: 3286123,
        sha256: "ee85de25acf70d5eeefdb3012424814a18ab368183099cc2c3f2fe2d3dce3b02",
    },
    Language {
        code: "jav",
        size: 2982741,
        sha256: "46107b6bed3bf2d9617e5e192e52524e368242543fead1a7175c363dddd400f2",
    },
    Language {
        code: "jpn",
        size: 2471260,
        sha256: "1f5de9236d2e85f5fdf4b3c500f2d4926f8d9449f28f5394472d9e8d83b91b4d",
    },
    Language {
        code: "jpn_vert",
        size: 3037480,
        sha256: "bf1e2640954691797e2dc14f38533e601b59ee37958698ae0f0b81dc6f09c71b",
    },
    Language {
        code: "kan",
        size: 3608331,
        sha256: "bd31e6b6ae93271e3bcf5383d306d8eefbb91542937cd6d735a5930c970e61d8",
    },
    Language {
        code: "kat",
        size: 2524769,
        sha256: "557abb6f1c68bc1b286f1bdd00bb6b82f85a427a91899807dab6c2f6c7986731",
    },
    Language {
        code: "kat_old",
        size: 423167,
        sha256: "7b77290303d5d88db6adc5b679d1eb876e3c62f64c8999e919bcb4608af379bc",
    },
    Language {
        code: "kaz",
        size: 4734644,
        sha256: "fcc01eed3815a42b9c6321c4c9d3606f39b166cbf95ade98b7d8d12063eae53d",
    },
    Language {
        code: "khm",
        size: 1446926,
        sha256: "47f110575341b322052f3becbefee61a3ecf1ef549352b5d4d33d28afe30d099",
    },
    Language {
        code: "kir",
        size: 9928497,
        sha256: "9777956300900b528d26932cf80693f95e75143433fb851d567194bcc38a31ae",
    },
    Language {
        code: "kmr",
        size: 3568615,
        sha256: "a3ef2daa828399ca8d6ae69edfa21ed21aa5abb3f868e2024d3235406312e7b6",
    },
    Language {
        code: "kor",
        size: 1677415,
        sha256: "6b85e11d9bbf07863b97b3523b1b112844c43e713df8b66418a081fd1060b3b2",
    },
    Language {
        code: "kor_vert",
        size: 1113715,
        sha256: "c28f19dee36927baba5215fb793a3c00fff3ef2cfbcaa100122401d8f4374869",
    },
    Language {
        code: "lao",
        size: 6386744,
        sha256: "20124962e93e68121e02c49a949d1f9df5db87dd62e5e4aa578362ca532444f8",
    },
    Language {
        code: "lat",
        size: 3187463,
        sha256: "3859d8ba60404f4b79830622625bbc76fb4ee2808eac1ad360ffa77f0a533328",
    },
    Language {
        code: "lav",
        size: 2717247,
        sha256: "7d9eaf22254b381f18b806cd6cb647862a397a7221adbce3e22cc421793a8847",
    },
    Language {
        code: "lit",
        size: 3154896,
        sha256: "1e383df5b055583bc01cb5764ecdf74c540753f2cb3f8205e7105361da4bc989",
    },
    Language {
        code: "ltz",
        size: 2606426,
        sha256: "5516a78efa30c050da7eb0727fec3de59670c19735c00678a67fdad98e4b3ec1",
    },
    Language {
        code: "mal",
        size: 5275996,
        sha256: "bd05cbf1b197e7810d2903419aedb06f9ef77bfedf50b358673c1d18d707cdb4",
    },
    Language {
        code: "mar",
        size: 2118233,
        sha256: "0ba3f2d116972e72fe9e176bc84c38e81dfb6670f4ed1f7f6c8e16a27da7cb61",
    },
    Language {
        code: "mkd",
        size: 1600188,
        sha256: "58622bf154830fa62103359938564aeb8112b929759e22a48224f3ecfaac34c6",
    },
    Language {
        code: "mlt",
        size: 2308796,
        sha256: "3040b443d5d49e4183da0eaaf58d1033c3a616153d35d2342a56777f9bbb31c7",
    },
    Language {
        code: "mon",
        size: 2137042,
        sha256: "a151a3806d61ac43619cd383896d551ba5c3b07388ffec6fc83c8c604d677570",
    },
    Language {
        code: "mri",
        size: 862973,
        sha256: "8552be985e8fa0210d6d815d736151d645089b590a56f2d92391fb864e8bf9c9",
    },
    Language {
        code: "msa",
        size: 1747801,
        sha256: "e41a3e5febfec50c90371eb1cbb17a48b10cad387900e3420b1f134c1b766cba",
    },
    Language {
        code: "mya",
        size: 4640561,
        sha256: "02aa6c25cfe9e583fa7b5d4131eac948f962308983f0f397df077dea58212b03",
    },
    Language {
        code: "nep",
        size: 1002911,
        sha256: "280ba9450b4f21afbf5985e0de87857b75a972577c50ef0603c141ddde4f1cb8",
    },
    Language {
        code: "nld",
        size: 6050296,
        sha256: "ced0e5e046a84c908a6aa7accbef9a232c4a5d9a8276691b81c6ee64d02963f6",
    },
    Language {
        code: "nor",
        size: 3610079,
        sha256: "0451eb4f8049ae78196806bf878a389a2f40f1386fe038568cf4441226ba6ef2",
    },
    Language {
        code: "oci",
        size: 6322087,
        sha256: "747b9be4c5b80b4c730ce4f426a3b85060a1bb0de54cd566fcbdcb7f407940c9",
    },
    Language {
        code: "ori",
        size: 1480066,
        sha256: "36f3135e61d501a3acfad41f5fe60b8e791274fff4c5375c969fdcca980cdbac",
    },
    Language {
        code: "pan",
        size: 497721,
        sha256: "1ec0907fc3534065ea9ae190c6bb7ec9e5c74fd9d2fa996aaec7407f11ad8131",
    },
    Language {
        code: "pol",
        size: 4765518,
        sha256: "c4476cdbc0e33d898d32345122b7be1cbf85ace15f920f06c7714756e1ef79b2",
    },
    Language {
        code: "por",
        size: 1982756,
        sha256: "c4932b937207a9514b7514d518b931a99938c02a28a5a5a553f8599ed58b7deb",
    },
    Language {
        code: "pus",
        size: 1772087,
        sha256: "f15550bfe3a20ca781cf5afb7b2af6ee769c6521cf4bb990848e72856b484600",
    },
    Language {
        code: "que",
        size: 5026336,
        sha256: "9a3f78b010254ae237a7ca89e65e6d0c349221e437ac1575df1877e63a76bf57",
    },
    Language {
        code: "ron",
        size: 2376323,
        sha256: "9adfde6b51ba4b97efd10ea37c3070fd3fc2bad7815e81f5c3c198cd96216cc9",
    },
    Language {
        code: "rus",
        size: 3861738,
        sha256: "e16e5e036cce1d9ec2b00063cf8b54472625b9e14d893a169e2b0dedeb4df225",
    },
    Language {
        code: "san",
        size: 12404677,
        sha256: "a399958921c64e7d2319369ade1e74b4db2577744ac5bfeabd16663cf743b91c",
    },
    Language {
        code: "sin",
        size: 1727413,
        sha256: "bc75c6df2375a30c9f7e759fa7d4b58ae3ecf9ce72668a702d01acb13e551422",
    },
    Language {
        code: "slk",
        size: 4427661,
        sha256: "fbcc400a9c74c6a13d922fcb1211b655d1b165387b675ed75cd2dbd756b974a5",
    },
    Language {
        code: "slv",
        size: 3003829,
        sha256: "b937632c17ce5fdf20535d25feec044da10a0c4c8234f4302d5606fd671cf60d",
    },
    Language {
        code: "snd",
        size: 1694035,
        sha256: "f25cae3b325b0a6dc4dd5d8aeb3ac40b129a18bdd92666317022ee198f7878a7",
    },
    Language {
        code: "spa",
        size: 2294433,
        sha256: "6f2e04d02774a18f01bed44b1111f2cd7f3ba7ac9dc4373cd3f898a40ea6b464",
    },
    Language {
        code: "spa_old",
        size: 2894755,
        sha256: "11d89a6763ff134ef8f7e41b995974d36fba5d1a807156d3202d7bf991bb1823",
    },
    Language {
        code: "sqi",
        size: 1874705,
        sha256: "1d89621d9afe8ddf35b403ecf8951edea52c3a960d241f287b1a7b2c5ba8daac",
    },
    Language {
        code: "srp",
        size: 2149931,
        sha256: "aa41ae3d9cc705e60d398ab38a5c3cc8b772c0d420c7d4f0859beb13d0e321b6",
    },
    Language {
        code: "srp_latn",
        size: 3281787,
        sha256: "54b2e001bd8a336bdffc249c1487b8b7cb712f0a031f2551930ba050ebefa2a0",
    },
    Language {
        code: "sun",
        size: 1369500,
        sha256: "fa939213b005b3477a1032b7222f63cd0b0ac486f83fd9554caf653d6e6c6ffe",
    },
    Language {
        code: "swa",
        size: 2167651,
        sha256: "395439d1ec308535066cbaea9b15e0e4cc81f8609170af76ab7e7e8d3ec42f3e",
    },
    Language {
        code: "swe",
        size: 4167034,
        sha256: "f7304988d41f833efebcc2d529df54b1903ecebbc3da1faabd19a0fddd4fe586",
    },
    Language {
        code: "syr",
        size: 2207208,
        sha256: "7435b43466da8343619bdc43c4da8dc8581f21aab3337fa1bd22ed8a8c10af04",
    },
    Language {
        code: "tam",
        size: 3237963,
        sha256: "d02fbec24be4b07e32e80d0ccfc3b6b67a3c5d61c9d0a7c8532677990912c6ec",
    },
    Language {
        code: "tat",
        size: 1072896,
        sha256: "7ad946d753f4b9688e4e4bcf525a931f486da4aaa9020e32b6a7262718bdf093",
    },
    Language {
        code: "tel",
        size: 2769654,
        sha256: "d10691fddd5b67802e1c12800ebb321d3b8bcd8d24a2ac3ff206f93188c04ab5",
    },
    Language {
        code: "tgk",
        size: 2602685,
        sha256: "7b32ed1374649b9b44b9a20ed07f1e86c1e1004c3bd11ce182496a47a18cb321",
    },
    Language {
        code: "tha",
        size: 1072600,
        sha256: "294227cc2d1292b0acb28d61d4115c88252b96d466ca90b417cf4cf0c67bf07c",
    },
    Language {
        code: "tir",
        size: 378822,
        sha256: "73d7430c22a062b061f603a2c1d70c4ea4aa092f7a932a97921926e15b4fdb3d",
    },
    Language {
        code: "ton",
        size: 947249,
        sha256: "23d36448a3c59499da59502419ffcaa279056fa369a0fa2c798e066321d01bd1",
    },
    Language {
        code: "tur",
        size: 4550554,
        sha256: "7393381111e1152420fc4092cb44eef4237580d21b92bf30d7d221aad192c6b7",
    },
    Language {
        code: "uig",
        size: 2794272,
        sha256: "163b360268c39fc69e0c0dc9299c06dfe7a6c51ef8f33766da75022217b69b22",
    },
    Language {
        code: "ukr",
        size: 3825102,
        sha256: "d59e53e2bded32f4445f124b4b00240fcac7e8044c003ab822ccb94f0b3db59b",
    },
    Language {
        code: "urd",
        size: 1398718,
        sha256: "62e8250ce2a994106e313a82e26a516a39e2cf159d0ce3c5b5008387fd0d555f",
    },
    Language {
        code: "uzb",
        size: 6470703,
        sha256: "0e39021eefe692906b50d9bd22e580fa57fe43fa35db6846ad8b6369ddc21ea8",
    },
    Language {
        code: "uzb_cyrl",
        size: 1563501,
        sha256: "a2fe0b3f0eb4a5e46252470160ad51cc5f3c4c0f390ba67d1911beb0dbe80cc8",
    },
    Language {
        code: "vie",
        size: 531275,
        sha256: "79df64caf7bcfb2a27df5042ecb6121e196eada34da774956995747636d5bfa1",
    },
    Language {
        code: "yid",
        size: 545606,
        sha256: "f9a3d74076460a505dc0c6b59a0f5bd1108c6436d570954223b3695988d1666d",
    },
    Language {
        code: "yor",
        size: 963400,
        sha256: "17ab3855f1ba9056183759a84e4c11cebf417a7d3c8c2cdcc37537d7fbffba3d",
    },
];

/// The language with Tesseract's `code`.
pub fn language(code: &str) -> Option<&'static Language> {
    LANGUAGES.iter().find(|language| language.code == code)
}

/// Where the chosen languages are.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OcrState {
    /// OCR is off.
    Off,
    /// The languages' files are being copied or downloaded, with how many
    /// bytes of how many.
    Preparing {
        done: u64,
        total: u64,
    },
    Ready,
    /// A language's file couldn't be had, and why.
    Failed(String),
}

/// The setting, and how reading words in pictures is doing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OcrStatus {
    pub on: bool,
    /// In the order the admin gave them. Tesseract tries the first first.
    pub languages: Vec<&'static Language>,
    pub state: OcrState,
    /// Why this server can't read words in pictures whatever the setting,
    /// such as Tesseract not being installed.
    pub unavailable: Option<String>,
    /// Scans and pictures waiting to be read.
    pub waiting: u64,
}

impl OcrStatus {
    /// Whether files are read now.
    pub fn is_ready(&self) -> bool {
        self.on && self.unavailable.is_none() && self.state == OcrState::Ready
    }

    /// The languages as Tesseract takes them, such as `eng+fra`.
    pub(super) fn key(&self) -> String {
        key(&self.languages)
    }
}

fn key(languages: &[&Language]) -> String {
    languages
        .iter()
        .map(|language| language.code)
        .collect::<Vec<_>>()
        .join("+")
}

/// The setting as it's kept.
pub(super) struct Setting {
    pub on: bool,
    pub languages: Vec<&'static Language>,
}

pub(super) async fn read_setting(db: &crate::db::Database) -> Result<Setting, Error> {
    let row = db
        .read(|conn| {
            conn.query_row(
                "SELECT turned_on, languages FROM texts_ocr WHERE id = 1",
                [],
                |row| Ok((row.get::<_, bool>(0)?, row.get::<_, String>(1)?)),
            )
            .optional()
            .map_err(Error::from)
        })
        .await?;
    let Some((on, codes)) = row else {
        return Ok(Setting {
            on: true,
            languages: vec![language(DEFAULT_LANGUAGE).expect("English is a language")],
        });
    };
    // A language a later release dropped is left out.
    let mut languages: Vec<_> = codes.split('+').filter_map(language).collect();
    if languages.is_empty() {
        languages.push(language(DEFAULT_LANGUAGE).expect("English is a language"));
    }
    Ok(Setting { on, languages })
}

/// Why this server can't read words in pictures, if it can't.
pub(super) fn unavailable(tools: &super::Tools, texts: Option<&String>) -> Option<String> {
    if let Some(reason) = texts {
        return Some(reason.clone());
    }
    if !tools.tesseract.is_file() {
        return Some("Tesseract isn't installed. Install tesseract-ocr with apt.".to_owned());
    }
    let missing = [
        (&tools.vips, "libvips-tools"),
        (&tools.pdftoppm, "poppler-utils"),
        (&tools.pdfinfo, "poppler-utils"),
    ]
    .into_iter()
    .find(|(program, _)| !program.is_file());
    missing.map(|(program, package)| {
        format!(
            "{} isn't installed. Install {package} with apt.",
            program.display()
        )
    })
}

impl Texts {
    /// The OCR setting and how it's doing, which changes as languages
    /// download and files are read.
    pub fn ocr_status(&self) -> tokio::sync::watch::Receiver<OcrStatus> {
        self.inner.ocr.subscribe()
    }

    /// Turns reading words in scans and pictures on or off, in
    /// `languages`, given by Tesseract's codes. Files read in other
    /// languages are read again, and keep their words until then. New languages are copied or downloaded in
    /// the background; turning OCR off removes them.
    pub async fn set_ocr(&self, on: bool, languages: &[&str]) -> Result<(), Error> {
        let mut chosen: Vec<&'static Language> = Vec::new();
        for code in languages {
            let language =
                language(code).ok_or_else(|| Error::UnknownLanguage((*code).to_owned()))?;
            if !chosen.contains(&language) {
                chosen.push(language);
            }
        }
        if chosen.is_empty() {
            return Err(Error::NoLanguages);
        }
        if chosen.len() > MAX_LANGUAGES {
            return Err(Error::TooManyLanguages);
        }
        let _choosing = self.inner.choosing.lock().await;
        let choice = self.inner.choice.fetch_add(1, Ordering::SeqCst) + 1;
        let codes = key(&chosen);
        let kept = codes.clone();
        self.inner
            .db
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO texts_ocr (id, turned_on, languages) VALUES (1, ?1, ?2)
                     ON CONFLICT (id) DO UPDATE SET
                         turned_on = excluded.turned_on, languages = excluded.languages",
                    (on, &kept),
                )?;
                Ok::<_, Error>(())
            })
            .await?;
        let total = chosen.iter().map(|language| language.size).sum();
        self.inner.ocr.send_modify(|status| {
            status.on = on;
            status.languages = chosen.clone();
            status.state = if on {
                OcrState::Preparing { done: 0, total }
            } else {
                OcrState::Off
            };
        });
        if on {
            let this = self.clone();
            tokio::spawn(async move { this.prepare(choice).await });
        } else {
            self.keep_only(&[]);
        }
        self.count().await?;
        Ok(())
    }

    /// The words OCR found in the contents with `hash`, if it read them.
    /// A file with text of its own has none here, since its text is
    /// already there to copy.
    pub async fn recognized(&self, hash: ContentHash) -> Result<Option<String>, Error> {
        if !self.has_recognized(hash).await? {
            return Ok(None);
        }
        self.inner
            .index
            .read(move |conn| {
                conn.query_row(
                    "SELECT w.text FROM words w JOIN contents c ON c.id = w.rowid
                     WHERE c.hash = ?1",
                    [&hash.0[..]],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(Error::from)
            })
            .await
    }

    /// Whether OCR found words in the contents with `hash`, without
    /// reading them.
    pub async fn has_recognized(&self, hash: ContentHash) -> Result<bool, Error> {
        self.inner
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT EXISTS (SELECT 1 FROM texts
                     WHERE hash = ?1 AND languages IS NOT NULL AND state = 'ready')",
                    [&hash.0[..]],
                    |row| row.get(0),
                )
                .map_err(Error::from)
            })
            .await
    }

    /// Makes sure the chosen languages' files are here and whole, copying
    /// or downloading any that aren't, then removes the rest.
    pub(super) async fn prepare(&self, choice: u64) {
        let (on, languages) = {
            let status = self.inner.ocr.borrow();
            (status.on, status.languages.clone())
        };
        if !on || self.inner.ocr.borrow().unavailable.is_some() {
            return;
        }
        let total: u64 = languages.iter().map(|language| language.size).sum();
        let mut done = 0;
        for language in &languages {
            if !self
                .whole(&self.inner.ocr_dir.join(language.file_name()), language)
                .await
                && let Err(problem) = self.fetch(language, done, total, choice).await
            {
                tracing::warn!(language = language.code, %problem, "couldn't get an OCR language");
                self.update_ocr(choice, |status| status.state = OcrState::Failed(problem));
                return;
            }
            done += language.size;
        }
        if self.inner.choice.load(Ordering::SeqCst) != choice {
            return;
        }
        self.keep_only(&languages);
        self.update_ocr(choice, |status| status.state = OcrState::Ready);
    }

    /// Copies a language's file from Tesseract's own folder when it's the
    /// same file, or else downloads it, next to where it goes, and moves it
    /// there once its hash matches.
    async fn fetch(
        &self,
        language: &'static Language,
        before: u64,
        total: u64,
        choice: u64,
    ) -> Result<(), String> {
        let name = language.file_name();
        let to = self.inner.ocr_dir.join(&name);
        let part = self.inner.ocr_dir.join(format!("{name}.part"));
        let system = self
            .inner
            .tools
            .tessdata
            .iter()
            .map(|folder| folder.join(&name))
            .find(|path| path.is_file());
        if let Some(system) = system
            && self.whole(&system, language).await
        {
            std::fs::copy(&system, &part)
                .and_then(|_| std::fs::rename(&part, &to))
                .map_err(|err| format!("Accordion couldn't copy {name} ({err})"))?;
            return Ok(());
        }
        let Some(download) = &self.inner.tools.download else {
            return Err(format!("this server can't download {name}"));
        };
        let url = format!("{}/{name}", self.inner.tools.ocr_url.trim_end_matches('/'));
        let progress = |done: u64| {
            self.update_ocr(choice, |status| {
                status.state = OcrState::Preparing {
                    done: before + done,
                    total,
                }
            });
        };
        let hash = match download
            .download(&url, &part, language.size, &progress)
            .await
        {
            Ok(hash) => hash,
            Err(problem) => {
                let _ = std::fs::remove_file(&part);
                return Err(problem);
            }
        };
        if hex(&hash) != language.sha256 {
            let _ = std::fs::remove_file(&part);
            return Err(format!(
                "the downloaded {name} isn't the file Accordion expects, so it wasn't used"
            ));
        }
        std::fs::rename(&part, &to).map_err(|err| format!("Accordion couldn't keep {name} ({err})"))
    }

    /// Changes the OCR status, unless the setting changed since `choice`.
    fn update_ocr(&self, choice: u64, change: impl FnOnce(&mut OcrStatus)) {
        if self.inner.choice.load(Ordering::SeqCst) != choice {
            return;
        }
        self.inner.ocr.send_modify(change);
    }

    /// Whether the file at `path` is `language`'s, whole.
    async fn whole(&self, path: &Path, language: &'static Language) -> bool {
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || {
            let matches = || -> io::Result<bool> {
                let mut opened = std::fs::File::open(&path)?;
                if opened.metadata()?.len() != language.size {
                    return Ok(false);
                }
                let mut sum = Sha256::new();
                let mut buffer = vec![0; 1024 * 1024];
                loop {
                    let read = opened.read(&mut buffer)?;
                    if read == 0 {
                        break;
                    }
                    sum.update(&buffer[..read]);
                }
                Ok(hex(&sum.finalize()) == language.sha256)
            };
            matches().unwrap_or(false)
        })
        .await
        .unwrap_or(false)
    }

    /// Removes every file in `cache/ocr/` but `keep`'s.
    fn keep_only(&self, keep: &[&Language]) {
        let Ok(entries) = std::fs::read_dir(&self.inner.ocr_dir) else {
            return;
        };
        for entry in entries.flatten() {
            let name = entry.file_name();
            if keep
                .iter()
                .any(|language| name.to_str() == Some(&language.file_name()))
            {
                continue;
            }
            if let Err(err) = std::fs::remove_file(entry.path()) {
                tracing::warn!(%err, file = ?name, "couldn't remove an OCR language");
            }
        }
    }

    /// The newest scan or picture waiting for OCR, or read in languages
    /// that are no longer chosen.
    pub(super) async fn next_for_ocr(&self) -> Result<Option<ContentHash>, Error> {
        let languages = self.inner.ocr.borrow().key();
        self.inner
            .db
            .read(move |conn| {
                conn.query_row(
                    "SELECT b.hash FROM texts t
                     JOIN storage_blobs b ON b.hash = t.hash
                     WHERE (t.state = 'ocr' OR (t.languages IS NOT NULL AND t.languages != ?1))
                       AND b.damage IS NULL
                       AND EXISTS (SELECT 1 FROM storage_versions v
                                   WHERE v.blob = b.hash
                                     AND v.number = (SELECT max(number) FROM storage_versions
                                                     WHERE item_id = v.item_id))
                     ORDER BY b.created_at DESC
                     LIMIT 1",
                    [&languages],
                    |row| hash(row, 0),
                )
                .optional()
                .map_err(Error::from)
            })
            .await
    }

    /// Reads the words in the scan or picture with `hash`, and returns
    /// what came of it with the languages it was read in.
    pub(super) async fn recognize(&self, hash: ContentHash) -> (Outcome, String) {
        let status = self.inner.ocr.borrow().clone();
        let languages = status.key();
        // Checked before each use, so a language removed from the folder
        // is had again.
        let here = status.languages.iter().all(|language| {
            std::fs::metadata(self.inner.ocr_dir.join(language.file_name()))
                .is_ok_and(|file| file.len() == language.size)
        });
        if !here {
            let choice = self.inner.choice.load(Ordering::SeqCst);
            let total = status.languages.iter().map(|language| language.size).sum();
            self.update_ocr(choice, |status| {
                status.state = OcrState::Preparing { done: 0, total }
            });
            let this = self.clone();
            tokio::spawn(async move { this.prepare(choice).await });
            return (Outcome::Ocr, languages);
        }
        let outcome = match self.kind(hash).await {
            Err(problem) => Outcome::Failed(problem),
            Ok((kind, size)) => match kind {
                Some(Kind::Image) if size > super::MAX_FILE => Outcome::None("over 200 MB"),
                Some(Kind::Image) => {
                    let file = self.inner.storage.contents_file(hash);
                    words(self.picture_words(&file, &status).await)
                }
                Some(Kind::Pdf) if size > super::MAX_FILE => Outcome::None("over 200 MB"),
                Some(Kind::Pdf) => {
                    let file = self.inner.storage.contents_file(hash);
                    words(self.pdf_words(&file, &status).await)
                }
                Some(Kind::Djvu) => match self.inner.thumbnails.preview(hash) {
                    Some(preview) => words(self.pdf_words(&preview.path, &status).await),
                    None => Outcome::None(super::NO_PREVIEW),
                },
                Some(kind) if is_picture(kind) => match self.inner.thumbnails.picture(hash) {
                    Some(picture) => words(self.picture_words(&picture, &status).await),
                    None => Outcome::None(NO_PICTURE),
                },
                _ => Outcome::None("not a kind of file with text"),
            },
        };
        (outcome, languages)
    }

    /// The words in a picture, which libvips turns upright and shrinks to
    /// at most [`OCR_SIZE`] pixels first.
    async fn picture_words(&self, file: &Path, status: &OcrStatus) -> Result<String, String> {
        let input =
            std::fs::File::open(file).map_err(|err| format!("couldn't open the file: {err}"))?;
        let size = OCR_SIZE.to_string();
        let args = [
            "thumbnail_source",
            "[descriptor=0]",
            ".png[compression=1,strip]",
            &size,
            "--height",
            &size,
            "--size",
            "down",
        ]
        .map(OsString::from);
        let env = [
            // Only the decoders libvips trusts with hostile files.
            ("VIPS_BLOCK_UNTRUSTED", "1"),
            ("VIPS_CONCURRENCY", "2"),
            ("MALLOC_ARENA_MAX", "2"),
        ];
        let png = self
            .inner
            .sandbox
            .run(Job {
                program: &self.inner.tools.vips,
                args: &args,
                env: &env,
                input,
                read: &[],
                folder: None,
                sockets: None,
                limits: PICTURE_LIMITS,
            })
            .await
            .map_err(|err| format!("libvips couldn't read the picture: {err}"))?;
        self.tesseract(&png, status).await
    }

    /// The words on a PDF's first [`OCR_PAGES`] pages, which poppler draws
    /// one at a time.
    async fn pdf_words(&self, file: &Path, status: &OcrStatus) -> Result<String, String> {
        let open =
            || std::fs::File::open(file).map_err(|err| format!("couldn't open the file: {err}"));
        let info = self
            .inner
            .sandbox
            .run_up_to(Job {
                program: &self.inner.tools.pdfinfo,
                args: &[OsString::from("-")],
                env: &[("MALLOC_ARENA_MAX", "2")],
                input: open()?,
                read: &[],
                folder: None,
                sockets: None,
                limits: INFO_LIMITS,
            })
            .await
            .map_err(|err| format!("poppler couldn't read the PDF: {err}"))?;
        let pages =
            page_count(&lossy(&info)).ok_or("poppler didn't say how many pages the PDF has")?;
        let size = OCR_SIZE.to_string();
        let mut text = String::new();
        for page in 1..=pages.min(OCR_PAGES) {
            let page = page.to_string();
            let args = [
                "-f",
                &page,
                "-l",
                &page,
                "-singlefile",
                "-scale-to",
                &size,
                "-png",
                "-",
            ]
            .map(OsString::from);
            let png = self
                .inner
                .sandbox
                .run(Job {
                    program: &self.inner.tools.pdftoppm,
                    args: &args,
                    env: &[("MALLOC_ARENA_MAX", "2")],
                    input: open()?,
                    read: &[],
                    folder: None,
                    sockets: None,
                    limits: PICTURE_LIMITS,
                })
                .await
                .map_err(|err| format!("poppler couldn't draw page {page}: {err}"))?;
            let words = self.tesseract(&png, status).await?;
            if !words.is_empty() {
                if !text.is_empty() {
                    text.push_str("\n\n");
                }
                text.push_str(&words);
            }
            if text.len() >= super::MAX_TEXT {
                break;
            }
        }
        Ok(text)
    }

    /// The words Tesseract is sure of in a PNG Accordion made.
    async fn tesseract(&self, png: &[u8], status: &OcrStatus) -> Result<String, String> {
        if !png.starts_with(b"\x89PNG") {
            return Err("the picture to read wasn't made".to_owned());
        }
        let input = tempfile::tempfile_in(&self.inner.scratch)
            .and_then(|mut file| {
                io::Write::write_all(&mut file, png)?;
                io::Seek::rewind(&mut file)?;
                Ok(file)
            })
            .map_err(|err| format!("couldn't keep the picture to read: {err}"))?;
        // Tesseract finds languages by folder, and a job's own user can't
        // reach the server's, so they go into the job's folder.
        let folder = self
            .inner
            .sandbox
            .folder(&self.inner.scratch)
            .await
            .map_err(|err| format!("couldn't make a folder for Tesseract: {err}"))?;
        let mut files = Vec::new();
        for language in &status.languages {
            let name = language.file_name();
            let file = self.inner.ocr_dir.join(&name);
            folder
                .link(&file, &name)
                .map_err(|err| format!("couldn't give Tesseract {name}: {err}"))?;
            // Read where it is too, for a link that's symbolic.
            files.push(file);
        }
        let args: Vec<OsString> = vec![
            "stdin".into(),
            "stdout".into(),
            "--tessdata-dir".into(),
            folder.path().into(),
            "-l".into(),
            status.key().into(),
            "-c".into(),
            "tessedit_create_tsv=1".into(),
            "-c".into(),
            "tessedit_create_txt=0".into(),
        ];
        let output = self
            .inner
            .sandbox
            .run_up_to(Job {
                program: &self.inner.tools.tesseract,
                args: &args,
                // One thread each: the worker isn't in a hurry, and people's
                // requests come first.
                env: &[("OMP_THREAD_LIMIT", "1"), ("MALLOC_ARENA_MAX", "2")],
                input,
                read: &files,
                folder: Some(&folder),
                sockets: None,
                limits: TESSERACT_LIMITS,
            })
            .await
            .map_err(|err| format!("Tesseract couldn't read the picture: {err}"))?;
        Ok(sure_words(&lossy(&output)))
    }

    /// The kind and size of the contents with `hash`, known by name too for
    /// documents.
    async fn kind(&self, hash: ContentHash) -> Result<(Option<Kind>, u64), String> {
        let file = self.inner.storage.contents_file(hash);
        let (kind, size, _) =
            thumbnails::sniff(&file).map_err(|err| format!("couldn't read the file: {err}"))?;
        Ok((kind, size))
    }
}

/// Whether the viewer shows `kind` as a picture it made, as for a HEIC
/// photo or a camera's raw one.
pub(super) fn is_picture(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Heif | Kind::Raw | Kind::Svg | Kind::Still(_) | Kind::Mng | Kind::Loaded(_)
    )
}

fn words(read: Result<String, String>) -> Outcome {
    match read {
        Ok(text) => {
            let text = super::clean(&text);
            if text.trim().is_empty() {
                Outcome::None("no words in it")
            } else {
                Outcome::Ready(text)
            }
        }
        Err(problem) => Outcome::Failed(problem),
    }
}

/// The number of pages `pdfinfo` gives.
fn page_count(info: &str) -> Option<u32> {
    info.lines()
        .find_map(|line| line.strip_prefix("Pages:"))
        .and_then(|count| count.trim().parse().ok())
}

/// The words in Tesseract's TSV that it's at least [`MIN_CONFIDENCE`] sure
/// of and that have a letter or digit, a line of text for each line it
/// found and a blank line between paragraphs.
fn sure_words(tsv: &str) -> String {
    // Each line Tesseract found, with whether it starts a paragraph.
    let mut lines: Vec<(bool, Vec<&str>)> = Vec::new();
    let mut at = None;
    for row in tsv.lines().skip(1) {
        let columns: Vec<&str> = row.split('\t').collect();
        // level, page, block, paragraph, line, word, left, top, width,
        // height, confidence, text
        if columns.len() < 12 || columns[0] != "5" {
            continue;
        }
        let paragraph = (columns[1], columns[2], columns[3]);
        if at != Some((paragraph, columns[4])) {
            let starts = at.is_none_or(|(before, _)| before != paragraph);
            lines.push((starts, Vec::new()));
            at = Some((paragraph, columns[4]));
        }
        let confidence: f32 = columns[10].trim().parse().unwrap_or(-1.0);
        let word = columns[11].trim();
        if confidence >= MIN_CONFIDENCE
            && word.chars().any(char::is_alphanumeric)
            && let Some((_, words)) = lines.last_mut()
        {
            words.push(word);
        }
    }
    let mut text = String::new();
    // A paragraph whose first lines had no words still starts apart.
    let mut starts = false;
    for (new_paragraph, words) in lines {
        starts |= new_paragraph;
        if words.is_empty() {
            continue;
        }
        if !text.is_empty() {
            text.push_str(if starts { "\n\n" } else { "\n" });
        }
        text.push_str(&words.join(" "));
        starts = false;
    }
    text
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_only_the_words_tesseract_is_sure_of() {
        let tsv = "level\tpage_num\tblock_num\tpar_num\tline_num\tword_num\tleft\ttop\twidth\theight\tconf\ttext
1\t1\t0\t0\t0\t0\t0\t0\t100\t100\t-1\t
5\t1\t1\t1\t1\t1\t0\t0\t1\t1\t93.2\tInvoice
5\t1\t1\t1\t1\t2\t0\t0\t1\t1\t90.7\t2026
5\t1\t1\t1\t2\t1\t0\t0\t1\t1\t96.7\tLake
5\t1\t1\t1\t2\t2\t0\t0\t1\t1\t31.0\tnouse
5\t1\t1\t1\t2\t3\t0\t0\t1\t1\t95.0\t—
5\t1\t1\t2\t1\t1\t0\t0\t1\t1\t88.0\tTotal
5\t1\t2\t1\t1\t1\t0\t0\t1\t1\t12.0\tee
";
        assert_eq!(sure_words(tsv), "Invoice 2026\nLake\n\nTotal");
        // A photo with nothing Tesseract is sure of has no words.
        assert_eq!(
            sure_words("level\tpage_num\n5\t1\t1\t1\t1\t1\t0\t0\t1\t1\t40\tjunk\n"),
            ""
        );
    }

    #[test]
    fn counts_a_pdfs_pages() {
        assert_eq!(
            page_count("Producer:  x\nPages:           3\nEncrypted: no\n"),
            Some(3)
        );
        assert_eq!(page_count("Producer:  x\n"), None);
    }

    #[test]
    fn knows_every_language_once() {
        assert_eq!(LANGUAGES.len(), 123);
        let mut codes: Vec<_> = LANGUAGES.iter().map(|language| language.code).collect();
        codes.sort_unstable();
        codes.dedup();
        assert_eq!(codes.len(), LANGUAGES.len());
        assert!(language(DEFAULT_LANGUAGE).is_some());
        assert!(LANGUAGES.iter().all(|language| language.sha256.len() == 64));
        // Every model is a real file. The repository's links between names,
        // such as frk to deu_latf, aren't languages of their own.
        assert!(LANGUAGES.iter().all(|language| language.size > 100_000));
        let mut hashes: Vec<_> = LANGUAGES.iter().map(|language| language.sha256).collect();
        hashes.sort_unstable();
        hashes.dedup();
        assert_eq!(hashes.len(), LANGUAGES.len());
    }
}
