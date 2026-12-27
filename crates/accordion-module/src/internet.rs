//! What the server does on the internet for a module, such as Mail's
//! lookups and deliveries (decision 44 in the `accordion` repo's
//! `docs/decisions`).
//!
//! Modules never connect to other computers themselves. They ask the
//! server, which shows each kind of connection on the Network page
//! (decision 11), and which knows the DNS host that keeps its name.

use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};

use crate::BoxFuture;

/// A server that takes mail for a domain, from its MX records.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MailServer {
    /// The lowest is tried first.
    pub preference: u16,
    /// Such as `mail.example.com`, or empty when the domain says it takes
    /// no mail.
    pub host: String,
}

/// An SRV record: where a service at a name is, such as a mail app's IMAP
/// server at `_imaps._tcp.example.com` (RFC 6186).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ServiceRecord {
    pub priority: u16,
    pub weight: u16,
    pub port: u16,
    /// The host, without its final dot.
    pub target: String,
}

/// How answering for other names goes (see [`Internet::answer_for`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Answering {
    /// The names asked for.
    pub names: Vec<String>,
    /// Whether the server has their certificate and answers for them.
    pub ready: bool,
    /// Why getting the certificate failed, until it works.
    pub problem: Option<String>,
}

/// A TLSA record: how a mail server's certificate can be recognized, as
/// DANE has it (RFC 7672).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tlsa {
    /// 3 names the server's own certificate, 2 the authority that signed
    /// it. SMTP doesn't use 0 and 1.
    pub usage: u8,
    /// 0 for the whole certificate, 1 for its public key.
    pub selector: u8,
    /// 0 for the bytes themselves, 1 for their SHA-256, 2 for SHA-512.
    pub matching: u8,
    pub data: Vec<u8>,
}

/// What DNSSEC says about a mail server's certificate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Dane {
    /// Signed records say how to recognize it, so the connection has to be
    /// encrypted, with a certificate that matches one of them.
    Records(Vec<Tlsa>),
    /// Nothing signed says: the domain or the server's name isn't signed,
    /// it has no TLSA records, or this computer's DNS servers can't check
    /// signatures.
    None,
}

/// Why a lookup found nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LookupError {
    /// There's no such name.
    NoName,
    /// The name is there, without a record of this kind.
    NoRecord,
    /// Nobody answered, so it may work later.
    Failed(String),
}

impl fmt::Display for LookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoName => f.write_str("There's no such name."),
            Self::NoRecord => f.write_str("There's no such record."),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for LookupError {}

/// Why the DNS host's records couldn't be read or changed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordsError {
    /// The server has no DNS host, or the host has no domain for the name
    /// that the server's token can change. An admin adds the records.
    NotManaged,
    /// What went wrong, for the admin.
    Failed(String),
}

impl fmt::Display for RecordsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotManaged => f.write_str("Accordion can't change this domain's records."),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for RecordsError {}

/// The public address record a module asked for.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Published {
    /// The record, such as `mail.home.example.com`, while there is one.
    pub name: Option<String>,
    /// The address in it, when the server knows it.
    pub address: Option<IpAddr>,
    /// Why the last update failed, until one works.
    pub problem: Option<String>,
}

/// A connection that may be encrypted.
pub trait Connection: AsyncRead + AsyncWrite + Unpin + Send + 'static {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Connection for T {}

/// Encrypts an incoming connection with the server's certificate, as a mail
/// server does on STARTTLS. Gives back the encrypted connection and its TLS
/// version, such as `TLSv1.3`.
pub type Encrypt = Arc<
    dyn Fn(Box<dyn Connection>) -> BoxFuture<io::Result<(Box<dyn Connection>, String)>>
        + Send
        + Sync,
>;

/// Another mail server, connecting to deliver mail here.
pub struct Arrival {
    pub stream: TcpStream,
    /// Where it connects from.
    pub from: SocketAddr,
    /// Encryption, once the server has a certificate.
    pub encrypt: Option<Encrypt>,
}

/// What a mail app connects for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AppService {
    /// Reading mail over IMAP, on port 993.
    Imap,
    /// Sending mail over SMTP: on port 465, encrypted from the start, or
    /// on port 587, encrypted once the app asks (STARTTLS).
    Submission,
}

/// A mail app connecting, such as Thunderbird or a phone's own, from the
/// home network.
pub struct AppVisit {
    pub service: AppService,
    /// Encrypted already on ports where encryption comes first.
    pub stream: Box<dyn Connection>,
    /// Where it connects from.
    pub from: SocketAddr,
    /// The TLS version, such as `TLSv1.3`, once encrypted.
    pub encrypted: Option<String>,
    /// On port 587, where encryption starts when the app asks, how to
    /// start it.
    pub starttls: Option<Encrypt>,
}

/// How listening for mail apps goes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppsListening {
    /// The IMAP port, while the server listens on it: 993, unless a
    /// developer chose another.
    pub imap: Option<u16>,
    /// The ports for sending, while the server listens on them: 465,
    /// encrypted from the start, and 587, with STARTTLS.
    pub smtps: Option<u16>,
    pub submission: Option<u16>,
    /// Why the server can't listen.
    pub problem: Option<String>,
}

/// How listening for mail goes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Receiving {
    /// The port the server listens on, while it does: 25, unless a
    /// developer chose another.
    pub port: Option<u16>,
    /// Whether the router forwards port 25 to the server, once it's said.
    pub forwarded: Option<bool>,
    /// Why the server can't listen, or the router doesn't forward.
    pub problem: Option<String>,
}

/// Something fetched from a web address, such as a picture in a message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fetched {
    /// What the other server said it is, such as `image/png`. Don't trust
    /// it: look at the contents.
    pub kind: Option<String>,
    pub body: Vec<u8>,
}

/// Why nothing was fetched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchError {
    /// The address isn't `http` or `https` on the usual port, or its name
    /// leads to the server's own network or another that isn't public.
    NotPublic,
    /// It's bigger than asked for.
    TooBig,
    /// The other server answered with this status, after any redirects.
    Status(u16),
    /// Nobody answered, or the answer broke off.
    Failed(String),
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotPublic => f.write_str("That address isn't on the public internet."),
            Self::TooBig => f.write_str("That's bigger than expected."),
            Self::Status(status) => write!(f, "The other server answered {status}."),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for FetchError {}

/// Whether `address` is on the public internet, rather than this computer,
/// its network, or a range kept for something else. A web address in mail
/// that leads anywhere else could reach a router or another server at home.
pub fn is_public(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_v4(address),
        IpAddr::V6(address) => is_public_v6(address),
    }
}

fn is_public_v4(address: Ipv4Addr) -> bool {
    let [a, b, c, _] = address.octets();
    !(a == 0
        || a == 10
        || a == 127
        || (a == 100 && (64..128).contains(&b))
        || (a == 169 && b == 254)
        || (a == 172 && (16..32).contains(&b))
        || (a == 192 && b == 0 && (c == 0 || c == 2))
        || (a == 192 && b == 88 && c == 99)
        || (a == 192 && b == 168)
        || (a == 198 && (b == 18 || b == 19))
        || (a == 198 && b == 51 && c == 100)
        || (a == 203 && b == 0 && c == 113)
        || a >= 224)
}

fn is_public_v6(address: Ipv6Addr) -> bool {
    let segments = address.segments();
    // Ones that carry an IPv4 address count as it does.
    let carried = |high: usize| {
        let [a, b] = segments[high].to_be_bytes();
        let [c, d] = segments[high + 1].to_be_bytes();
        is_public_v4(Ipv4Addr::new(a, b, c, d))
    };
    match segments {
        // Unspecified, loopback, and the old IPv4-compatible ones.
        [0, 0, 0, 0, 0, 0, _, _] => false,
        // IPv4-mapped.
        [0, 0, 0, 0, 0, 0xffff, _, _] => carried(6),
        // NAT64.
        [0x64, 0xff9b, 0, 0, 0, 0, _, _] => carried(6),
        [0x64, 0xff9b, 1, ..] => false,
        // 6to4.
        [0x2002, ..] => carried(1),
        // Documentation, and the ranges kept for benchmarks and ORCHID.
        [0x2001, 0xdb8, ..] => false,
        [0x2001, 0x2, 0, ..] => false,
        [0x2001, b, ..] if (0x10..0x30).contains(&b) => false,
        [0x3fff, b, ..] if b < 0x1000 => false,
        // Unique local, link-local, site-local, and multicast.
        [a, ..] if a & 0xfe00 == 0xfc00 || a & 0xffc0 == 0xfe80 || a & 0xffc0 == 0xfec0 => false,
        [a, ..] if a & 0xff00 == 0xff00 => false,
        _ => true,
    }
}

/// The internet, as the server reaches it.
pub trait Internet: Send + Sync + 'static {
    /// The DNS host that keeps the server's own records, such as
    /// `Cloudflare`, once the server has a name.
    fn dns_host(&self) -> Option<&'static str>;

    /// The TXT records the DNS host has at `name`. Empty when it has none.
    fn records(&self, name: &str) -> BoxFuture<Result<Vec<String>, RecordsError>>;

    /// Makes `values` the TXT records at `name`. One that's already there
    /// stays as it is.
    fn set_records(&self, name: &str, values: Vec<String>) -> BoxFuture<Result<(), RecordsError>>;

    /// Keeps an address record at `label` under the server's name pointed
    /// at the server's public address, or with `None`, takes it out.
    fn publish(&self, label: Option<&'static str>);

    /// How that record is doing.
    fn published(&self) -> watch::Receiver<Published>;

    /// The TXT records at `name`, as the domain's own name servers have
    /// them now, for checking a change.
    fn texts(&self, name: &str) -> BoxFuture<Result<Vec<String>, LookupError>>;

    /// The TXT records at `name`, as the computer's resolver has them, for
    /// checking where mail comes from.
    fn lookup_texts(&self, name: &str) -> BoxFuture<Result<Vec<String>, LookupError>>;

    /// The servers that take mail for `domain`, in no order.
    fn mail_servers(&self, domain: &str) -> BoxFuture<Result<Vec<MailServer>, LookupError>>;

    /// The servers that take mail for `domain`, as its own name servers
    /// have them now, for checking a change.
    fn mail_servers_now(&self, domain: &str) -> BoxFuture<Result<Vec<MailServer>, LookupError>>;

    /// The MX records the DNS host has for `domain`.
    fn mail_records(&self, domain: &str) -> BoxFuture<Result<Vec<MailServer>, RecordsError>>;

    /// Makes `servers` the MX records for `domain`. One that's already
    /// there stays as it is.
    fn set_mail_records(
        &self,
        domain: &str,
        servers: Vec<MailServer>,
    ) -> BoxFuture<Result<(), RecordsError>>;

    /// The SRV records the DNS host has at `name`.
    fn service_records(&self, name: &str) -> BoxFuture<Result<Vec<ServiceRecord>, RecordsError>>;

    /// Makes `records` the SRV records at `name`, or with none, takes them
    /// out. One that's already there stays as it is.
    fn set_service_records(
        &self,
        name: &str,
        records: Vec<ServiceRecord>,
    ) -> BoxFuture<Result<(), RecordsError>>;

    /// Points `name` at the server, as its own name points, with a CNAME
    /// record at the DNS host, or with `false`, takes that record out if it
    /// points here.
    fn point_here(&self, name: &str, here: bool) -> BoxFuture<Result<(), RecordsError>>;

    /// Answers HTTPS for `names` too, which [`Self::point_here`] points at
    /// the server, with a certificate the server gets and renews for them,
    /// apart from its own. With none, stops. Requests for them reach only
    /// what they're for: Thunderbird's autoconfig file, at the module's
    /// `/autoconfig`.
    fn answer_for(&self, names: Vec<String>);

    /// How that goes.
    fn answering(&self) -> watch::Receiver<Answering>;

    /// Signs `content` with the server's certificate, as a CMS message
    /// (RFC 5652) that carries it, such as a configuration profile for
    /// Apple devices. Fails while the server has no certificate.
    fn sign(&self, content: Vec<u8>) -> BoxFuture<Result<Vec<u8>, String>>;

    /// Listens for mail on port 25 and has the router forward it, handing
    /// each connection to `arrivals`, or with `None`, stops.
    fn receive(&self, arrivals: Option<mpsc::Sender<Arrival>>);

    /// How listening for mail goes.
    fn receiving(&self) -> watch::Receiver<Receiving>;

    /// Listens for mail apps on the ports [`AppService`] names, handing
    /// each connection to `visits`, or with `None`, stops. The router
    /// doesn't forward these ports.
    fn serve_apps(&self, visits: Option<mpsc::Sender<AppVisit>>);

    /// How listening for mail apps goes.
    fn apps(&self) -> watch::Receiver<AppsListening>;

    fn addresses(&self, host: &str) -> BoxFuture<Result<Vec<IpAddr>, LookupError>>;

    /// The names an address says it has (its PTR records).
    fn names(&self, address: IpAddr) -> BoxFuture<Result<Vec<String>, LookupError>>;

    /// What DNSSEC says about the certificate of `host`, one of the servers
    /// that take mail for `domain`. Only a lookup that was signed all the
    /// way counts, from `domain`'s MX records to the TLSA records at
    /// `_25._tcp.{host}`. Fails when a signature doesn't check out, which
    /// may be someone in between, so the message waits.
    fn dane(&self, domain: &str, host: &str) -> BoxFuture<Result<Dane, LookupError>>;

    /// Connects to a mail server, or to a relay on the port it asks for.
    fn connect(&self, to: SocketAddr) -> BoxFuture<io::Result<TcpStream>>;

    /// Fetches `address`, an `http` or `https` web address, for someone who
    /// shouldn't be seen fetching it themselves, such as a picture in a
    /// message. Only public addresses are reached, each redirect is checked
    /// again, and nothing is sent that could tell who asked: no cookies, no
    /// referrer. Fails with [`FetchError::TooBig`] past `max` bytes.
    fn fetch(&self, address: &str, max: usize) -> BoxFuture<Result<Fetched, FetchError>>;

    /// Fetches `address` as it is, for a policy such as a domain's MTA-STS
    /// one: only `https`, with a certificate that's valid for its name,
    /// and a redirect counts as [`FetchError::Status`]. Otherwise as
    /// [`Self::fetch`].
    fn fetch_exactly(&self, address: &str, max: usize) -> BoxFuture<Result<Fetched, FetchError>>;
}

/// A server that reaches nothing, for tests and tools.
pub struct Offline;

const OFFLINE: &str = "This server isn't connected to the internet.";

fn offline<T: Send + 'static>() -> BoxFuture<Result<T, LookupError>> {
    Box::pin(async { Err(LookupError::Failed(OFFLINE.to_owned())) })
}

impl Internet for Offline {
    fn dns_host(&self) -> Option<&'static str> {
        None
    }

    fn records(&self, _: &str) -> BoxFuture<Result<Vec<String>, RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn set_records(&self, _: &str, _: Vec<String>) -> BoxFuture<Result<(), RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn publish(&self, _: Option<&'static str>) {}

    fn published(&self) -> watch::Receiver<Published> {
        watch::channel(Published::default()).1
    }

    fn texts(&self, _: &str) -> BoxFuture<Result<Vec<String>, LookupError>> {
        offline()
    }

    fn lookup_texts(&self, _: &str) -> BoxFuture<Result<Vec<String>, LookupError>> {
        offline()
    }

    fn mail_servers(&self, _: &str) -> BoxFuture<Result<Vec<MailServer>, LookupError>> {
        offline()
    }

    fn mail_servers_now(&self, _: &str) -> BoxFuture<Result<Vec<MailServer>, LookupError>> {
        offline()
    }

    fn mail_records(&self, _: &str) -> BoxFuture<Result<Vec<MailServer>, RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn set_mail_records(&self, _: &str, _: Vec<MailServer>) -> BoxFuture<Result<(), RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn service_records(&self, _: &str) -> BoxFuture<Result<Vec<ServiceRecord>, RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn set_service_records(
        &self,
        _: &str,
        _: Vec<ServiceRecord>,
    ) -> BoxFuture<Result<(), RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn point_here(&self, _: &str, _: bool) -> BoxFuture<Result<(), RecordsError>> {
        Box::pin(async { Err(RecordsError::NotManaged) })
    }

    fn answer_for(&self, _: Vec<String>) {}

    fn answering(&self) -> watch::Receiver<Answering> {
        watch::channel(Answering::default()).1
    }

    fn sign(&self, _: Vec<u8>) -> BoxFuture<Result<Vec<u8>, String>> {
        Box::pin(async { Err("This server has no certificate.".to_owned()) })
    }

    fn receive(&self, _: Option<mpsc::Sender<Arrival>>) {}

    fn receiving(&self) -> watch::Receiver<Receiving> {
        watch::channel(Receiving::default()).1
    }

    fn serve_apps(&self, _: Option<mpsc::Sender<AppVisit>>) {}

    fn apps(&self) -> watch::Receiver<AppsListening> {
        watch::channel(AppsListening::default()).1
    }

    fn addresses(&self, _: &str) -> BoxFuture<Result<Vec<IpAddr>, LookupError>> {
        offline()
    }

    fn names(&self, _: IpAddr) -> BoxFuture<Result<Vec<String>, LookupError>> {
        offline()
    }

    fn dane(&self, _: &str, _: &str) -> BoxFuture<Result<Dane, LookupError>> {
        offline()
    }

    fn connect(&self, _: SocketAddr) -> BoxFuture<io::Result<TcpStream>> {
        Box::pin(async { Err(io::Error::new(io::ErrorKind::NetworkUnreachable, OFFLINE)) })
    }

    fn fetch(&self, _: &str, _: usize) -> BoxFuture<Result<Fetched, FetchError>> {
        Box::pin(async { Err(FetchError::Failed(OFFLINE.to_owned())) })
    }

    fn fetch_exactly(&self, _: &str, _: usize) -> BoxFuture<Result<Fetched, FetchError>> {
        Box::pin(async { Err(FetchError::Failed(OFFLINE.to_owned())) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_public_addresses_count() {
        let public = [
            "1.1.1.1",
            "8.8.8.8",
            "125.253.35.50",
            "100.63.255.255",
            "100.128.0.1",
            "172.32.0.1",
            "192.0.1.1",
            "223.255.255.255",
            "2606:4700:4700::1111",
            "2001:4860:4860::8888",
            "::ffff:8.8.8.8",
            "64:ff9b::808:808",
            "2002:808:808::1",
        ];
        let private = [
            "0.0.0.0",
            "10.1.2.3",
            "100.64.0.1",
            "100.127.255.255",
            "127.0.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.255",
            "192.0.0.8",
            "192.0.2.1",
            "192.88.99.1",
            "192.168.1.228",
            "198.18.0.1",
            "198.51.100.7",
            "203.0.113.9",
            "224.0.0.1",
            "239.255.255.250",
            "255.255.255.255",
            "::",
            "::1",
            "::127.0.0.1",
            "::ffff:192.168.1.1",
            "::ffff:127.0.0.1",
            "64:ff9b::a00:1",
            "64:ff9b:1::1",
            "2002:c0a8:101::1",
            "2001:db8::1",
            "2001:2::1",
            "2001:20::1",
            "3fff::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
        ];
        for address in public {
            assert!(is_public(address.parse().unwrap()), "{address}");
        }
        for address in private {
            assert!(!is_public(address.parse().unwrap()), "{address}");
        }
    }
}
