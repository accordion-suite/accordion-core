//! What the server does on the internet for a module, such as Mail's
//! lookups and deliveries (decision 44 in the `accordion` repo's
//! `docs/decisions`).
//!
//! Modules never connect to other computers themselves. They ask the
//! server, which shows each kind of connection on the Network page
//! (decision 11), and which knows the DNS host that keeps its name.

use std::fmt;
use std::io;
use std::net::{IpAddr, SocketAddr};

use tokio::net::TcpStream;
use tokio::sync::watch;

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

    /// The servers that take mail for `domain`, in no order.
    fn mail_servers(&self, domain: &str) -> BoxFuture<Result<Vec<MailServer>, LookupError>>;

    fn addresses(&self, host: &str) -> BoxFuture<Result<Vec<IpAddr>, LookupError>>;

    /// The names an address says it has (its PTR records).
    fn names(&self, address: IpAddr) -> BoxFuture<Result<Vec<String>, LookupError>>;

    /// Connects to a mail server.
    fn connect(&self, to: SocketAddr) -> BoxFuture<io::Result<TcpStream>>;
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

    fn mail_servers(&self, _: &str) -> BoxFuture<Result<Vec<MailServer>, LookupError>> {
        offline()
    }

    fn addresses(&self, _: &str) -> BoxFuture<Result<Vec<IpAddr>, LookupError>> {
        offline()
    }

    fn names(&self, _: IpAddr) -> BoxFuture<Result<Vec<String>, LookupError>> {
        offline()
    }

    fn connect(&self, _: SocketAddr) -> BoxFuture<io::Result<TcpStream>> {
        Box::pin(async { Err(io::Error::new(io::ErrorKind::NetworkUnreachable, OFFLINE)) })
    }
}
