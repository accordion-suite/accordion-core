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
pub type Encrypt =
    Arc<dyn Fn(TcpStream) -> BoxFuture<io::Result<(Box<dyn Connection>, String)>> + Send + Sync>;

/// Another mail server, connecting to deliver mail here.
pub struct Arrival {
    pub stream: TcpStream,
    /// Where it connects from.
    pub from: SocketAddr,
    /// Encryption, once the server has a certificate.
    pub encrypt: Option<Encrypt>,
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

    /// Listens for mail on port 25 and has the router forward it, handing
    /// each connection to `arrivals`, or with `None`, stops.
    fn receive(&self, arrivals: Option<mpsc::Sender<Arrival>>);

    /// How listening for mail goes.
    fn receiving(&self) -> watch::Receiver<Receiving>;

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

    fn receive(&self, _: Option<mpsc::Sender<Arrival>>) {}

    fn receiving(&self) -> watch::Receiver<Receiving> {
        watch::channel(Receiving::default()).1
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
