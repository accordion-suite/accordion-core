//! Folders of hard links that modules keep, such as Mail's Maildir
//! (decision 44). Like the plain view, one takes no extra space, and it's
//! made from the database, so nothing here can lose data.

use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use super::{ContentHash, Error, Inner, view};

/// A module's folder of hard links. [`super::Storage::link_folder`] opens it.
#[derive(Clone)]
pub struct LinkFolder {
    inner: Arc<Inner>,
    root: PathBuf,
}

/// One change to a [`LinkFolder`]. Paths are inside it. Each can be made
/// again without harm, so a module that stopped partway repeats its work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkChange {
    /// Makes a folder, and the ones it's in.
    Folder(PathBuf),
    /// Makes an empty file, unless there's one already.
    Empty(PathBuf),
    /// Shows stored contents at a path, replacing what's there.
    Link(PathBuf, ContentHash),
    /// Moves a file or folder, if it's still at the first path.
    Move(PathBuf, PathBuf),
    /// Removes a file, or a folder with everything in it, if it's there.
    Remove(PathBuf),
}

impl LinkFolder {
    pub(super) fn open(inner: Arc<Inner>, root: PathBuf) -> Result<Self, Error> {
        std::fs::create_dir_all(&root)?;
        Ok(Self { inner, root })
    }

    /// Where the folder is.
    pub fn path(&self) -> &Path {
        &self.root
    }

    /// Makes `changes` in order, and stops at the first that fails.
    pub async fn change(&self, changes: Vec<LinkChange>) -> Result<(), Error> {
        let folder = self.clone();
        tokio::task::spawn_blocking(move || {
            for change in changes {
                folder.make(change)?;
            }
            Ok(())
        })
        .await
        .expect("changing a link folder panicked")
    }

    fn make(&self, change: LinkChange) -> io::Result<()> {
        match change {
            LinkChange::Folder(path) => std::fs::create_dir_all(self.inside(&path)?),
            LinkChange::Empty(path) => {
                let path = self.inside(&path)?;
                view::create_parent(&path)?;
                std::fs::OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(path)
                    .map(drop)
            }
            LinkChange::Link(path, hash) => {
                view::link(&self.inner.blobs.path(hash), &self.inside(&path)?)
            }
            LinkChange::Move(from, to) => {
                let (from, to) = (self.inside(&from)?, self.inside(&to)?);
                if view::exists(&from)? {
                    view::create_parent(&to)?;
                    std::fs::rename(from, to)?;
                }
                Ok(())
            }
            LinkChange::Remove(path) => view::remove(&self.inside(&path)?),
        }
    }

    /// `path` in the folder. Anything that could lead out of it, or is the
    /// folder itself, is refused.
    fn inside(&self, path: &Path) -> io::Result<PathBuf> {
        let plain = path
            .components()
            .all(|part| matches!(part, Component::Normal(_)));
        if !plain || path.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} isn't a path inside a link folder", path.display()),
            ));
        }
        Ok(self.root.join(path))
    }
}
