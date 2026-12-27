// Copyright 2026 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Path operations used to open cache files and atomically install recovery images.

use std::fs;
use std::io;
use std::path::Path;

use crate::config::runtime::IoMode;
use crate::io::file::CacheFile;
use crate::io::file::StorageFile;
use crate::io::file::install_file;
use crate::io::file::sync_parent_dir;

pub trait FileSystem {
    type File: StorageFile;

    fn open_existing(&self, path: &Path, mode: IoMode) -> io::Result<Option<Self::File>>;

    fn create_new(&self, path: &Path, mode: IoMode) -> io::Result<Self::File>;

    fn create_locked(&self, path: &Path, mode: IoMode) -> io::Result<Self::File> {
        let file = self.create_new(path, mode)?;
        file.try_lock_exclusive()?;
        if file.len()? != 0 {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "cache file changed before it could be locked",
            ));
        }
        Ok(file)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()>;

    /// Checks the directory entry against the handle retained under the cache lock.
    fn require_same_file(&self, path: &Path, owner: &Self::File) -> io::Result<()> {
        if let Some(file) = self.open_existing(path, IoMode::Buffered)?
            && owner.is_same_file(&file)?
        {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("cache file was moved or replaced: {}", path.display()),
        ))
    }

    fn remove_owned(&self, path: &Path, owner: &Self::File) -> io::Result<()> {
        self.require_same_file(path, owner)?;
        self.remove_file(path)
    }

    fn install(&self, source: &Path, destination: &Path, replace: bool) -> io::Result<()>;

    fn sync_parent(&self, path: &Path) -> io::Result<()>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct OsFileSystem;

impl FileSystem for OsFileSystem {
    type File = CacheFile;

    fn open_existing(&self, path: &Path, mode: IoMode) -> io::Result<Option<Self::File>> {
        match CacheFile::open_with_mode(path, mode, false) {
            Ok(file) => Ok(Some(file)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn create_new(&self, path: &Path, mode: IoMode) -> io::Result<Self::File> {
        CacheFile::create_new(path, mode)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        match fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn install(&self, source: &Path, destination: &Path, replace: bool) -> io::Result<()> {
        install_file(source, destination, replace)
    }

    fn sync_parent(&self, path: &Path) -> io::Result<()> {
        sync_parent_dir(parent_directory(path))
    }
}

pub fn parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}
