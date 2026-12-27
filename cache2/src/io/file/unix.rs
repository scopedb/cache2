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

//! Unix file-system primitives for cache files.

#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::ffi::CString;
use std::fs;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::os::fd::AsRawFd;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::fs::OpenOptionsExt;
#[cfg(test)]
use std::os::unix::fs::symlink;
use std::path::Path;
#[cfg(test)]
use std::process;
#[cfg(test)]
use std::thread;

use crate::io::file::FileIdentity;
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
use crate::io::file::retry_interrupted;

const SAFE_CACHE_OPEN_FLAGS: i32 = libc::O_NOFOLLOW | libc::O_NONBLOCK;

pub struct DataFile(File);

impl DataFile {
    #[cfg(test)]
    pub fn from_file(file: File) -> io::Result<Self> {
        Ok(Self(file))
    }

    pub fn from_locked_file(file: &File) -> io::Result<Self> {
        Ok(Self(file.try_clone()?))
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self(self.0.try_clone()?))
    }

    cfg_io_uring! {
        pub const fn as_file(&self) -> &File {
            &self.0
        }
    }
}

pub fn open_regular(options: &mut OpenOptions, path: &Path) -> io::Result<File> {
    let file = options.custom_flags(SAFE_CACHE_OPEN_FLAGS).open(path)?;
    if !file.metadata()?.file_type().is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cache path must be a regular file",
        ));
    }
    Ok(file)
}

#[cfg(target_os = "linux")]
pub fn open_direct(path: &Path, buffered: &File) -> io::Result<File> {
    // OpenOptions supplies the access mode and O_CLOEXEC. libc supplies the
    // architecture-correct Linux O_DIRECT value.
    let direct = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)?;
    if file_identity(buffered)? != file_identity(&direct)? {
        return Err(io::Error::other(
            "cache path changed while opening its O_DIRECT descriptor",
        ));
    }
    Ok(direct)
}

#[cfg(not(target_os = "linux"))]
pub fn open_direct(_path: &Path, _buffered: &File) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "O_DIRECT is supported only on Linux",
    ))
}

pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    let metadata = file.metadata()?;
    Ok(FileIdentity::new(
        metadata.dev(),
        u128::from(metadata.ino()),
    ))
}

#[cfg(target_os = "macos")]
fn preallocate_macos(file: &File, len: i64) -> io::Result<()> {
    let mut store = libc::fstore_t {
        fst_flags: libc::F_ALLOCATEALL,
        fst_posmode: libc::F_PEOFPOSMODE,
        fst_offset: 0,
        fst_length: len,
        fst_bytesalloc: 0,
    };
    // SAFETY: `file` owns a valid regular-file descriptor and `store` remains
    // live and writable for the duration of the call. F_ALLOCATEALL requires
    // the complete request to be allocated atomically.
    let allocated = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_PREALLOCATE, &mut store) };
    if allocated == -1 {
        return Err(io::Error::last_os_error());
    }
    if store.fst_bytesalloc < len {
        return Err(io::Error::other(
            "macOS physical preallocation completed with a short extent",
        ));
    }
    Ok(())
}

pub fn preallocate(file: &File, len: u64) -> io::Result<()> {
    if len == 0 {
        return file.set_len(0);
    }
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    {
        let linux_len = i64::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "preallocation length exceeds Linux off_t",
            )
        })?;
        // Preserve set_len's exact truncate/extend behavior before allocating
        // physical blocks for the final extent.
        file.set_len(len)?;
        retry_interrupted(|| {
            // SAFETY: `file` owns a valid regular-file descriptor and both
            // offsets are representable non-negative off_t values.
            let error = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, linux_len) };
            if error == 0 {
                Ok(())
            } else {
                Err(io::Error::from_raw_os_error(error))
            }
        })
    }
    #[cfg(target_os = "macos")]
    {
        let macos_len = i64::try_from(len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "preallocation length exceeds macOS off_t",
            )
        })?;
        file.set_len(0)?;
        preallocate_macos(file, macos_len)?;
        file.set_len(len)
    }
    #[cfg(not(any(
        all(target_os = "linux", target_pointer_width = "64"),
        target_os = "macos"
    )))]
    {
        let _ = file;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "physical cache-file preallocation is unsupported on this platform",
        ))
    }
}

pub fn verify_supported_attributes(_file: &File) -> io::Result<()> {
    Ok(())
}

pub fn verify_preallocated(_file: &File, _len: u64) -> io::Result<()> {
    Ok(())
}

pub fn lock_file_exclusive(file: &File) -> io::Result<()> {
    // SAFETY: `file` owns a valid descriptor for the duration of this call.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn unlock_file(file: &File) -> io::Result<()> {
    // SAFETY: `file` owns a valid descriptor for the duration of this call.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn is_lock_contention(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::AlreadyExists
    )
}

pub fn is_read_resource_exhaustion(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::OutOfMemory
}

pub fn read_file_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    file.read_at(buffer, offset)
}

pub fn write_file_at(file: &File, buffer: &[u8], offset: u64) -> io::Result<usize> {
    file.write_at(buffer, offset)
}

pub fn read_data_file_at(file: &DataFile, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    read_file_at(&file.0, buffer, offset)
}

pub fn write_data_file_at(file: &DataFile, buffer: &[u8], offset: u64) -> io::Result<usize> {
    write_file_at(&file.0, buffer, offset)
}

/// Reads into storage that may not yet be initialized.
///
/// # Safety
///
/// `buffer` must be valid for writes of `length` bytes and remain live for the
/// duration of the call.
pub unsafe fn read_data_file_at_uninit(
    file: &DataFile,
    buffer: *mut u8,
    length: usize,
    offset: u64,
) -> io::Result<usize> {
    if length == 0 {
        return Ok(0);
    }
    let offset = libc::off_t::try_from(offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "read offset exceeds off_t"))?;
    // SAFETY: the caller guarantees that `buffer` is writable for `length`
    // bytes, and `file` owns a valid descriptor for the duration of the call.
    let result = unsafe { libc::pread(file.0.as_raw_fd(), buffer.cast(), length, offset) };
    if result < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(result as usize)
    }
}

pub fn install_file(source: &Path, destination: &Path, replace: bool) -> io::Result<()> {
    if replace {
        return fs::rename(source, destination);
    }
    install_new_file(source, destination)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn install_new_file(source: &Path, destination: &Path) -> io::Result<()> {
    let from = CString::new(source.as_os_str().as_bytes())?;
    let to = CString::new(destination.as_os_str().as_bytes())?;
    // SAFETY: both paths are live NUL-terminated strings. The syscall form
    // works with Linux C libraries that do not expose a renameat2 wrapper.
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    // SAFETY: both paths are live NUL-terminated strings for this call.
    let result = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn install_new_file(source: &Path, destination: &Path) -> io::Result<()> {
    // Reserve the name exclusively on platforms without an exclusive rename.
    let reservation = open_regular(OpenOptions::new().write(true).create_new(true), destination)?;
    lock_file_exclusive(&reservation)?;
    fs::rename(source, destination)
}

pub fn sync_parent_dir(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

#[cfg(test)]
pub const SUPPORTS_PHYSICAL_PREALLOCATE: bool = cfg!(any(
    target_os = "macos",
    all(target_os = "linux", target_pointer_width = "64")
));

#[cfg(test)]
pub fn assert_physical_allocation(file: &File, len: u64) {
    #[cfg(target_os = "macos")]
    assert!(file.metadata().unwrap().blocks() * 512 >= len);
    #[cfg(not(target_os = "macos"))]
    let _ = (file, len);
}

#[cfg(test)]
pub fn create_test_symlink(target: &Path, link: &Path) -> io::Result<bool> {
    symlink(target, link)?;
    Ok(true)
}

#[cfg(test)]
pub fn kill_process() -> ! {
    // SAFETY: both functions have no pointer arguments; SIGKILL cannot run
    // user code in the target process.
    if unsafe { libc::kill(libc::getpid(), libc::SIGKILL) } == 0 {
        loop {
            thread::park();
        }
    }
    process::abort()
}
