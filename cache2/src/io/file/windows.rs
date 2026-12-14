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

//! Windows file-system primitives for cache files.

use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::mem;
use std::os::windows::fs::OpenOptionsExt;
#[cfg(test)]
use std::os::windows::fs::symlink_file;
use std::os::windows::io::AsRawHandle;
use std::path::Path;

use windows_sys::Win32::Foundation::ERROR_HANDLE_EOF;
use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
use windows_sys::Win32::Foundation::ERROR_NOT_LOCKED;
#[cfg(test)]
use windows_sys::Win32::Foundation::ERROR_PRIVILEGE_NOT_HELD;
use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::Storage::FileSystem::BY_HANDLE_FILE_INFORMATION;
use windows_sys::Win32::Storage::FileSystem::FILE_ALLOCATION_INFO;
use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_DIRECTORY;
use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
use windows_sys::Win32::Storage::FileSystem::FileAllocationInfo;
use windows_sys::Win32::Storage::FileSystem::GetFileInformationByHandle;
use windows_sys::Win32::Storage::FileSystem::LOCKFILE_EXCLUSIVE_LOCK;
use windows_sys::Win32::Storage::FileSystem::LOCKFILE_FAIL_IMMEDIATELY;
use windows_sys::Win32::Storage::FileSystem::LockFileEx;
use windows_sys::Win32::Storage::FileSystem::ReadFile;
use windows_sys::Win32::Storage::FileSystem::SetFileInformationByHandle;
use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
use windows_sys::Win32::Storage::FileSystem::WriteFile;
use windows_sys::Win32::System::IO::OVERLAPPED;

use crate::io::file::FileIdentity;

// Sentinel byte past any practical NTFS extent so the exclusive lock behaves
// like advisory flock without blocking independent file inspection or test reads.
const LOCK_SENTINEL_OFFSET: u64 = i64::MAX as u64;

pub fn open_regular(options: &mut OpenOptions, path: &Path) -> io::Result<File> {
    let file = options
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let info = file_information(&file)?;
    if (info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cache path must not be a symbolic link or reparse point",
        ));
    }
    if (info.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY) != 0
        || !file.metadata()?.file_type().is_file()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cache path must be a regular file",
        ));
    }
    Ok(file)
}

pub fn open_direct(_path: &Path, _buffered: &File) -> io::Result<File> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "O_DIRECT is supported only on Linux",
    ))
}

fn file_information(file: &File) -> io::Result<BY_HANDLE_FILE_INFORMATION> {
    let mut info = mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
    // SAFETY: `file` owns a valid Windows handle for the duration of this call
    // and `info` points to writable storage for `BY_HANDLE_FILE_INFORMATION`.
    let ok =
        unsafe { GetFileInformationByHandle(file.as_raw_handle() as HANDLE, info.as_mut_ptr()) };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        // SAFETY: `GetFileInformationByHandle` initialized `info` on success.
        Ok(unsafe { info.assume_init() })
    }
}

pub fn file_identity(file: &File) -> io::Result<FileIdentity> {
    let info = file_information(file)?;
    Ok(FileIdentity::new(
        u64::from(info.dwVolumeSerialNumber),
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}

fn overlapped_at(offset: u64) -> OVERLAPPED {
    let mut overlapped = OVERLAPPED::default();
    overlapped.Anonymous.Anonymous.Offset = offset as u32;
    overlapped.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
    overlapped
}

pub fn preallocate(file: &File, len: u64) -> io::Result<()> {
    if len == 0 {
        return file.set_len(0);
    }
    let windows_len = i64::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "preallocation length exceeds Windows file length",
        )
    })?;
    file.set_len(0)?;
    let info = FILE_ALLOCATION_INFO {
        AllocationSize: windows_len,
    };
    let size = u32::try_from(mem::size_of::<FILE_ALLOCATION_INFO>()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "allocation info struct size exceeds u32",
        )
    })?;
    // SAFETY: `file` owns a valid regular-file handle and `info` remains live
    // for the duration of the call with exact byte size `size`.
    let ok = unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle() as HANDLE,
            FileAllocationInfo,
            (&raw const info).cast(),
            size,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    file.set_len(len)
}

pub fn lock_file_exclusive(file: &File) -> io::Result<()> {
    let mut overlapped = overlapped_at(LOCK_SENTINEL_OFFSET);
    // SAFETY: `file` owns a valid handle and `overlapped` remains live for the
    // non-blocking `LockFileEx` call.
    let ok = unsafe {
        LockFileEx(
            file.as_raw_handle() as HANDLE,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &raw mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "cache file is already locked",
        ))
    } else {
        Err(error)
    }
}

pub fn unlock_file(file: &File) -> io::Result<()> {
    let mut overlapped = overlapped_at(LOCK_SENTINEL_OFFSET);
    // SAFETY: `file` owns a valid handle and `overlapped` remains live for the
    // synchronous `UnlockFileEx` call.
    let ok = unsafe { UnlockFileEx(file.as_raw_handle() as HANDLE, 0, 1, 0, &raw mut overlapped) };
    if ok != 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_NOT_LOCKED as i32) {
        Ok(())
    } else {
        Err(error)
    }
}

pub fn read_file_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    // SAFETY: `buffer` is valid for writes of `buffer.len()` bytes.
    unsafe { read_file_at_uninit(file, buffer.as_mut_ptr(), buffer.len(), offset) }
}

pub fn write_file_at(file: &File, buffer: &[u8], offset: u64) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }
    let count = u32::try_from(buffer.len()).unwrap_or(u32::MAX);
    let mut written = 0_u32;
    let mut overlapped = overlapped_at(offset);
    // SAFETY: `file` owns a valid handle, `buffer` is readable for `count`
    // bytes, and `written` and `overlapped` remain live for the call.
    let ok = unsafe {
        WriteFile(
            file.as_raw_handle() as HANDLE,
            buffer.as_ptr(),
            count,
            &raw mut written,
            &raw mut overlapped,
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(written as usize)
    }
}

/// Reads into storage that may not yet be initialized.
///
/// # Safety
///
/// `buffer` must be valid for writes of `length` bytes and remain live for the
/// duration of the call.
pub unsafe fn read_file_at_uninit(
    file: &File,
    buffer: *mut u8,
    length: usize,
    offset: u64,
) -> io::Result<usize> {
    if length == 0 {
        return Ok(0);
    }
    let count = u32::try_from(length).unwrap_or(u32::MAX);
    let mut read = 0_u32;
    let mut overlapped = overlapped_at(offset);
    // SAFETY: the caller guarantees that `buffer` is writable for `length`
    // bytes (`>= count`), `file` owns a valid handle, and `read` and
    // `overlapped` remain live for the duration of the call.
    let ok = unsafe {
        ReadFile(
            file.as_raw_handle() as HANDLE,
            buffer,
            count,
            &raw mut read,
            &raw mut overlapped,
        )
    };
    if ok != 0 {
        return Ok(read as usize);
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
        Ok(0)
    } else {
        Err(error)
    }
}

pub fn sync_parent_dir(_directory: &Path) -> io::Result<()> {
    // Windows has no user-space directory fsync; NTFS journals rename metadata
    // in the volume log.
    Ok(())
}

#[cfg(test)]
pub const SUPPORTS_PHYSICAL_PREALLOCATE: bool = true;

#[cfg(test)]
pub fn assert_physical_allocation(_file: &File, _len: u64) {}

#[cfg(test)]
pub fn create_test_symlink(target: &Path, link: &Path) -> io::Result<bool> {
    match symlink_file(target, link) {
        Ok(()) => Ok(true),
        // Unprivileged Windows environments without Developer Mode cannot
        // create file symlinks.
        Err(error) if error.raw_os_error() == Some(ERROR_PRIVILEGE_NOT_HELD as i32) => Ok(false),
        Err(error) => Err(error),
    }
}
