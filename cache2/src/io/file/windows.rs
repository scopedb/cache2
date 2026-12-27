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

use std::cell::RefCell;
use std::fs::File;
use std::fs::OpenOptions;
use std::io;
use std::mem;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
#[cfg(test)]
use std::os::windows::fs::symlink_file;
use std::os::windows::io::AsRawHandle;
use std::os::windows::io::FromRawHandle;
use std::path;
use std::path::Path;
use std::ptr;

use windows_sys::Win32::Foundation::CloseHandle;
use windows_sys::Win32::Foundation::ERROR_HANDLE_EOF;
use windows_sys::Win32::Foundation::ERROR_INVALID_USER_BUFFER;
use windows_sys::Win32::Foundation::ERROR_IO_PENDING;
use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
use windows_sys::Win32::Foundation::ERROR_NOT_ENOUGH_QUOTA;
use windows_sys::Win32::Foundation::ERROR_NOT_LOCKED;
#[cfg(test)]
use windows_sys::Win32::Foundation::ERROR_PRIVILEGE_NOT_HELD;
use windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION;
use windows_sys::Win32::Foundation::HANDLE;
use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
use windows_sys::Win32::Storage::FileSystem::BY_HANDLE_FILE_INFORMATION;
use windows_sys::Win32::Storage::FileSystem::FILE_ALLOCATION_INFO;
use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_COMPRESSED;
use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_DIRECTORY;
use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_SPARSE_FILE;
use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OVERLAPPED;
use windows_sys::Win32::Storage::FileSystem::FILE_GENERIC_READ;
use windows_sys::Win32::Storage::FileSystem::FILE_GENERIC_WRITE;
use windows_sys::Win32::Storage::FileSystem::FILE_ID_INFO;
use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_DELETE;
use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;
use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_WRITE;
use windows_sys::Win32::Storage::FileSystem::FILE_STANDARD_INFO;
use windows_sys::Win32::Storage::FileSystem::FileAllocationInfo;
use windows_sys::Win32::Storage::FileSystem::FileIdInfo;
use windows_sys::Win32::Storage::FileSystem::FileStandardInfo;
use windows_sys::Win32::Storage::FileSystem::GetFileInformationByHandle;
use windows_sys::Win32::Storage::FileSystem::GetFileInformationByHandleEx;
use windows_sys::Win32::Storage::FileSystem::LOCKFILE_EXCLUSIVE_LOCK;
use windows_sys::Win32::Storage::FileSystem::LOCKFILE_FAIL_IMMEDIATELY;
use windows_sys::Win32::Storage::FileSystem::LockFileEx;
use windows_sys::Win32::Storage::FileSystem::MOVEFILE_REPLACE_EXISTING;
use windows_sys::Win32::Storage::FileSystem::MOVEFILE_WRITE_THROUGH;
use windows_sys::Win32::Storage::FileSystem::MoveFileExW;
use windows_sys::Win32::Storage::FileSystem::ReOpenFile;
use windows_sys::Win32::Storage::FileSystem::ReadFile;
use windows_sys::Win32::Storage::FileSystem::SetFileInformationByHandle;
use windows_sys::Win32::Storage::FileSystem::UnlockFileEx;
use windows_sys::Win32::Storage::FileSystem::WriteFile;
use windows_sys::Win32::System::IO::GetOverlappedResult;
use windows_sys::Win32::System::IO::OVERLAPPED;
use windows_sys::Win32::System::Threading::CreateEventW;
use windows_sys::Win32::System::Threading::ResetEvent;

use crate::io::file::FileIdentity;

// Sentinel byte past any practical NTFS extent so the exclusive lock behaves
// like advisory flock without blocking independent file inspection or test reads.
const LOCK_SENTINEL_OFFSET: u64 = i64::MAX as u64;

/// Independent kernel `FILE_OBJECT` opened with `FILE_FLAG_OVERLAPPED` so
/// read, write, and reclaim lanes and concurrent workers do not serialize on
/// Windows synchronous handle locks.
pub struct DataFile {
    io: File,
    lock_holder: Option<File>,
}

impl DataFile {
    #[cfg(test)]
    pub fn from_file(file: File) -> io::Result<Self> {
        Ok(Self {
            io: reopen_overlapped(&file)?,
            lock_holder: Some(file),
        })
    }

    pub fn from_locked_file(file: &File) -> io::Result<Self> {
        Ok(Self {
            io: reopen_overlapped(file)?,
            lock_holder: Some(file.try_clone()?),
        })
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            io: reopen_overlapped(&self.io)?,
            lock_holder: self.lock_holder.as_ref().map(File::try_clone).transpose()?,
        })
    }
}

struct ThreadEvent(HANDLE);

impl Drop for ThreadEvent {
    fn drop(&mut self) {
        // SAFETY: `self.0` was returned by `CreateEventW` and is closed once
        // when the owning worker thread exits.
        unsafe {
            CloseHandle(self.0);
        }
    }
}

fn reopen_overlapped(file: &File) -> io::Result<File> {
    // SAFETY: `file` owns a valid Windows handle. `ReOpenFile` creates a
    // distinct `FILE_OBJECT` for the same open file without resolving paths.
    let handle = unsafe {
        ReOpenFile(
            file.as_raw_handle() as HANDLE,
            FILE_GENERIC_READ | FILE_GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            FILE_FLAG_OVERLAPPED,
        )
    };
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `ReOpenFile` returned a fresh owned handle distinct from null
    // and `INVALID_HANDLE_VALUE`.
    Ok(unsafe { File::from_raw_handle(handle.cast()) })
}

fn with_thread_event<T>(operation: impl FnOnce(HANDLE) -> io::Result<T>) -> io::Result<T> {
    thread_local! {
        static EVENT: RefCell<Option<ThreadEvent>> = const { RefCell::new(None) };
    }

    EVENT.with(|slot| {
        let mut guard = slot.borrow_mut();
        let event = match &*guard {
            Some(existing) => existing.0,
            None => {
                // SAFETY: unnamed manual-reset event with default security and
                // initial non-signaled state.
                let created = unsafe { CreateEventW(ptr::null(), 1, 0, ptr::null()) };
                if created.is_null() {
                    return Err(io::Error::last_os_error());
                }
                guard.insert(ThreadEvent(created)).0
            }
        };
        // SAFETY: `event` is a valid manual-reset event handle owned exclusively
        // by the current thread for this synchronous wait.
        if unsafe { ResetEvent(event) } == 0 {
            return Err(io::Error::last_os_error());
        }
        operation(event)
    })
}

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
    let mut info = FILE_ID_INFO::default();
    let size = u32::try_from(mem::size_of::<FILE_ID_INFO>()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "file id info struct size exceeds u32",
        )
    })?;
    // SAFETY: `file` owns a valid Windows handle and `info` points to writable
    // storage of exact byte length `size`.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle() as HANDLE,
            FileIdInfo,
            (&raw mut info).cast(),
            size,
        )
    };
    if ok == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(FileIdentity::new(
        info.VolumeSerialNumber,
        u128::from_le_bytes(info.FileId.Identifier),
    ))
}

fn overlapped_at(offset: u64, event: HANDLE) -> OVERLAPPED {
    let mut overlapped = OVERLAPPED::default();
    overlapped.Anonymous.Anonymous.Offset = offset as u32;
    overlapped.Anonymous.Anonymous.OffsetHigh = (offset >> 32) as u32;
    overlapped.hEvent = event;
    overlapped
}

fn file_standard_info(file: &File) -> io::Result<FILE_STANDARD_INFO> {
    let mut info = FILE_STANDARD_INFO::default();
    let size = u32::try_from(mem::size_of::<FILE_STANDARD_INFO>()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "file standard info struct size exceeds u32",
        )
    })?;
    // SAFETY: `file` owns a valid Windows handle and `info` points to writable
    // storage of exact byte length `size`.
    let ok = unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle() as HANDLE,
            FileStandardInfo,
            (&raw mut info).cast(),
            size,
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(info)
    }
}

pub fn verify_supported_attributes(file: &File) -> io::Result<()> {
    let attributes = file_information(file)?.dwFileAttributes;
    if (attributes & (FILE_ATTRIBUTE_COMPRESSED | FILE_ATTRIBUTE_SPARSE_FILE)) != 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "compressed or sparse Windows files cannot guarantee physical preallocation",
        ));
    }
    Ok(())
}

pub fn verify_preallocated(file: &File, len: u64) -> io::Result<()> {
    if len == 0 {
        return Ok(());
    }
    let windows_len = i64::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "preallocation length exceeds Windows file length",
        )
    })?;
    verify_supported_attributes(file)?;
    let allocated = file_standard_info(file)?.AllocationSize;
    if allocated < windows_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Windows physical preallocation is missing required extent",
        ));
    }
    Ok(())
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
    verify_supported_attributes(file)?;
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
    file.set_len(len)?;
    verify_preallocated(file, len)
}

pub fn lock_file_exclusive(file: &File) -> io::Result<()> {
    let mut overlapped = overlapped_at(LOCK_SENTINEL_OFFSET, ptr::null_mut());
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
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

pub fn unlock_file(file: &File) -> io::Result<()> {
    let mut overlapped = overlapped_at(LOCK_SENTINEL_OFFSET, ptr::null_mut());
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

pub fn is_lock_contention(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::AlreadyExists
    ) || matches!(
        error.raw_os_error(),
        Some(code) if code == ERROR_LOCK_VIOLATION as i32 || code == ERROR_SHARING_VIOLATION as i32
    )
}

pub fn is_read_resource_exhaustion(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::OutOfMemory
        || matches!(
            error.raw_os_error(),
            Some(code)
                if code == ERROR_NOT_ENOUGH_QUOTA as i32
                    || code == ERROR_INVALID_USER_BUFFER as i32
        )
}

pub fn read_file_at(file: &File, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }
    let count = u32::try_from(buffer.len()).unwrap_or(u32::MAX);
    let mut read = 0_u32;
    let mut overlapped = overlapped_at(offset, ptr::null_mut());
    // SAFETY: `file` owns a valid synchronous handle, `buffer` is writable for
    // `count` bytes, and `read` and `overlapped` remain live for the call.
    let ok = unsafe {
        ReadFile(
            file.as_raw_handle() as HANDLE,
            buffer.as_mut_ptr(),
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

pub fn write_file_at(file: &File, buffer: &[u8], offset: u64) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }
    let count = u32::try_from(buffer.len()).unwrap_or(u32::MAX);
    let mut written = 0_u32;
    let mut overlapped = overlapped_at(offset, ptr::null_mut());
    // SAFETY: `file` owns a valid synchronous handle, `buffer` is readable for
    // `count` bytes, and `written` and `overlapped` remain live for the call.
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

pub fn read_data_file_at(file: &DataFile, buffer: &mut [u8], offset: u64) -> io::Result<usize> {
    // SAFETY: `buffer` is valid for writes of `buffer.len()` bytes.
    unsafe { read_data_file_at_uninit(file, buffer.as_mut_ptr(), buffer.len(), offset) }
}

pub fn write_data_file_at(file: &DataFile, buffer: &[u8], offset: u64) -> io::Result<usize> {
    if buffer.is_empty() {
        return Ok(0);
    }
    let count = u32::try_from(buffer.len()).unwrap_or(u32::MAX);
    let handle = file.io.as_raw_handle() as HANDLE;
    with_thread_event(|event| {
        let mut overlapped = overlapped_at(offset, event);
        // SAFETY: `handle` is an open overlapped file handle, `buffer` stays
        // live and readable until `GetOverlappedResult` completes below, and
        // `overlapped` with `event` remains live for the duration of the call.
        let ok = unsafe {
            WriteFile(
                handle,
                buffer.as_ptr(),
                count,
                ptr::null_mut(),
                &raw mut overlapped,
            )
        };
        if ok == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                return Err(error);
            }
        }
        let mut transferred = 0_u32;
        // SAFETY: waits until the overlapped operation completes so callers
        // never drop or reuse `buffer` while kernel I/O is still active.
        let done =
            unsafe { GetOverlappedResult(handle, &raw const overlapped, &raw mut transferred, 1) };
        if done == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(transferred as usize)
        }
    })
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
    let count = u32::try_from(length).unwrap_or(u32::MAX);
    let handle = file.io.as_raw_handle() as HANDLE;
    with_thread_event(|event| {
        let mut overlapped = overlapped_at(offset, event);
        // SAFETY: `handle` is an open overlapped file handle, `buffer` is
        // writable for `length` bytes (`>= count`) until `GetOverlappedResult`
        // completes below, and `overlapped` remains live throughout.
        let ok = unsafe { ReadFile(handle, buffer, count, ptr::null_mut(), &raw mut overlapped) };
        if ok == 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
                return Ok(0);
            }
            if error.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                return Err(error);
            }
        }
        let mut transferred = 0_u32;
        // SAFETY: waits until the overlapped read finishes so `buffer` holds
        // initialized bytes and is no longer accessed by kernel I/O.
        let done =
            unsafe { GetOverlappedResult(handle, &raw const overlapped, &raw mut transferred, 1) };
        if done != 0 {
            return Ok(transferred as usize);
        }
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) {
            Ok(0)
        } else {
            Err(error)
        }
    })
}

pub fn install_file(source: &Path, destination: &Path, replace: bool) -> io::Result<()> {
    let source_wide = encode_wide_path(source)?;
    let destination_wide = encode_wide_path(destination)?;
    let flags = if replace {
        MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH
    } else {
        MOVEFILE_WRITE_THROUGH
    };
    // SAFETY: both pointers reference NUL-terminated UTF-16 strings that stay
    // live across the synchronous write-through replacement call.
    let ok = unsafe { MoveFileExW(source_wide.as_ptr(), destination_wide.as_ptr(), flags) };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn encode_wide_path(path: &Path) -> io::Result<Vec<u16>> {
    let absolute = path::absolute(path)?;
    let mut raw = Vec::new();
    for unit in absolute.as_os_str().encode_wide() {
        if unit == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path contains an interior NUL character",
            ));
        }
        raw.push(unit);
    }

    let backslash = u16::from(b'\\');
    let slash = u16::from(b'/');
    let verbatim_prefix = [backslash, backslash, u16::from(b'?'), backslash];
    let device_prefix = [backslash, backslash, u16::from(b'.'), backslash];
    if raw.starts_with(&verbatim_prefix) || raw.starts_with(&device_prefix) {
        raw.push(0);
        return Ok(raw);
    }

    for unit in &mut raw {
        if *unit == slash {
            *unit = backslash;
        }
    }

    let mut encoded = Vec::with_capacity(raw.len() + 9);
    if raw.starts_with(&[backslash, backslash]) {
        encoded.extend_from_slice(&[
            backslash,
            backslash,
            u16::from(b'?'),
            backslash,
            u16::from(b'U'),
            u16::from(b'N'),
            u16::from(b'C'),
            backslash,
        ]);
        encoded.extend_from_slice(&raw[2..]);
    } else {
        encoded.extend_from_slice(&verbatim_prefix);
        encoded.extend_from_slice(&raw);
    }
    encoded.push(0);
    Ok(encoded)
}

pub fn sync_parent_dir(_directory: &Path) -> io::Result<()> {
    // Recovery image installation already passes `MOVEFILE_WRITE_THROUGH` on
    // `MoveFileExW`, and Windows has no user-space directory fsync.
    Ok(())
}

#[cfg(test)]
pub const SUPPORTS_PHYSICAL_PREALLOCATE: bool = true;

#[cfg(test)]
pub fn assert_physical_allocation(file: &File, len: u64) {
    let info = file_information(file).unwrap();
    assert_eq!(
        info.dwFileAttributes & (FILE_ATTRIBUTE_COMPRESSED | FILE_ATTRIBUTE_SPARSE_FILE),
        0
    );
    let allocated = u64::try_from(file_standard_info(file).unwrap().AllocationSize).unwrap_or(0);
    assert!(allocated >= len);
}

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

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::fixtures::TestDirectory;

    #[test]
    fn lock_contention_recognizes_sharing_and_lock_violations() {
        for code in [ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION] {
            let error = io::Error::from_raw_os_error(code as i32);
            assert!(is_lock_contention(&error));
            assert_eq!(error.raw_os_error(), Some(code as i32));
        }
    }

    #[test]
    fn read_resource_exhaustion_recognizes_quota_and_user_buffer_errors() {
        for code in [ERROR_NOT_ENOUGH_QUOTA, ERROR_INVALID_USER_BUFFER] {
            let error = io::Error::from_raw_os_error(code as i32);
            assert!(is_read_resource_exhaustion(&error));
            assert_eq!(error.raw_os_error(), Some(code as i32));
        }
    }

    #[test]
    fn replace_file_preserves_long_paths_without_long_path_opt_in() {
        let root = TestDirectory::new("long-replace");
        let deep = root
            .root
            .join("a".repeat(80))
            .join("b".repeat(80))
            .join("c".repeat(80));
        fs::create_dir_all(&deep).unwrap();
        let source = deep.join("recovery.image.next");
        let destination = deep.join("recovery.image");
        assert!(source.as_os_str().len() > 260);
        fs::write(&destination, b"old").unwrap();
        fs::write(&source, b"new").unwrap();

        assert_eq!(
            install_file(&source, &destination, false)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(fs::read(&destination).unwrap(), b"old");
        install_file(&source, &destination, true).unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        assert!(!source.exists());
    }
}
