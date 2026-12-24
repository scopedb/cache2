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

//! Copy-on-write and anonymous `mmap` backing for the Region fixed-size index.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd;
use std::ptr;

use crate::region::index::storage::IndexStorageError;

pub const ANONYMOUS_BACKING_NAME: &str = "anonymous_mmap";
pub const WARM_BACKING_NAME: &str = "file_private_mmap";
pub const COPY_ON_WRITE: bool = true;
pub const WARM_RECOVERY_FAILURE_REASON: &str = "index_private_mmap_failed";

pub struct Backing {
    pointer: *mut u8,
    length: usize,
}

impl Backing {
    pub fn anonymous(length: usize) -> Result<Self, IndexStorageError> {
        let flags = libc::MAP_PRIVATE | libc::MAP_ANON;
        Ok(Self::map(length, flags, -1)?)
    }

    pub fn map_file_private(
        file: &File,
        file_offset: usize,
        image_len: usize,
    ) -> Result<(Self, usize), IndexStorageError> {
        let mapping_len = file_offset
            .checked_add(image_len)
            .ok_or(IndexStorageError::SizeOverflow)?;
        Ok((
            Self::map(mapping_len, libc::MAP_PRIVATE, file.as_raw_fd())?,
            file_offset,
        ))
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.pointer
    }

    fn map(length: usize, flags: i32, fd: i32) -> io::Result<Self> {
        // SAFETY: the requested range is non-zero and bounded by `isize::MAX`.
        // Anonymous mappings ignore descriptor; file mappings use offset zero
        // after the caller verifies the file range.
        let mapped = unsafe {
            libc::mmap(
                ptr::null_mut(),
                length,
                libc::PROT_READ | libc::PROT_WRITE,
                flags,
                fd,
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            pointer: mapped.cast(),
            length,
        })
    }
}

impl Drop for Backing {
    fn drop(&mut self) {
        // SAFETY: this is the exact live range returned by `mmap`, owned by
        // this object and released once here.
        let result = unsafe { libc::munmap(self.pointer.cast(), self.length) };
        debug_assert_eq!(result, 0, "index image munmap failed");
    }
}

unsafe impl Send for Backing {}
unsafe impl Sync for Backing {}
