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

//! Anonymous `mmap` backing for the Region fixed-size index.
//!
//! Both cold and warm opens reserve one anonymous virtual range (`MAP_PRIVATE |
//! MAP_ANON`) with zero file-backed VMAs. Warm recovery populates pages on
//! demand through positioned `pread`, making kernel `SIGBUS` from disk I/O
//! errors or external image truncation impossible.

use std::io;
use std::ptr;

use crate::region::index::storage::IndexStorageError;

pub const ANONYMOUS_BACKING_NAME: &str = "anonymous_mmap";
pub const WARM_BACKING_NAME: &str = "demand_paged_mmap";
pub const COPY_ON_WRITE: bool = false;
pub const WARM_RECOVERY_FAILURE_REASON: &str = "index_demand_paged_mmap_failed";

pub struct Backing {
    pointer: *mut u8,
    length: usize,
}

impl Backing {
    pub fn anonymous(length: usize) -> Result<Self, IndexStorageError> {
        let flags = libc::MAP_PRIVATE | libc::MAP_ANON;
        // SAFETY: the requested range is non-zero and bounded by `isize::MAX`.
        // Anonymous mappings ignore the file descriptor and offset.
        let mapped = unsafe {
            libc::mmap(
                ptr::null_mut(),
                length,
                libc::PROT_READ | libc::PROT_WRITE,
                flags,
                -1,
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return Err(io::Error::last_os_error().into());
        }
        Ok(Self {
            pointer: mapped.cast(),
            length,
        })
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.pointer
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
