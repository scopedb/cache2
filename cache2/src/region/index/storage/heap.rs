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

//! Heap backing for the Region fixed-size index on platforms without `MAP_PRIVATE` recovery.

use std::fs::File;

use crate::io::file::read_exact_file_at;
use crate::region::index::storage::IndexStorageError;
use crate::region::index::storage::WARM_IMAGE_WRITE_BATCH_BYTES;
use crate::region::index::storage::try_vec;

pub const ANONYMOUS_BACKING_NAME: &str = "heap";
pub const WARM_BACKING_NAME: &str = "heap";
pub const COPY_ON_WRITE: bool = false;
pub const WARM_RECOVERY_FAILURE_REASON: &str = "index_heap_recovery_failed";

pub struct Backing {
    // Keep the allocation inside `Vec` rather than `Box<[u8]>` and derive
    // `data_pointer` after `Backing` reaches its final `Arc` slot so moving
    // `Backing` never invalidates cached pointer provenance.
    bytes: Vec<u8>,
}

impl Backing {
    pub fn anonymous(length: usize) -> Result<Self, IndexStorageError> {
        let mut bytes = try_vec(length, "anonymous index image")?;
        bytes.resize(length, 0);
        Ok(Self { bytes })
    }

    pub fn map_file_private(
        file: &File,
        file_offset: usize,
        image_len: usize,
    ) -> Result<(Self, usize), IndexStorageError> {
        let mut bytes = try_vec(image_len, "warm index image")?;
        bytes.resize(image_len, 0);
        let mut filled = 0_usize;
        while filled < image_len {
            let chunk = (image_len - filled).min(WARM_IMAGE_WRITE_BATCH_BYTES);
            let cursor = (file_offset as u64)
                .checked_add(filled as u64)
                .ok_or(IndexStorageError::SizeOverflow)?;
            read_exact_file_at(file, &mut bytes[filled..filled + chunk], cursor)?;
            filled += chunk;
        }
        Ok((Self { bytes }, 0))
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.bytes.as_mut_ptr()
    }
}
