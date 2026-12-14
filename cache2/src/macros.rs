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

//! Crate-level platform and feature configuration switches.

macro_rules! cfg_unix {
    ($($item:item)*) => {
        $(
            #[cfg(unix)]
            $item
        )*
    };
}

macro_rules! cfg_windows {
    ($($item:item)*) => {
        $(
            #[cfg(windows)]
            $item
        )*
    };
}

macro_rules! cfg_unsupported_os {
    ($($item:item)*) => {
        $(
            #[cfg(not(any(unix, windows)))]
            $item
        )*
    };
}

macro_rules! cfg_mmap_index {
    ($($item:item)*) => {
        $(
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            $item
        )*
    };
}

macro_rules! cfg_heap_index {
    ($($item:item)*) => {
        $(
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            $item
        )*
    };
}

macro_rules! cfg_io_uring {
    ($($item:item)*) => {
        $(
            #[cfg(all(
                feature = "io-uring",
                target_os = "linux",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64",
                    target_arch = "riscv64",
                    target_arch = "loongarch64",
                    target_arch = "powerpc64"
                )
            ))]
            $item
        )*
    };
}

macro_rules! cfg_not_io_uring {
    ($($item:item)*) => {
        $(
            #[cfg(not(all(
                feature = "io-uring",
                target_os = "linux",
                any(
                    target_arch = "x86_64",
                    target_arch = "aarch64",
                    target_arch = "riscv64",
                    target_arch = "loongarch64",
                    target_arch = "powerpc64"
                )
            )))]
            $item
        )*
    };
}
