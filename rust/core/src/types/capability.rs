// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::fmt;

use serde::Deserialize;
use serde::Serialize;

const LIMIT_COUNT: usize = 6;

/// The strict storage contracts and planning limits supported by an operator.
///
/// [`OperatorInfo::capability`][crate::OperatorInfo::capability] reports the
/// effective capabilities of the composed operator, including its layers.
/// Conditional capabilities follow the
/// [conditional operation specification][crate::docs::specs::conditional_operations].
/// See the [checksum specification][crate::docs::specs::checksum] for
/// [`Self::write_with_checksum`].
///
/// See [`Hints`] for operational properties that inform caller decisions
/// independently of option validation.
#[derive(Copy, Clone, Default, PartialEq, Eq)]
pub struct Capability {
    bits: u128,
    limits: [u64; LIMIT_COUNT],
}

impl Capability {
    /// Return an empty capability with no flags or limits set.
    pub const fn new() -> Self {
        Self {
            bits: 0,
            limits: [0; LIMIT_COUNT],
        }
    }

    /// Export limits by their manifest slots, encoding unset limits as zero.
    #[doc(hidden)]
    pub const fn to_raw_limits(&self) -> [u64; LIMIT_COUNT] {
        self.limits
    }
}

/// Storage properties that help callers and layers choose how to use an operator.
///
/// [`OperatorInfo::hints`][crate::OperatorInfo::hints] reports the properties of
/// the composed stack. Option validation uses [`Capability`] independently.
#[derive(Copy, Clone, Default, PartialEq, Eq)]
pub struct Hints {
    bits: u8,
}

impl Hints {
    /// Return empty hints with all properties unset.
    pub const fn new() -> Self {
        Self { bits: 0 }
    }

    /// Export hints as a zero-extended word using the manifest bit indices.
    #[doc(hidden)]
    pub const fn to_raw_bits(&self) -> u64 {
        self.bits as u64
    }
}

// Check uniqueness and the allocated range while building masks from the manifest.
const fn checked_mask(indices: &[u32], start: u32, end: u32) -> u128 {
    let mut mask = 0;
    let mut position = 0;
    while position < indices.len() {
        let index = indices[position];
        assert!(index >= start && index < end);
        let bit = 1 << index;
        assert!(mask & bit == 0);
        mask |= bit;
        position += 1;
    }
    mask
}

pub(crate) enum OverrideField {
    Flag(fn(Capability, bool) -> Capability),
    Limit(fn(Capability, Option<u64>) -> Capability),
    ClearPresign,
    Hint(fn(Hints, bool) -> Hints),
}

macro_rules! capability_manifest {
    (
        domains {
            $(
                $(#[$domain_doc:meta])*
                $without:ident($start:literal..$end:literal) {
                    bits { $($(#[$doc:meta])* $bit:literal: $name:ident, $setter:ident;)* }
                    $(limits { $($(#[$limit_doc:meta])* $slot:literal: $limit:ident, $limit_setter:ident;)* })?
                }
            )*
        }
        dir($dir_start:literal..$dir_end:literal) {
            $(#[$dir_doc:meta])* $dir_bit:literal: $dir:ident, $dir_setter:ident;
        }
        derived {
            $(#[$derived_doc:meta])* $derived_bit:literal: $derived:ident = $($input:ident)|+;
        }
        hints { $($(#[$hint_doc:meta])* $hint_bit:literal: $hint:ident, $hint_setter:ident;)* }
    ) => {
        const _: () = {
            assert!(std::mem::size_of::<Capability>() == 64);
            assert!(std::mem::size_of::<Hints>() == 1);
            checked_mask(&[$($($bit,)*)* $dir_bit, $derived_bit], 0, u128::BITS);
            checked_mask(&[$dir_bit], $dir_start, $dir_end);
            checked_mask(&[$($hint_bit,)*], 0, u8::BITS);
            assert!(checked_mask(&[$($($($slot,)*)?)*], 0, LIMIT_COUNT as u32) == (1 << LIMIT_COUNT) - 1);
        };

        impl Capability {
            capability_manifest!(@flag $(#[$dir_doc])* $dir_bit: $dir, $dir_setter);

            $(
                $(capability_manifest!(@flag $(#[$doc])* $bit: $name, $setter);)*
                $($(
                    $(#[$limit_doc])*
                    pub const fn $limit(&self) -> Option<u64> {
                        match self.limits[$slot] {
                            0 => None,
                            value => Some(value),
                        }
                    }

                    #[doc = concat!("Set [`Self::", stringify!($limit), "`]. Zero clears the limit.")]
                    pub const fn $limit_setter(mut self, value: Option<u64>) -> Self {
                        self.limits[$slot] = match value {
                            Some(value) => value,
                            None => 0,
                        };
                        self
                    }
                )*)?

                $(#[$domain_doc])*
                pub const fn $without(mut self) -> Self {
                    const MASK: u128 = checked_mask(&[$($bit,)*], $start, $end);
                    self.bits &= !MASK;
                    $($(self.limits[$slot] = 0;)*)?
                    self
                }
            )*

            $(#[$derived_doc])*
            pub const fn $derived(&self) -> bool {
                $(self.$input())||+
            }

            /// Export flags by their manifest bit indices, starting with the least significant word.
            /// Includes the derived presign flag.
            #[doc(hidden)]
            pub const fn to_raw_bits(&self) -> [u64; 2] {
                let bits = self.bits | ((self.$derived() as u128) << $derived_bit);
                [bits as u64, (bits >> u64::BITS) as u64]
            }
        }

        impl Hints {
            $(capability_manifest!(@flag $(#[$hint_doc])* $hint_bit: $hint, $hint_setter);)*
        }

        #[deny(unreachable_patterns)]
        pub(crate) fn override_field(name: &str) -> Option<OverrideField> {
            let field = match name {
                $($(stringify!($name) => OverrideField::Flag(Capability::$setter),)*
                    $($(stringify!($limit) => OverrideField::Limit(Capability::$limit_setter),)*)?)*
                stringify!($dir) => OverrideField::Flag(Capability::$dir_setter),
                stringify!($derived) => OverrideField::ClearPresign,
                $(stringify!($hint) => OverrideField::Hint(Hints::$hint_setter),)*
                _ => return None,
            };
            Some(field)
        }

        capability_manifest!(@debug Capability, $($($name,)*)* $dir, $derived; $($($($limit,)*)?)*);
        capability_manifest!(@debug Hints, $($hint),*;);

        capability_manifest!(@serde Capability, CapabilitySnapshot, "Capability" {
            $($($name: bool = $setter,)* $($($limit: Option<u64> = $limit_setter,)*)?)*
            $dir: bool = $dir_setter,
        } derived { $derived });
        capability_manifest!(@serde Hints, HintsSnapshot, "Hints" { $($hint: bool = $hint_setter,)* });
    };
    (@flag $(#[$doc:meta])* $bit:literal: $name:ident, $setter:ident) => {
        $(#[$doc])*
        pub const fn $name(&self) -> bool {
            self.bits & (1 << $bit) != 0
        }

        #[doc = concat!("Set [`Self::", stringify!($name), "`].")]
        pub const fn $setter(mut self, value: bool) -> Self {
            if value {
                self.bits |= 1 << $bit;
            } else {
                self.bits &= !(1 << $bit);
            }
            self
        }
    };
    (@debug $ty:ident, $($flag:ident),*; $($limit:ident,)*) => {
        impl fmt::Debug for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                let mut debug = f.debug_struct(stringify!($ty));
                $(if self.$flag() { debug.field(stringify!($flag), &true); })*
                $(if let Some(value) = self.$limit() { debug.field(stringify!($limit), &value); })*
                debug.finish()
            }
        }
    };
    (@serde $ty:ident, $snapshot:ident, $snapshot_name:literal {
        $($name:ident: $field_ty:ty = $setter:ident,)*
    } $(derived { $derived:ident })?) => {
        #[derive(Default, Serialize, Deserialize)]
        #[serde(default, rename = $snapshot_name)]
        struct $snapshot {
            $($name: $field_ty,)*
            $(#[serde(skip_deserializing)] $derived: bool,)?
        }

        impl Serialize for $ty {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                $snapshot {
                    $($name: self.$name(),)*
                    $($derived: self.$derived(),)?
                }.serialize(serializer)
            }
        }

        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let snapshot = $snapshot::deserialize(deserializer)?;
                Ok(Self::new()$(.$setter(snapshot.$name))*)
            }
        }
    };
}

// The generator reads this invocation for names, documentation, ABI indices and slots.
// Keep existing indices and slots fixed. Allocate new indices within their domain.
capability_manifest! {
    domains {
        /// Clear all stat capabilities.
        without_stat(0..12) {
            bits {
                /// Indicates if the operator supports metadata retrieval operations.
                0: stat, with_stat;
                /// Indicates if conditional stat operations using If-Match are supported.
                1: stat_with_if_match, with_stat_with_if_match;
                /// Indicates if conditional stat operations using If-None-Match are supported.
                2: stat_with_if_none_match, with_stat_with_if_none_match;
                /// Indicates if conditional stat operations using version match are supported.
                3: stat_with_if_version_match, with_stat_with_if_version_match;
                /// Indicates if conditional stat operations using version non-match are supported.
                4: stat_with_if_version_not_match, with_stat_with_if_version_not_match;
                /// Indicates if conditional stat operations using If-Modified-Since are supported.
                5: stat_with_if_modified_since, with_stat_with_if_modified_since;
                /// Indicates if conditional stat operations using If-Unmodified-Since are supported.
                6: stat_with_if_unmodified_since, with_stat_with_if_unmodified_since;
                /// Indicates if versions stat operations are supported.
                7: stat_with_version, with_stat_with_version;
            }
        }

        /// Clear all read capabilities.
        without_read(12..24) {
            bits {
                /// Indicates if the operator supports read operations.
                12: read, with_read;
                /// Indicates if conditional read operations using If-Match are supported.
                13: read_with_if_match, with_read_with_if_match;
                /// Indicates if conditional read operations using If-None-Match are supported.
                14: read_with_if_none_match, with_read_with_if_none_match;
                /// Indicates if conditional read operations using version match are supported.
                15: read_with_if_version_match, with_read_with_if_version_match;
                /// Indicates if conditional read operations using version non-match are supported.
                16: read_with_if_version_not_match, with_read_with_if_version_not_match;
                /// Indicates if conditional read operations using If-Modified-Since are supported.
                17: read_with_if_modified_since, with_read_with_if_modified_since;
                /// Indicates if conditional read operations using If-Unmodified-Since are supported.
                18: read_with_if_unmodified_since, with_read_with_if_unmodified_since;
                /// Indicates if versions read operations are supported.
                19: read_with_version, with_read_with_version;
                /// Indicates if suffix read operations are supported.
                20: read_with_suffix, with_read_with_suffix;
            }
        }

        /// Clear all write capabilities and their limits.
        without_write(24..44) {
            bits {
                /// Indicates if the operator supports write operations.
                24: write, with_write;
                /// Indicates if multiple write operations can be performed on the same object.
                25: write_can_multi, with_write_can_multi;
                /// Indicates if writing empty content is supported.
                26: write_can_empty, with_write_can_empty;
                /// Indicates if append operations are supported.
                27: write_can_append, with_write_can_append;
                /// Indicates if an open, non-append writer can copy eligible byte ranges from
                /// existing objects without transferring the copied bytes through the client.
                /// Whole-object copy is a separate capability.
                28: write_can_copy_from, with_write_can_copy_from;
                /// Indicates if conditional write operations using If-Match are supported.
                29: write_with_if_match, with_write_with_if_match;
                /// Indicates if conditional write operations using If-None-Match are supported.
                30: write_with_if_none_match, with_write_with_if_none_match;
                /// Indicates if conditional write operations using version match are supported.
                31: write_with_if_version_match, with_write_with_if_version_match;
                /// Indicates if conditional write operations using version non-match are supported.
                32: write_with_if_version_not_match, with_write_with_if_version_not_match;
                /// Indicates if write operations can be conditional on object non-existence.
                33: write_with_if_not_exists, with_write_with_if_not_exists;
                /// Indicates if custom user metadata can be attached during write operations.
                34: write_with_user_metadata, with_write_with_user_metadata;
                /// Indicates if writes can set a lifetime for the new file.
                35: write_with_expires, with_write_with_expires;
                /// Indicates if non-append writes support native verification with a checksum
                /// algorithm selected by the service. Verification may cover only individual
                /// upload requests, parts, or blocks. Support for caller-selected algorithms
                /// and full-object verification depends on the service and write mode.
                /// OpenDAL rejects unsupported explicit checksum requests before performing I/O.
                36: write_with_checksum, with_write_with_checksum;
                /// Writers can reopen an upload and recover its contiguous prefix.
                37: write_with_resume_token, with_write_with_resume_token;
            }
            limits {
                /// Minimum size required for multipart uploads (except for the last part).
                /// For example, AWS S3 requires at least 5MiB per part.
                0: write_multi_min_size, with_write_multi_min_size;
                /// Maximum size supported for multipart uploads.
                /// For example, AWS S3 supports up to 5GiB per part in multipart uploads.
                1: write_multi_max_size, with_write_multi_max_size;
                /// Maximum total size supported for write operations.
                /// For example, Cloudflare D1 has a 1MB total size limit.
                2: write_total_max_size, with_write_total_max_size;
            }
        }

        /// Clear all delete capabilities and their limits.
        without_delete(44..56) {
            bits {
                /// Indicates if delete operations are supported.
                44: delete, with_delete;
                /// Indicates if versions delete operations are supported.
                45: delete_with_version, with_delete_with_version;
                /// Indicates if recursive delete operations are supported.
                46: delete_with_recursive, with_delete_with_recursive;
                /// Indicates if conditional delete operations using If-Match are supported.
                47: delete_with_if_match, with_delete_with_if_match;
                /// Indicates if conditional delete operations using If-None-Match are supported.
                48: delete_with_if_none_match, with_delete_with_if_none_match;
                /// Indicates if conditional delete operations using version match are supported.
                49: delete_with_if_version_match, with_delete_with_if_version_match;
                /// Indicates if conditional delete operations using version non-match are supported.
                50: delete_with_if_version_not_match, with_delete_with_if_version_not_match;
            }
            limits {
                /// Maximum size supported for single delete operations.
                5: delete_max_size, with_delete_max_size;
            }
        }

        /// Clear all copy capabilities and their limits.
        without_copy(56..72) {
            bits {
                /// Indicates if copy operations are supported.
                56: copy, with_copy;
                /// Indicates if conditional copy operations with if-not-exists are supported.
                57: copy_with_if_not_exists, with_copy_with_if_not_exists;
                /// Indicates if conditional copy operations with if-match are supported.
                58: copy_with_if_match, with_copy_with_if_match;
                /// Indicates if conditional copy operations with if-none-match are supported.
                59: copy_with_if_none_match, with_copy_with_if_none_match;
                /// Indicates if conditional copy operations using version match are supported.
                60: copy_with_if_version_match, with_copy_with_if_version_match;
                /// Indicates if conditional copy operations using version non-match are supported.
                61: copy_with_if_version_not_match, with_copy_with_if_version_not_match;
                /// Indicates if copy operations from a specific source version are supported.
                62: copy_with_source_version, with_copy_with_source_version;
                /// Indicates if copy operations can replace the destination's user metadata.
                63: copy_with_user_metadata, with_copy_with_user_metadata;
                /// Indicates if copy operations can replace the destination's whole metadata set, including on same-path copies.
                64: copy_with_replace_metadata, with_copy_with_replace_metadata;
                /// Indicates if copy operations can be split into multiple server-side tasks.
                65: copy_can_multi, with_copy_can_multi;
            }
            limits {
                /// Minimum size required for segmented copy tasks.
                3: copy_multi_min_size, with_copy_multi_min_size;
                /// Maximum size supported for segmented copy tasks.
                4: copy_multi_max_size, with_copy_multi_max_size;
            }
        }

        /// Clear all compose capabilities.
        without_compose(72..88) {
            bits {
                /// Indicates if the operator supports composing complete source objects.
                72: compose, with_compose;
                /// Indicates if custom user metadata can be attached during composition.
                73: compose_with_user_metadata, with_compose_with_user_metadata;
                /// Indicates if composition supports a destination ETag match condition.
                74: compose_with_if_match, with_compose_with_if_match;
                /// Indicates if composition supports a destination ETag non-match condition.
                75: compose_with_if_none_match, with_compose_with_if_none_match;
                /// Indicates if composition supports a destination version match condition.
                76: compose_with_if_version_match, with_compose_with_if_version_match;
                /// Indicates if composition supports a destination version non-match condition.
                77: compose_with_if_version_not_match, with_compose_with_if_version_not_match;
                /// Indicates if composition can require a missing destination.
                78: compose_with_if_not_exists, with_compose_with_if_not_exists;
                /// Indicates if composition can select a specific source version.
                79: compose_with_source_version, with_compose_with_source_version;
                /// Indicates if composition supports a source ETag match condition.
                80: compose_with_source_if_match, with_compose_with_source_if_match;
            }
        }

        /// Clear all restore capabilities.
        without_restore(88..94) {
            bits {
                /// Indicates if restore operations are supported.
                88: restore, with_restore;
                /// Indicates if restoring a specific version is supported.
                89: restore_with_version, with_restore_with_version;
                /// Indicates if conditional restore operations using if-not-exists are supported.
                90: restore_with_if_not_exists, with_restore_with_if_not_exists;
            }
        }

        /// Clear all rename capabilities.
        without_rename(94..100) {
            bits {
                /// Indicates if rename operations are supported.
                94: rename, with_rename;
                /// Indicates if conditional rename operations with if-not-exists are supported.
                95: rename_with_if_not_exists, with_rename_with_if_not_exists;
            }
        }

        /// Clear all list capabilities.
        without_list(100..110) {
            bits {
                /// Indicates if list operations are supported.
                100: list, with_list;
                /// Indicates if list operations support continuation from a specific point.
                101: list_with_start_after, with_list_with_start_after;
                /// Indicates if recursive listing is supported.
                102: list_with_recursive, with_list_with_recursive;
                /// Indicates if listing with versions included is supported.
                103: list_with_versions, with_list_with_versions;
                /// Indicates if listing with deleted files included is supported.
                104: list_with_deleted, with_list_with_deleted;
                /// Indicates if listing with a glob pattern is supported by this service stack.
                105: list_with_glob, with_list_with_glob;
                /// Supports opaque list checkpoints for native listing modes.
                106: list_with_resume_token, with_list_with_resume_token;
            }
        }

        /// Clear all presign capabilities.
        without_presign(110..120) {
            bits {
                /// Indicates if presigned URLs for read operations are supported.
                110: presign_read, with_presign_read;
                /// Indicates if presigned URLs for stat operations are supported.
                111: presign_stat, with_presign_stat;
                /// Indicates if presigned URLs for write operations are supported.
                112: presign_write, with_presign_write;
                /// Indicates if presigned URLs for delete operations are supported.
                113: presign_delete, with_presign_delete;
            }
        }

    }
    dir(120..128) {
        /// Indicates if directory creation is supported.
        120: create_dir, with_create_dir;
    }
    derived {
        /// Indicates if any operation supports presigned URL generation.
        114: presign = presign_read | presign_stat | presign_write | presign_delete;
    }
    hints {
        /// Independently constructed operators with the same configuration share storage.
        0: shared, with_shared;
        /// A file `a` and a directory prefix `a/b` can coexist.
        1: file_and_dir_coexist, with_file_and_dir_coexist;
        /// Stat resolves existing directories and returns `NotFound` for absent ones.
        2: dir_stat, with_dir_stat;
    }
}

const _: () = {
    const FIVE_GIB: u64 = 5 * 1024 * 1024 * 1024;
    const LIMIT: Capability = Capability::new().with_write_multi_max_size(Some(FIVE_GIB));
    assert!(matches!(LIMIT.write_multi_max_size(), Some(FIVE_GIB)));
    assert!(LIMIT.to_raw_limits()[1] == FIVE_GIB);
};

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn raw_snapshot_uses_stable_bit_words_and_limit_slots() {
        let cap = Capability::new()
            .with_stat(true)
            .with_copy_with_user_metadata(true)
            .with_copy_with_replace_metadata(true)
            .with_copy_can_multi(true)
            .with_presign_delete(true)
            .with_create_dir(true)
            .with_write_multi_min_size(Some(1))
            .with_write_multi_max_size(Some(5 << 30))
            .with_write_total_max_size(Some(3))
            .with_copy_multi_min_size(Some(4))
            .with_copy_multi_max_size(Some(5))
            .with_delete_max_size(Some(6));

        assert_eq!(
            cap.to_raw_bits(),
            [1 | (1 << 63), 3 | (1 << 49) | (1 << 50) | (1 << 56)]
        );
        assert_eq!(cap.to_raw_limits(), [1, 5 << 30, 3, 4, 5, 6]);
        assert_eq!(
            Hints::new()
                .with_shared(true)
                .with_dir_stat(true)
                .to_raw_bits(),
            0b101
        );
    }

    #[test]
    fn domain_masks_clear_associated_limits_and_preserve_other_domains() {
        let cap = Capability::new()
            .with_write(true)
            .with_write_with_checksum(true)
            .with_write_multi_min_size(Some(1024))
            .with_write_multi_max_size(Some(5 << 30))
            .with_write_total_max_size(Some(1 << 40))
            .with_copy(true)
            .with_copy_with_user_metadata(true)
            .with_copy_with_replace_metadata(true)
            .with_copy_can_multi(true)
            .with_copy_multi_min_size(Some(1024))
            .with_copy_multi_max_size(Some(5 << 30))
            .with_delete_with_recursive(true)
            .with_delete_max_size(Some(1000))
            .with_presign_read(true)
            .with_presign_stat(true)
            .with_list(true);

        assert_eq!(cap.with_write(false).write_multi_max_size(), Some(5 << 30));
        assert_eq!(
            cap.without_write().to_raw_limits(),
            [0, 0, 0, 1024, 5 << 30, 1000]
        );
        assert!(!cap.without_write().write_with_checksum());
        assert_eq!(
            cap.without_copy().to_raw_limits(),
            [1024, 5 << 30, 1 << 40, 0, 0, 1000]
        );
        assert!(!cap.without_copy().copy_with_user_metadata());
        assert!(!cap.without_copy().copy_with_replace_metadata());
        assert!(!cap.without_copy().copy_can_multi());
        assert_eq!(cap.without_delete().delete_max_size(), None);
        assert!(!cap.without_delete().delete_with_recursive());
        assert!(!cap.without_presign().presign());
        assert!(cap.without_presign().list());
    }

    #[test]
    fn sparse_named_snapshots_preserve_limits_and_ignore_obsolete_keys() -> serde_json::Result<()> {
        let cap: Capability = serde_json::from_value(json!({
            "read": true,
            "presign": true,
            "write_with_content_type": true,
            "future_contract": {},
            "write_multi_max_size": 5_u64 << 30,
            "delete_max_size": 0,
        }))?;
        assert_eq!(
            cap,
            Capability::new()
                .with_read(true)
                .with_write_multi_max_size(Some(5 << 30))
        );
        let cap = cap.with_presign_write(true);
        let snapshot = serde_json::to_value(cap)?;
        assert_eq!(snapshot["presign"], true);
        assert_eq!(snapshot["write_multi_max_size"], 5_u64 << 30);
        assert_eq!(snapshot["delete_max_size"], serde_json::Value::Null);
        assert!(snapshot.get("write_with_content_type").is_none());
        assert_eq!(serde_json::from_value::<Capability>(snapshot)?, cap);

        let hints: Hints = serde_json::from_value(json!({
            "file_and_dir_coexist": true,
            "future_hint": true,
        }))?;
        assert_eq!(hints, Hints::new().with_file_and_dir_coexist(true));
        assert_eq!(
            serde_json::to_value(hints)?,
            json!({
                "shared": false,
                "file_and_dir_coexist": true,
                "dir_stat": false,
            })
        );
        Ok(())
    }
}
