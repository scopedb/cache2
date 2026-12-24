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

use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use super::*;
use crate::Cache;
use crate::CacheConfig;
use crate::StorageOptions;
use crate::fixtures::sparse_golden;
use crate::memory::MemoryLookup;
use crate::memory::MemoryStore;
use crate::region::DeleteOutcome;
use crate::region::HotReclaimCandidate;
use crate::region::RegionReclaimStats;
use crate::region::footer::FOOTER_TRAILER_SIZE;
use crate::region::footer::FooterTrailer;
use crate::region::staging::FlushKind;
use crate::region::staging::StagedFlush;
use crate::region::staging::VolatileLookup;

fn trace_superblock(region_size: u64, region_count: u32) -> DataSuperblock {
    DataSuperblock {
        generation: 1,
        cache_uuid: persistent_id(0x31),
        data_identity: persistent_id(0x42),
        hash_seed: 0x517c_c1b7_2722_0a95,
        geometry: DataGeometry {
            data_file_len: DataGeometry::expected_file_len(region_size, region_count).unwrap(),
            region_size,
            region_count,
        },
        storage_fingerprint: 0xc207_0098,
    }
}

fn encode_tagged_payload(tag: u64, len: usize) -> Vec<u8> {
    assert!(len >= 8);
    let mut out = vec![(tag & 0xff) as u8; len];
    out[..8].copy_from_slice(&tag.to_le_bytes());
    out
}

fn decode_tagged_payload(bytes: &[u8]) -> u64 {
    assert!(bytes.len() >= 8);
    let mut head = [0_u8; 8];
    head.copy_from_slice(&bytes[..8]);
    u64::from_le_bytes(head)
}

fn find_key_for_shard(seed: u64, num_shards: usize, target_shard: usize, salt: u64) -> Vec<u8> {
    for attempt in 0_u64..10_000 {
        let candidate = format!("trace-k-s{target_shard}-{salt}-{attempt}").into_bytes();
        let hash = hash_key(seed, &candidate);
        if (hash as usize) % num_shards == target_shard {
            return candidate;
        }
    }
    panic!("unable to find deterministic key for shard {target_shard}");
}

struct TraceWriter {
    name: String,
    lines: Vec<String>,
}

impl TraceWriter {
    fn new(name: &str, num_shards: u32, num_regions: u32, reclaim_limit: usize) -> Self {
        let mut lines = Vec::new();
        lines.push(format!(
            "{{\"op\":\"init\",\"trace_name\":\"{name}\",\"num_shards\":{num_shards},\"num_regions\":{num_regions},\"reclaim_limit\":{reclaim_limit}}}"
        ));
        Self {
            name: name.to_owned(),
            lines,
        }
    }

    fn push(&mut self, line: String) {
        self.lines.push(line);
    }

    fn write_to_dir(&self, dir: &Path) -> PathBuf {
        let path = dir.join(format!("{}.jsonl", self.name));
        let mut body = String::new();
        for line in &self.lines {
            let _ = writeln!(body, "{line}");
        }
        fs::write(&path, body).unwrap();
        path
    }
}

#[derive(Clone, Copy, Debug)]
struct StagedRecordMeta {
    hash: u64,
    model_seq: u64,
    region_id: u32,
    model_offset: usize,
}

struct ProtocolHarness {
    _directory: TestDirectory,
    data_path: PathBuf,
    data: DataSuperblock,
    managed_memory: ManagedMemory,
    regions: Arc<RegionStore>,
    staging: AppendStaging,
    memory: MemoryStore,
    engine: IoEngine,
    io_recovery: IoRecovery,
    trace: TraceWriter,
    model_next_seq: u64,
    staged_reinsert_count: u64,
    active_entries: Vec<usize>,
    published_entries: Vec<usize>,
    active_physical_records: Vec<usize>,
    active_data_end: Vec<usize>,
    active_footerless: Vec<bool>,
    next_model_offset: Vec<usize>,
}

impl ProtocolHarness {
    fn new(
        name: &str,
        region_size: u64,
        num_regions: u32,
        num_shards: u32,
        reclaim_limit: usize,
    ) -> Self {
        let data = trace_superblock(region_size, num_regions);
        let managed_memory = data_path_memory();
        let index_storage = PartitionedIndexStorage::anonymous(256).unwrap();
        let regions = Arc::new(
            RegionStore::from_recovery(
                index_storage,
                empty_region_metadata(data, 256, num_shards).unwrap(),
            )
            .unwrap(),
        );
        regions.configure_reclaim_workers(reclaim_limit).unwrap();
        let staging = AppendStaging::try_new(
            num_shards as usize,
            region_size as usize,
            region_size,
            &managed_memory,
        )
        .unwrap();
        let l1_options = RuntimeOptions {
            l1_capacity_bytes: 2 * 1024 * 1024,
            l1_shards: 4,
            ..RuntimeOptions::default()
        };
        let memory = MemoryStore::for_runtime(&l1_options, 128).unwrap();
        let directory = TestDirectory::new(name);
        let data_path = directory.paths.data.clone();
        let (file, _) = FaultFile::open(&data_path).unwrap();
        file.set_len(data.geometry.data_file_len).unwrap();
        let engine = IoEngine::for_test(Arc::new(file), 4).unwrap();
        let io_recovery = IoRecovery::new(None);
        let shards = num_shards as usize;

        Self {
            _directory: directory,
            data_path,
            data,
            managed_memory,
            regions,
            staging,
            memory,
            engine,
            io_recovery,
            trace: TraceWriter::new(name, num_shards, num_regions, reclaim_limit),
            model_next_seq: u64::from(num_shards) + 1,
            staged_reinsert_count: 0,
            active_entries: vec![0; shards],
            published_entries: vec![0; shards],
            active_physical_records: vec![0; shards],
            active_data_end: vec![0; shards],
            active_footerless: vec![false; shards],
            next_model_offset: vec![0; shards],
        }
    }

    fn key_for_shard(&self, shard: usize, salt: u64) -> Vec<u8> {
        find_key_for_shard(self.data.hash_seed, self.regions.shard_count(), shard, salt)
    }

    fn current_active_region(&self, shard: usize) -> u32 {
        self.regions.lock_manager_for_test().active_regions()[shard]
    }

    fn put(&mut self, key: &[u8], val_tag: u64, payload_len: usize) -> StagedRecordMeta {
        let hash = hash_key(self.data.hash_seed, key);
        let shard = self.regions.append_shard(hash);
        let val = encode_tagged_payload(val_tag, payload_len);
        let rec_bytes = required_record_bytes(key.len(), val.len()).unwrap();
        let region_id = self.current_active_region(shard);
        let model_offset = self.next_model_offset[shard];
        let staged = self
            .regions
            .try_stage_value(&self.staging, shard, hash, rec_bytes, key, &val)
            .unwrap();
        let RegionStageValue::Staged {
            seqno,
            footerless_full,
            ..
        } = staged
        else {
            panic!("expected put to stage cleanly, got {staged:?}");
        };
        let model_seq = self.model_next_seq;
        assert_eq!(seqno, model_seq + self.staged_reinsert_count);
        self.model_next_seq += 1;
        assert!(self.memory.publish(hash, key, &val, seqno));

        self.next_model_offset[shard] += 32;
        self.active_entries[shard] += 1;
        self.active_physical_records[shard] += 1;
        let aligned = crate::region::record::aligned_record_start(
            self.active_data_end[shard] as u64,
            rec_bytes,
        )
        .unwrap() as usize;
        self.active_data_end[shard] = aligned + rec_bytes as usize;
        self.active_footerless[shard] = footerless_full;

        self.trace.push(format!(
            "{{\"op\":\"put\",\"key\":{hash},\"val\":{val_tag},\"expect_seq\":{model_seq},\"expect_region\":{region_id},\"expect_offset\":{model_offset}}}"
        ));
        self.emit_active_packing_check(shard, false);
        StagedRecordMeta {
            hash,
            model_seq,
            region_id,
            model_offset,
        }
    }

    fn put_l2(&mut self, key: &[u8], val_tag: u64, payload_len: usize) -> StagedRecordMeta {
        let hash = hash_key(self.data.hash_seed, key);
        let shard = self.regions.append_shard(hash);
        let val = encode_tagged_payload(val_tag, payload_len);
        let rec_bytes = required_record_bytes(key.len(), val.len()).unwrap();
        let region_id = self.current_active_region(shard);
        let model_offset = self.next_model_offset[shard];
        let staged = self
            .regions
            .try_stage_value(&self.staging, shard, hash, rec_bytes, key, &val)
            .unwrap();
        let RegionStageValue::Staged {
            seqno,
            footerless_full,
            ..
        } = staged
        else {
            panic!("expected put_l2 to stage cleanly, got {staged:?}");
        };
        let model_seq = self.model_next_seq;
        assert_eq!(seqno, model_seq + self.staged_reinsert_count);
        self.model_next_seq += 1;
        assert!(self.memory.delete(hash, key, seqno));

        self.next_model_offset[shard] += 32;
        self.active_entries[shard] += 1;
        self.active_physical_records[shard] += 1;
        let aligned = crate::region::record::aligned_record_start(
            self.active_data_end[shard] as u64,
            rec_bytes,
        )
        .unwrap() as usize;
        self.active_data_end[shard] = aligned + rec_bytes as usize;
        self.active_footerless[shard] = footerless_full;

        self.trace.push(format!(
            "{{\"op\":\"put_l2\",\"key\":{hash},\"val\":{val_tag},\"expect_seq\":{model_seq},\"expect_region\":{region_id},\"expect_offset\":{model_offset}}}"
        ));
        self.emit_active_packing_check(shard, false);
        StagedRecordMeta {
            hash,
            model_seq,
            region_id,
            model_offset,
        }
    }

    fn emit_active_packing_check(&mut self, shard: usize, warm_close: bool) {
        let region_size = self.data.geometry.region_size;
        let data_end = self.active_data_end[shard];
        let footerless = self.active_footerless[shard];
        let entry_count = if footerless {
            0
        } else {
            self.active_entries[shard]
        };
        let physical_records = self.active_physical_records[shard];
        self.trace.push(format!(
            "{{\"op\":\"packing_check\",\"region_size\":{region_size},\"data_end\":{data_end},\"entry_count\":{entry_count},\"physical_records\":{physical_records},\"footerless\":{footerless},\"warm_close\":{warm_close}}}"
        ));
    }

    fn delete(&mut self, key: &[u8]) {
        self.delete_inner(key, false, false);
    }

    fn delete_while_flushing(&mut self, key: &[u8]) {
        self.delete_inner(key, false, true);
    }

    fn delete_with_contended_index(&mut self, key: &[u8]) {
        self.delete_inner(key, true, false);
    }

    fn delete_inner(&mut self, key: &[u8], contended_index: bool, flushing_active: bool) {
        let hash = hash_key(self.data.hash_seed, key);
        let shard = self.regions.append_shard(hash);
        let had_unflushed = self.active_entries[shard] > self.published_entries[shard];
        let held_guard = if contended_index {
            Some(
                self.regions
                    .index
                    .storage()
                    .write_hash_partition(hash)
                    .unwrap(),
            )
        } else {
            None
        };
        let outcome = self.regions.try_delete_value(&self.staging, hash).unwrap();
        drop(held_guard);
        let DeleteOutcome::Deleted(seqno) = outcome else {
            panic!("expected delete to succeed, got {outcome:?}");
        };
        let model_seq = self.model_next_seq;
        assert_eq!(seqno, model_seq + self.staged_reinsert_count);
        self.model_next_seq += 1;
        assert!(self.memory.delete(hash, key, seqno));

        if (had_unflushed || flushing_active || contended_index) && !self.active_footerless[shard] {
            self.active_entries[shard] += 1;
            self.emit_active_packing_check(shard, false);
        }
        self.trace.push(format!(
            "{{\"op\":\"delete\",\"key\":{hash},\"index_contended\":{contended_index},\"expect_seq\":{model_seq}}}"
        ));
    }

    fn l1_evict(&mut self, key: &[u8]) {
        let hash = hash_key(self.data.hash_seed, key);
        let fence_seq = self.model_next_seq + self.staged_reinsert_count + 1024;
        assert!(self.memory.delete(hash, key, fence_seq));
        assert!(matches!(
            self.memory.lookup(hash, key),
            MemoryLookup::Miss(_)
        ));
        self.trace
            .push(format!("{{\"op\":\"l1_evict\",\"key\":{hash}}}"));
    }

    fn cuckoo_evict(&mut self, key: &[u8]) {
        let hash = hash_key(self.data.hash_seed, key);
        let _ = self.regions.index.delete(hash).unwrap();
        self.trace
            .push(format!("{{\"op\":\"cuckoo_evict\",\"key\":{hash}}}"));
    }

    fn get(&mut self, key: &[u8], promote_l1: bool, expect_val: Option<u64>) {
        let hash = hash_key(self.data.hash_seed, key);
        let shard = self.regions.append_shard(hash);
        let mut touched_index = false;

        let observed_tag: Option<u64> = match self.memory.lookup(hash, key) {
            MemoryLookup::Hit(val) => Some(decode_tagged_payload(&val)),
            MemoryLookup::Miss(token) => {
                match self
                    .staging
                    .lookup_volatile(shard, hash, key, |bytes: &[u8], seqno: u64| {
                        (bytes.to_vec(), seqno)
                    }) {
                    VolatileLookup::Hit((bytes, seqno)) => {
                        if promote_l1 {
                            let _ = self.memory.promote(token, hash, key, &bytes, seqno);
                        }
                        Some(decode_tagged_payload(&bytes))
                    }
                    VolatileLookup::Deleted => None,
                    VolatileLookup::Miss => {
                        touched_index = true;
                        if let Some(candidate) = self.regions.begin_point_read(hash) {
                            let desc =
                                describe_read(self.data.geometry, hash, candidate, true).unwrap();
                            let buf = self.managed_memory.try_read_buffer(desc.read_len).unwrap();
                            let slot = self.engine.try_reserve_read().unwrap();
                            let pending = self
                                .regions
                                .submit_value_read(&self.engine, slot, buf, desc)
                                .unwrap();
                            let completion = pending.wait(&self.engine);
                            let region_val =
                                self.regions.finish_value_read(completion, key).unwrap();
                            region_val.map(|rv| {
                                if promote_l1 {
                                    let _ = self.memory.promote(
                                        token,
                                        hash,
                                        key,
                                        rv.value(),
                                        rv.seqno(),
                                    );
                                }
                                decode_tagged_payload(rv.value())
                            })
                        } else {
                            None
                        }
                    }
                }
            }
        };

        assert_eq!(
            observed_tag, expect_val,
            "real Rust 4-tier lookup mismatch for trace {}",
            self.trace.name
        );

        let exp_json = match expect_val {
            Some(v) => v.to_string(),
            None => "null".to_owned(),
        };
        self.trace.push(format!(
            "{{\"op\":\"get\",\"key\":{hash},\"promote_l1\":{promote_l1},\"touch_heat\":{touched_index},\"expect_val\":{exp_json}}}"
        ));
    }

    fn flush_partial(&mut self, shard: usize) {
        let to_publish = self.active_entries[shard] - self.published_entries[shard];
        assert!(
            to_publish > 0,
            "flush_partial called with 0 pending entries"
        );
        let outcome = self
            .regions
            .flush_staging_shard(
                &self.staging,
                &self.engine,
                shard,
                FlushMode::Partial,
                BackgroundIoAttempt::new(&self.io_recovery, None),
            )
            .unwrap()
            .expect("expected partial flush outcome");
        assert!(!outcome.rotated);
        for _ in 0..to_publish {
            self.trace.push(format!(
                "{{\"op\":\"publish_active_step\",\"shard\":{shard}}}"
            ));
            self.trace.push(format!(
                "{{\"op\":\"advance_active_cut_step\",\"shard\":{shard}}}"
            ));
        }
        self.published_entries[shard] = self.active_entries[shard];
    }

    fn flush_full_seal(&mut self, shard: usize) -> u32 {
        let outgoing_region = self.current_active_region(shard);
        let to_publish = if self.active_footerless[shard] {
            1
        } else {
            self.active_entries[shard] - self.published_entries[shard]
        };
        let outcome = self
            .regions
            .flush_staging_shard(
                &self.staging,
                &self.engine,
                shard,
                FlushMode::FullSeal,
                BackgroundIoAttempt::new(&self.io_recovery, None),
            )
            .unwrap()
            .expect("expected full seal outcome");
        assert!(outcome.rotated);
        assert!(outcome.sealed_completed);
        let new_active = self.current_active_region(shard);
        self.model_next_seq += 1;

        self.trace.push(format!(
            "{{\"op\":\"pool_seal_and_rotate\",\"shard\":{shard},\"expect_active_region\":{new_active}}}"
        ));
        self.trace.push(format!(
            "{{\"op\":\"rotate_seal_to_flushing\",\"shard\":{shard},\"new_region\":{new_active}}}"
        ));
        for _ in 0..to_publish {
            self.trace.push(format!(
                "{{\"op\":\"publish_flushing_step\",\"shard\":{shard}}}"
            ));
            self.trace.push(format!(
                "{{\"op\":\"advance_flushing_cut_step\",\"shard\":{shard}}}"
            ));
        }
        self.trace
            .push(format!("{{\"op\":\"clear_flushing\",\"shard\":{shard}}}"));
        self.trace.push(format!(
            "{{\"op\":\"pool_complete_write_span\",\"shard\":{shard},\"region\":{outgoing_region}}}"
        ));

        self.active_entries[shard] = 0;
        self.published_entries[shard] = 0;
        self.active_physical_records[shard] = 0;
        self.active_data_end[shard] = 0;
        self.active_footerless[shard] = false;
        self.next_model_offset[shard] = 0;
        outgoing_region
    }

    fn prepare_reclaim_one(
        &mut self,
        cold_evicted: &[StagedRecordMeta],
    ) -> (
        RegionReclaimReceipt,
        Vec<(HotReclaimCandidate, Vec<u8>)>,
        RegionReclaimStats,
    ) {
        let receipt = self
            .regions
            .begin_reclaim()
            .unwrap()
            .expect("expected a reclaimable sealed Region");
        self.trace.push(format!(
            "{{\"op\":\"pool_begin_reclaim\",\"expect_region\":{}}}",
            receipt.region_id
        ));

        let mut stats = RegionReclaimStats::default();
        let mut hot_with_slices = Vec::new();

        if receipt.footer_len > 0 {
            let region_abs = self.regions.reclaim_absolute(receipt).unwrap();
            let mut region_bytes = vec![0_u8; receipt.used_offset as usize];
            let inspect = File::open(&self.data_path).unwrap();
            read_exact_file_at(&inspect, &mut region_bytes, region_abs).unwrap();
            let footer_len = receipt.footer_len as usize;
            let footer_start = region_bytes.len() - footer_len;
            let entries_len = footer_len - FOOTER_TRAILER_SIZE;
            let trailer =
                FooterTrailer::decode(&region_bytes[footer_start + entries_len..]).unwrap();
            let mut hot = Vec::new();
            self.regions
                .reclaim_prepare_footer_entries(
                    receipt,
                    &region_bytes[footer_start..footer_start + entries_len],
                    trailer.data_end_offset,
                    16,
                    &mut stats,
                    &mut hot,
                )
                .unwrap();
            for c in cold_evicted {
                if c.region_id == receipt.region_id {
                    self.trace.push(format!(
                        "{{\"op\":\"reclaim_cold_evict\",\"key\":{},\"region\":{},\"offset\":{}}}",
                        c.hash, c.region_id, c.model_offset
                    ));
                }
            }
            for candidate in hot {
                let start = candidate.location.offset() as usize;
                let end = trailer.data_end_offset as usize;
                hot_with_slices.push((candidate, region_bytes[start..end].to_vec()));
            }
        } else {
            let region_abs = self.regions.reclaim_absolute(receipt).unwrap();
            let read_len = 4096.min(receipt.used_offset as usize);
            let mut header_page = vec![0_u8; read_len];
            let inspect = File::open(&self.data_path).unwrap();
            read_exact_file_at(&inspect, &mut header_page, region_abs).unwrap();
            stats = self
                .regions
                .reclaim_single_footerless_header(receipt, &header_page, ReinsertBudget::Standard)
                .unwrap();
            for c in cold_evicted {
                if c.region_id == receipt.region_id {
                    self.trace.push(format!(
                        "{{\"op\":\"reclaim_cold_evict\",\"key\":{},\"region\":{},\"offset\":{}}}",
                        c.hash, c.region_id, c.model_offset
                    ));
                }
            }
        }

        (receipt, hot_with_slices, stats)
    }

    fn run_hot_candidate_reinsert(
        &mut self,
        receipt: RegionReclaimReceipt,
        candidate: HotReclaimCandidate,
        slice: &[u8],
        meta: StagedRecordMeta,
        val_tag: u64,
        expect_staged: bool,
    ) {
        let mut budget = self.data.geometry.region_size;
        let mut accepting = true;
        let mut stats = RegionReclaimStats::default();
        let mut observed_staged = false;
        let regions = Arc::clone(&self.regions);
        let staging = &self.staging;
        let mut staged_shard_and_bytes: Option<(usize, usize)> = None;

        regions
            .reclaim_process_hot_candidate(
                receipt,
                candidate,
                slice,
                &mut budget,
                &mut accepting,
                &mut stats,
                |record| {
                    let expected_shard = regions.append_shard(record.hash);
                    let record_bytes = record.record_bytes as usize;
                    let (canonical_shard, outcome) = regions.try_stage_reinsert(staging, record)?;
                    assert_eq!(canonical_shard, expected_shard);
                    Ok(match outcome {
                        RegionStageReinsert::Value(RegionStageValue::Staged { .. }) => {
                            observed_staged = true;
                            staged_shard_and_bytes = Some((canonical_shard, record_bytes));
                            ReinsertStageOutcome::Staged
                        }
                        RegionStageReinsert::SkippedStale { index_removed } => {
                            ReinsertStageOutcome::SkippedStale { index_removed }
                        }
                        RegionStageReinsert::Value(_) => ReinsertStageOutcome::RejectedPressure,
                    })
                },
            )
            .unwrap();

        assert_eq!(observed_staged, expect_staged);
        if let Some((shard, record_bytes)) = staged_shard_and_bytes {
            self.staged_reinsert_count += 1;
            self.next_model_offset[shard] += 32;
            self.active_entries[shard] += 1;
            self.active_physical_records[shard] += 1;
            let aligned = crate::region::record::aligned_record_start(
                self.active_data_end[shard] as u64,
                record_bytes as u32,
            )
            .unwrap() as usize;
            self.active_data_end[shard] = aligned + record_bytes;
            self.emit_active_packing_check(shard, false);
        }

        self.trace.push(format!(
            "{{\"op\":\"guarded_reinsert\",\"key\":{},\"val\":{val_tag},\"orig_seq\":{},\"prev_region\":{},\"prev_offset\":{},\"expect_staged\":{expect_staged}}}",
            meta.hash, meta.model_seq, meta.region_id, meta.model_offset
        ));
    }

    fn finish_reclaim(&mut self, receipt: RegionReclaimReceipt) {
        self.regions.complete_reclaim(receipt).unwrap();
        assert_eq!(
            self.regions.region_generations[receipt.region_id as usize].load(Ordering::Acquire),
            0
        );
        self.trace.push(format!(
            "{{\"op\":\"complete_reclaim\",\"region\":{}}}",
            receipt.region_id
        ));
        self.trace.push(format!(
            "{{\"op\":\"pool_finish_reclaim\",\"region\":{}}}",
            receipt.region_id
        ));
    }
}

fn trace_01_put_and_l1_hit(out_dir: &Path) {
    let mut h = ProtocolHarness::new("01_put_and_l1_hit", 64 * 1024, 5, 2, 1);
    let k0 = h.key_for_shard(0, 1);
    let k1 = h.key_for_shard(1, 2);
    h.put(&k0, 1001, 64);
    h.put(&k1, 1002, 128);
    h.get(&k0, true, Some(1001));
    h.get(&k1, true, Some(1002));
    h.trace.write_to_dir(out_dir);
}

fn trace_02_put_l2_bypasses_l1_and_promotes_on_get(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "02_put_l2_bypasses_l1_and_promotes_on_get",
        64 * 1024,
        5,
        2,
        1,
    );
    let k = h.key_for_shard(1, 10);
    h.put_l2(&k, 2001, 96);
    assert!(matches!(
        h.memory.lookup(hash_key(h.data.hash_seed, &k), &k),
        MemoryLookup::Miss(_)
    ));
    h.get(&k, false, Some(2001));
    assert!(matches!(
        h.memory.lookup(hash_key(h.data.hash_seed, &k), &k),
        MemoryLookup::Miss(_)
    ));
    h.get(&k, true, Some(2001));
    assert!(matches!(
        h.memory.lookup(hash_key(h.data.hash_seed, &k), &k),
        MemoryLookup::Hit(_)
    ));
    h.trace.write_to_dir(out_dir);
}

fn trace_03_overwrite_monotonic_seqno_put_then_put_l2(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "03_overwrite_monotonic_seqno_put_then_put_l2",
        64 * 1024,
        5,
        2,
        1,
    );
    let k = h.key_for_shard(0, 20);
    h.put(&k, 3001, 64);
    h.get(&k, true, Some(3001));
    h.put_l2(&k, 3002, 64);
    h.get(&k, true, Some(3002));
    h.put(&k, 3003, 64);
    h.flush_partial(0);
    h.l1_evict(&k);
    h.get(&k, true, Some(3003));
    h.trace.write_to_dir(out_dir);
}

fn trace_04_delete_empty_active_not_needed_fast_path(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "04_delete_empty_active_not_needed_fast_path",
        64 * 1024,
        5,
        2,
        1,
    );
    let k = h.key_for_shard(0, 30);
    let hash = hash_key(h.data.hash_seed, &k);
    h.put(&k, 4001, 64);
    h.flush_partial(0);
    h.delete(&k);
    assert!(!h.staging.has_unflushed_hash(0, hash).unwrap());
    h.get(&k, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_05_delete_nonempty_active_appends_tombstone(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "05_delete_nonempty_active_appends_tombstone",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_victim = h.key_for_shard(1, 40);
    let k_bystander = h.key_for_shard(1, 41);
    h.put(&k_victim, 5001, 64);
    h.flush_partial(1);
    h.put(&k_bystander, 5002, 64);
    h.delete(&k_victim);
    h.get(&k_victim, true, None);
    h.flush_partial(1);
    h.get(&k_victim, true, None);
    h.get(&k_bystander, true, Some(5002));
    h.trace.write_to_dir(out_dir);
}

fn trace_06_delete_contended_index_partition_tombstone_fallback(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "06_delete_contended_index_partition_tombstone_fallback",
        64 * 1024,
        5,
        2,
        1,
    );
    let k = h.key_for_shard(0, 50);
    let hash = hash_key(h.data.hash_seed, &k);
    h.put(&k, 6001, 64);
    h.flush_partial(0);
    assert!(!h.staging.has_unflushed_hash(0, hash).unwrap());
    h.delete_with_contended_index(&k);
    assert!(h.staging.has_unflushed_hash(0, hash).unwrap());
    h.get(&k, true, None);
    h.flush_partial(0);
    assert!(h.regions.begin_point_read(hash).is_none());
    h.get(&k, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_07_partial_flush_and_l1_evict_l2_hit(out_dir: &Path) {
    let mut h = ProtocolHarness::new("07_partial_flush_and_l1_evict_l2_hit", 64 * 1024, 5, 2, 1);
    let k1 = h.key_for_shard(0, 71);
    let k2 = h.key_for_shard(0, 72);
    let k3 = h.key_for_shard(1, 73);
    h.put(&k1, 7001, 128);
    h.put(&k2, 7002, 256);
    h.put(&k3, 7003, 128);
    h.flush_partial(0);
    h.flush_partial(1);
    h.l1_evict(&k1);
    h.l1_evict(&k2);
    h.l1_evict(&k3);
    h.get(&k1, true, Some(7001));
    h.get(&k2, false, Some(7002));
    h.get(&k3, true, Some(7003));
    h.trace.write_to_dir(out_dir);
}

fn trace_08_full_seal_double_buffer_zero_read_hole(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "08_full_seal_double_buffer_zero_read_hole",
        64 * 1024,
        5,
        2,
        1,
    );
    let k1 = h.key_for_shard(0, 81);
    let k2 = h.key_for_shard(0, 82);
    h.put(&k1, 8001, 128);
    h.put(&k2, 8002, 128);
    h.l1_evict(&k1);
    h.l1_evict(&k2);
    // Stage 1: active volatile hit
    h.get(&k1, false, Some(8001));

    // Step manually through double-buffer rotation to probe EVERY visibility window!
    let shard = 0;
    let outgoing_region = h.current_active_region(shard);
    let shard_gate = h.regions.lock_append_for_test(shard);
    let mut rotated_receipt = None;
    let job = h
        .staging
        .take_full_seal(
            shard,
            |region_id, start, end, live, max_seqno, footer_len| {
                let (span, rotation) = h
                    .regions
                    .lock_manager_for_test()
                    .begin_seal_span(
                        shard, region_id, start, end, live, max_seqno, footer_len, true,
                    )
                    .unwrap();
                rotated_receipt = rotation;
                Ok(span)
            },
        )
        .unwrap()
        .unwrap();
    let receipt = rotated_receipt.unwrap();
    h.regions.region_generations[receipt.activated_region_id as usize]
        .store(receipt.activated_created_seqno, Ordering::Release);
    drop(shard_gate);

    let new_active = receipt.activated_region_id;
    h.model_next_seq += 1;
    h.active_entries[shard] = 0;
    h.published_entries[shard] = 0;
    h.active_physical_records[shard] = 0;
    h.active_data_end[shard] = 0;
    h.active_footerless[shard] = false;
    h.next_model_offset[shard] = 0;

    h.trace.push(format!(
        "{{\"op\":\"pool_seal_and_rotate\",\"shard\":{shard},\"expect_active_region\":{new_active}}}"
    ));
    h.trace.push(format!(
        "{{\"op\":\"rotate_seal_to_flushing\",\"shard\":{shard},\"new_region\":{new_active}}}"
    ));

    // Stage 2: hit in `flushing` before disk I/O or index publish!
    h.get(&k1, false, Some(8001));
    h.get(&k2, false, Some(8002));

    let StagedFlush {
        span,
        buffer,
        kind,
        footer_base_offset,
        publish_start_entry,
        publish_end_entry,
        reinsert_overrides,
        footerless_single,
    } = job;
    {
        let mut attempt = BackgroundIoAttempt::new(&h.io_recovery, None);
        let FlushKind::FullSeal { segment } = kind else {
            panic!("expected FullSeal FlushKind::FullSeal");
        };
        if let Some(seg) = segment {
            h.regions
                .execute_write_segment(&h.engine, span.region_id, seg, &mut attempt)
                .unwrap();
        }
        attempt.finish();
    }
    assert!(
        h.regions
            .lock_manager_for_test()
            .complete_write_span(span)
            .unwrap()
    );
    h.trace.push(format!(
        "{{\"op\":\"pool_complete_write_span\",\"shard\":{shard},\"region\":{outgoing_region}}}"
    ));

    // Stage 3: publish entry 0 (`k1`) into RegionIndex while `flushed_entry_count` is still 0
    // (overlap!)
    h.regions
        .publish_memtable_entries(
            span.region_id,
            &buffer,
            footer_base_offset,
            publish_start_entry,
            publish_start_entry + 1,
            &reinsert_overrides,
            footerless_single,
        )
        .unwrap();
    h.trace.push(format!(
        "{{\"op\":\"publish_flushing_step\",\"shard\":{shard}}}"
    ));
    h.get(&k1, false, Some(8001));

    // Stage 4: advance `flushed_entry_count` past entry 0 (`k1` now resolves via RegionIndex!)
    buffer.advance_flushed_entry_count(publish_start_entry + 1);
    h.trace.push(format!(
        "{{\"op\":\"advance_flushing_cut_step\",\"shard\":{shard}}}"
    ));
    h.get(&k1, false, Some(8001));
    h.get(&k2, false, Some(8002));

    // Stage 5: publish entry 1 (`k2`), advance cut, and clear `flushing`
    h.regions
        .publish_memtable_entries(
            span.region_id,
            &buffer,
            footer_base_offset,
            publish_start_entry + 1,
            publish_end_entry,
            &reinsert_overrides,
            footerless_single,
        )
        .unwrap();
    h.trace.push(format!(
        "{{\"op\":\"publish_flushing_step\",\"shard\":{shard}}}"
    ));
    buffer.advance_flushed_entry_count(publish_end_entry);
    h.trace.push(format!(
        "{{\"op\":\"advance_flushing_cut_step\",\"shard\":{shard}}}"
    ));
    h.staging.finish_success(span, buffer, None).unwrap();
    h.trace
        .push(format!("{{\"op\":\"clear_flushing\",\"shard\":{shard}}}"));

    h.get(&k1, true, Some(8001));
    h.get(&k2, true, Some(8002));
    h.trace.write_to_dir(out_dir);
}

fn trace_09_write_into_new_active_while_outgoing_flushing(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "09_write_into_new_active_while_outgoing_flushing",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_overwritten = h.key_for_shard(1, 91);
    let k_deleted = h.key_for_shard(1, 92);
    h.put(&k_overwritten, 9001, 64);
    h.put(&k_deleted, 9002, 64);

    let shard = 1;
    let outgoing_region = h.current_active_region(shard);
    let shard_gate = h.regions.lock_append_for_test(shard);
    let mut rotated_receipt = None;
    let job = h
        .staging
        .take_full_seal(
            shard,
            |region_id, start, end, live, max_seqno, footer_len| {
                let (span, rotation) = h
                    .regions
                    .lock_manager_for_test()
                    .begin_seal_span(
                        shard, region_id, start, end, live, max_seqno, footer_len, true,
                    )
                    .unwrap();
                rotated_receipt = rotation;
                Ok(span)
            },
        )
        .unwrap()
        .unwrap();
    let receipt = rotated_receipt.unwrap();
    h.regions.region_generations[receipt.activated_region_id as usize]
        .store(receipt.activated_created_seqno, Ordering::Release);
    drop(shard_gate);

    let new_active = receipt.activated_region_id;
    h.model_next_seq += 1;
    h.active_entries[shard] = 0;
    h.published_entries[shard] = 0;
    h.active_physical_records[shard] = 0;
    h.active_data_end[shard] = 0;
    h.active_footerless[shard] = false;
    h.next_model_offset[shard] = 0;

    h.trace.push(format!(
        "{{\"op\":\"pool_seal_and_rotate\",\"shard\":{shard},\"expect_active_region\":{new_active}}}"
    ));
    h.trace.push(format!(
        "{{\"op\":\"rotate_seal_to_flushing\",\"shard\":{shard},\"new_region\":{new_active}}}"
    ));

    // Concurrent overwrite & delete land in NEW `active` BEFORE `flushing` publishes!
    h.put_l2(&k_overwritten, 9999, 64);
    h.delete_while_flushing(&k_deleted);

    let StagedFlush {
        span,
        buffer,
        kind,
        footer_base_offset,
        publish_start_entry,
        publish_end_entry,
        reinsert_overrides,
        footerless_single,
    } = job;
    let mut attempt = BackgroundIoAttempt::new(&h.io_recovery, None);
    if let FlushKind::FullSeal { segment: Some(seg) } = kind {
        h.regions
            .execute_write_segment(&h.engine, span.region_id, seg, &mut attempt)
            .unwrap();
    }
    assert!(
        h.regions
            .lock_manager_for_test()
            .complete_write_span(span)
            .unwrap()
    );
    h.regions
        .publish_memtable_entries(
            span.region_id,
            &buffer,
            footer_base_offset,
            publish_start_entry,
            publish_end_entry,
            &reinsert_overrides,
            footerless_single,
        )
        .unwrap();
    buffer.advance_flushed_entry_count(publish_end_entry);
    h.staging.finish_success(span, buffer, None).unwrap();
    attempt.finish();

    for _ in 0..2 {
        h.trace.push(format!(
            "{{\"op\":\"publish_flushing_step\",\"shard\":{shard}}}"
        ));
        h.trace.push(format!(
            "{{\"op\":\"advance_flushing_cut_step\",\"shard\":{shard}}}"
        ));
    }
    h.trace
        .push(format!("{{\"op\":\"clear_flushing\",\"shard\":{shard}}}"));
    h.trace.push(format!(
        "{{\"op\":\"pool_complete_write_span\",\"shard\":{shard},\"region\":{outgoing_region}}}"
    ));

    // Even after delayed `flushing` publication wrote old entries into RegionIndex,
    // new `active` volatile barriers mask stale `9001` and deleted `9002`!
    h.get(&k_overwritten, false, Some(9999));
    h.get(&k_deleted, true, None);
    h.flush_partial(shard);
    h.get(&k_overwritten, true, Some(9999));
    h.get(&k_deleted, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_10_cuckoo_displacement_eviction_safe_miss(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "10_cuckoo_displacement_eviction_safe_miss",
        64 * 1024,
        5,
        2,
        1,
    );
    let k = h.key_for_shard(0, 100);
    h.put(&k, 10_001, 128);
    h.flush_partial(0);
    h.l1_evict(&k);
    h.get(&k, false, Some(10_001));
    h.cuckoo_evict(&k);
    h.get(&k, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_11_footerless_single_oversized_admit_seal_read(out_dir: &Path) {
    let region_size = 64 * 1024;
    let mut h = ProtocolHarness::new(
        "11_footerless_single_oversized_admit_seal_read",
        region_size,
        5,
        2,
        1,
    );
    let k = h.key_for_shard(0, 110);
    // `required_record_bytes(k.len(), payload_len) == 65_504 > 65_536 - 80 = 65_456`
    let payload_len = (region_size as usize) - 64 - k.len();
    h.put(&k, 11_001, payload_len);
    assert!(h.active_footerless[0]);
    h.flush_full_seal(0);
    h.l1_evict(&k);
    h.get(&k, true, Some(11_001));
    h.trace.write_to_dir(out_dir);
}

fn trace_12_footerless_single_delete_and_reclaim(out_dir: &Path) {
    let region_size = 64 * 1024;
    let mut h = ProtocolHarness::new(
        "12_footerless_single_delete_and_reclaim",
        region_size,
        5,
        2,
        1,
    );
    let k_big_deleted = h.key_for_shard(0, 120);
    let k_big_cold = h.key_for_shard(1, 121);
    let k_other = h.key_for_shard(0, 122);
    let payload_del_len = (region_size as usize) - 64 - k_big_deleted.len();
    let payload_cold_len = (region_size as usize) - 64 - k_big_cold.len();
    h.put(&k_big_deleted, 12_001, payload_del_len);
    assert!(h.active_footerless[0]);
    let meta_cold = h.put(&k_big_cold, 12_002, payload_cold_len);
    assert!(h.active_footerless[1]);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.put(&k_other, 12_003, 128);
    // Delete the sealed footerless single-record entry on Region 0, then reclaim
    // both footerless Regions via 4 KiB header-only `reclaim_single_footerless_header`!
    h.delete(&k_big_deleted);
    h.get(&k_big_deleted, true, None);
    h.l1_evict(&k_big_cold);
    let (receipt_del, hot_del, stats_del) = h.prepare_reclaim_one(&[]);
    assert!(hot_del.is_empty());
    assert_eq!(stats_del.records_scanned, 1);
    assert_eq!(stats_del.records_removed, 0);
    assert_eq!(stats_del.bytes_read, 4096);
    h.finish_reclaim(receipt_del);
    h.flush_full_seal(0);

    let (receipt_cold, hot_cold, stats_cold) = h.prepare_reclaim_one(&[meta_cold]);
    assert!(hot_cold.is_empty());
    assert_eq!(stats_cold.records_scanned, 1);
    assert_eq!(stats_cold.records_removed, 1);
    assert_eq!(stats_cold.bytes_read, 4096);
    h.finish_reclaim(receipt_cold);

    h.get(&k_big_deleted, true, None);
    h.get(&k_big_cold, true, None);
    h.get(&k_other, true, Some(12_003));
    h.trace.write_to_dir(out_dir);
}

fn trace_13_ahead_reclaim_zero_cold_payload_io(out_dir: &Path) {
    let mut h = ProtocolHarness::new("13_ahead_reclaim_zero_cold_payload_io", 64 * 1024, 5, 2, 1);
    let k1 = h.key_for_shard(0, 131);
    let k2 = h.key_for_shard(0, 132);
    let k3 = h.key_for_shard(1, 133);
    let m1 = h.put(&k1, 13_001, 256);
    let m2 = h.put(&k2, 13_002, 256);
    h.put(&k3, 13_003, 256);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k1);
    h.l1_evict(&k2);
    // Touch `k1` only ONCE (`seen=true, hot=false`) and `k2` ZERO times (`seen=false, hot=false`)
    h.get(&k1, false, Some(13_001));
    let (receipt, hot, stats) = h.prepare_reclaim_one(&[m1, m2]);
    assert!(hot.is_empty(), "cold entries must incur 0 payload reads");
    assert_eq!(stats.records_removed, 2);
    h.finish_reclaim(receipt);
    h.get(&k1, false, None);
    h.get(&k2, false, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_14_guarded_reinsert_preserves_hot_survivor(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "14_guarded_reinsert_preserves_hot_survivor",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_hot = h.key_for_shard(0, 141);
    let k_cold = h.key_for_shard(0, 142);
    let k_s1 = h.key_for_shard(1, 143);
    let m_hot = h.put(&k_hot, 14_001, 256);
    let m_cold = h.put(&k_cold, 14_002, 256);
    h.put(&k_s1, 14_003, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k_hot);
    h.l1_evict(&k_cold);
    // Two L2 touches mark `k_hot` hot (`hot = true`)
    h.get(&k_hot, false, Some(14_001));
    h.get(&k_hot, false, Some(14_001));
    let (receipt, hot, _) = h.prepare_reclaim_one(&[m_cold]);
    assert_eq!(hot.len(), 1);
    let (cand, slice) = &hot[0];
    h.run_hot_candidate_reinsert(receipt, *cand, slice, m_hot, 14_001, true);
    h.flush_partial(0);
    h.finish_reclaim(receipt);
    h.get(&k_hot, true, Some(14_001));
    h.get(&k_cold, false, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_15_guarded_reinsert_blocked_by_empty_active_delete(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "15_guarded_reinsert_blocked_by_empty_active_delete",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_hot = h.key_for_shard(0, 151);
    let k_s1 = h.key_for_shard(1, 152);
    let m_hot = h.put(&k_hot, 15_001, 256);
    h.put(&k_s1, 15_002, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k_hot);
    h.get(&k_hot, false, Some(15_001));
    h.get(&k_hot, false, Some(15_001));
    let (receipt, hot, _) = h.prepare_reclaim_one(&[]);
    assert_eq!(hot.len(), 1);
    // Empty-active `NotNeeded` delete occurs AFTER reclaim read `V_old` from disk!
    h.delete(&k_hot);
    let (cand, slice) = &hot[0];
    h.run_hot_candidate_reinsert(receipt, *cand, slice, m_hot, 15_001, false);
    h.get(&k_hot, true, None);
    h.finish_reclaim(receipt);
    h.get(&k_hot, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_16_guarded_reinsert_blocked_by_volatile_tombstone_delete(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "16_guarded_reinsert_blocked_by_volatile_tombstone_delete",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_hot = h.key_for_shard(0, 161);
    let k_bystander = h.key_for_shard(0, 162);
    let k_s1 = h.key_for_shard(1, 163);
    let m_hot = h.put(&k_hot, 16_001, 256);
    h.put(&k_s1, 16_002, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k_hot);
    h.get(&k_hot, false, Some(16_001));
    h.get(&k_hot, false, Some(16_001));
    let (receipt, hot, _) = h.prepare_reclaim_one(&[]);
    assert_eq!(hot.len(), 1);
    h.put(&k_bystander, 16_003, 64);
    h.delete(&k_hot);
    let (cand, slice) = &hot[0];
    h.run_hot_candidate_reinsert(receipt, *cand, slice, m_hot, 16_001, false);
    h.get(&k_hot, true, None);
    h.flush_partial(0);
    h.finish_reclaim(receipt);
    h.get(&k_hot, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_17_guarded_reinsert_blocked_by_contended_partition_delete(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "17_guarded_reinsert_blocked_by_contended_partition_delete",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_hot = h.key_for_shard(0, 171);
    let k_s1 = h.key_for_shard(1, 172);
    let m_hot = h.put(&k_hot, 17_001, 256);
    h.put(&k_s1, 17_002, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k_hot);
    h.get(&k_hot, false, Some(17_001));
    h.get(&k_hot, false, Some(17_001));
    let (receipt, hot, _) = h.prepare_reclaim_one(&[]);
    assert_eq!(hot.len(), 1);
    // Contended-partition delete leaves `prev_loc` in RegionIndex while appending volatile
    // tombstone!
    h.delete_with_contended_index(&k_hot);
    let (cand, slice) = &hot[0];
    h.run_hot_candidate_reinsert(receipt, *cand, slice, m_hot, 17_001, false);
    h.get(&k_hot, true, None);
    h.flush_partial(0);
    h.finish_reclaim(receipt);
    h.get(&k_hot, true, None);
    h.trace.write_to_dir(out_dir);
}

fn trace_18_guarded_reinsert_blocked_by_put_l2_overwrite(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "18_guarded_reinsert_blocked_by_put_l2_overwrite",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_hot = h.key_for_shard(0, 181);
    let k_s1 = h.key_for_shard(1, 182);
    let m_hot = h.put(&k_hot, 18_001, 256);
    h.put(&k_s1, 18_002, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k_hot);
    h.get(&k_hot, false, Some(18_001));
    h.get(&k_hot, false, Some(18_001));
    let (receipt, hot, _) = h.prepare_reclaim_one(&[]);
    assert_eq!(hot.len(), 1);
    // `put_l2(K, V_new)` stages in volatile `active` while `RegionIndex` still points to
    // `prev_loc`!
    h.put_l2(&k_hot, 18_999, 256);
    let (cand, slice) = &hot[0];
    h.run_hot_candidate_reinsert(receipt, *cand, slice, m_hot, 18_001, false);
    h.get(&k_hot, false, Some(18_999));
    h.flush_partial(0);
    h.finish_reclaim(receipt);
    h.get(&k_hot, true, Some(18_999));
    h.trace.write_to_dir(out_dir);
}

fn trace_19_guarded_reinsert_blocked_by_flushed_overwrite(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "19_guarded_reinsert_blocked_by_flushed_overwrite",
        64 * 1024,
        5,
        2,
        1,
    );
    let k_hot = h.key_for_shard(0, 191);
    let k_s1 = h.key_for_shard(1, 192);
    let m_hot = h.put(&k_hot, 19_001, 256);
    h.put(&k_s1, 19_002, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k_hot);
    h.get(&k_hot, false, Some(19_001));
    h.get(&k_hot, false, Some(19_001));
    let (receipt, hot, _) = h.prepare_reclaim_one(&[]);
    assert_eq!(hot.len(), 1);
    // Overwrite AND flush so volatile `active` is clean (`!has_unflushed_hash`)
    // while `RegionIndex` now points to `loc_new != prev_loc`!
    h.put_l2(&k_hot, 19_999, 256);
    h.flush_partial(0);
    let (cand, slice) = &hot[0];
    h.run_hot_candidate_reinsert(receipt, *cand, slice, m_hot, 19_001, false);
    h.finish_reclaim(receipt);
    h.get(&k_hot, true, Some(19_999));
    h.trace.write_to_dir(out_dir);
}

fn trace_20_aba_generation_reset_rejects_recycled_region_candidate(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "20_aba_generation_reset_rejects_recycled_region_candidate",
        64 * 1024,
        5,
        2,
        1,
    );
    let k0 = h.key_for_shard(0, 201);
    let k1 = h.key_for_shard(1, 202);
    let m0 = h.put(&k0, 20_001, 128);
    h.put(&k1, 20_002, 128);
    let hash0 = m0.hash;
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.l1_evict(&k0);

    // Snapshot candidate BEFORE reclaim frees and zeroes `region_generations[0]`
    let stale_candidate = h.regions.begin_point_read(hash0).unwrap();
    h.trace.push(format!(
        "{{\"op\":\"get\",\"key\":{hash0},\"promote_l1\":false,\"touch_heat\":true,\"expect_val\":20001}}"
    ));

    let (receipt, hot, _) = h.prepare_reclaim_one(&[m0]);
    assert!(hot.is_empty());
    h.finish_reclaim(receipt);
    assert!(h.regions.begin_point_read(hash0).is_none());

    // Recycle Region 0 through rotations and write a brand-new key at offset 0 of Region 0!
    let k_fill_0 = h.key_for_shard(0, 203);
    let k_fill_1 = h.key_for_shard(1, 204);
    h.put(&k_fill_0, 20_101, 128);
    h.put(&k_fill_1, 20_102, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    assert_eq!(h.current_active_region(1), receipt.region_id);
    let k_recycled = h.key_for_shard(1, 205);
    h.put(&k_recycled, 20_999, 128);
    h.flush_partial(1);

    // Stale `ReadCandidate` from pre-reclaim lifecycle MUST be rejected by `finish_value_read`!
    let stale_desc = describe_read(h.data.geometry, hash0, stale_candidate, true).unwrap();
    let buf = h
        .managed_memory
        .try_read_buffer(stale_desc.read_len)
        .unwrap();
    let slot = h.engine.try_reserve_read().unwrap();
    let pending = h
        .regions
        .submit_value_read(&h.engine, slot, buf, stale_desc)
        .unwrap();
    let completion = pending.wait(&h.engine);
    assert!(
        h.regions
            .finish_value_read(completion, &k0)
            .unwrap()
            .is_none(),
        "ABA generation check must reject recycled Region payload"
    );

    h.get(&k0, false, None);
    h.get(&k_recycled, true, Some(20_999));
    h.trace.write_to_dir(out_dir);
}

fn trace_21_multi_shard_canonical_routing_and_pool_conservation(out_dir: &Path) {
    let mut h = ProtocolHarness::new(
        "21_multi_shard_canonical_routing_and_pool_conservation",
        64 * 1024,
        7,
        3,
        2,
    );
    let s0_k = h.key_for_shard(0, 211);
    let s1_k = h.key_for_shard(1, 212);
    let s2_k = h.key_for_shard(2, 213);
    let m0 = h.put(&s0_k, 21_001, 128);
    let m1 = h.put(&s1_k, 21_002, 128);
    h.put(&s2_k, 21_003, 128);
    h.flush_full_seal(0);
    h.flush_full_seal(1);
    h.flush_full_seal(2);

    h.l1_evict(&s0_k);
    h.l1_evict(&s1_k);
    h.get(&s0_k, false, Some(21_001));
    h.get(&s0_k, false, Some(21_001));

    let (r0, hot0, _) = h.prepare_reclaim_one(&[]);
    let (r1, hot1, _) = h.prepare_reclaim_one(&[m1]);
    assert_eq!(hot0.len(), 1);
    assert!(hot1.is_empty());
    let (cand0, slice0) = &hot0[0];
    h.run_hot_candidate_reinsert(r0, *cand0, slice0, m0, 21_001, true);
    h.flush_partial(0);
    h.finish_reclaim(r0);
    h.finish_reclaim(r1);

    h.get(&s0_k, true, Some(21_001));
    h.get(&s1_k, false, None);
    h.get(&s2_k, true, Some(21_003));
    h.trace.write_to_dir(out_dir);
}

fn trace_22_warm_close_4k_compaction_and_warm_reopen(out_dir: &Path) {
    let name = "22_warm_close_4k_compaction_and_warm_reopen";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let region_size = 512 * 1024;
    let data = trace_superblock(region_size, 5);

    let mut session = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(session.startup(), StartupMode::Cold);
    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"empty\"}".to_owned());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":22,\"expect_outcome\":\"cold\"}".to_owned(),
    );

    let key = b"warm-close-key";
    let val = encode_tagged_payload(22_001, 128);
    session.put_value(key, &val).unwrap();
    let rec_bytes = required_record_bytes(key.len(), val.len()).unwrap();
    trace.push(format!(
        "{{\"op\":\"packing_check\",\"region_size\":{region_size},\"data_end\":{rec_bytes},\"entry_count\":1,\"physical_records\":1,\"footerless\":false,\"warm_close\":true}}"
    ));
    session.close_warm().unwrap();
    trace.push(
        "{\"op\":\"recovery_warm_close\",\"data_id\":22,\"image_id\":1,\"image_gen\":1,\"state_gen\":3,\"slot\":0}"
            .to_owned(),
    );

    let mut reopened = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    assert_eq!(
        decode_tagged_payload(reopened.get_value(key).unwrap().unwrap().value()),
        22_001
    );
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":23,\"expect_outcome\":\"warm\"}".to_owned(),
    );
    reopened.close_fast().unwrap();
    trace.write_to_dir(out_dir);
}

fn trace_23_close_fast_running_reopens_cold(out_dir: &Path) {
    let name = "23_close_fast_running_reopens_cold";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let data = trace_superblock(512 * 1024, 5);

    let mut session = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(session.startup(), StartupMode::Cold);
    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"empty\"}".to_owned());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":23,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    session.put_value(b"fast-k", b"fast-v").unwrap();
    session.close_warm().unwrap();
    trace.push(
        "{\"op\":\"recovery_warm_close\",\"data_id\":23,\"image_id\":1,\"image_gen\":1,\"state_gen\":3,\"slot\":0}"
            .to_owned(),
    );

    let mut warm = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(warm.startup(), StartupMode::Warm);
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":24,\"expect_outcome\":\"warm\"}".to_owned(),
    );
    warm.close_fast().unwrap();
    trace.push("{\"op\":\"recovery_crash\",\"fault\":\"intact\"}".to_owned());

    let mut after_fast = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(after_fast.startup(), StartupMode::Cold);
    assert!(after_fast.get_value(b"fast-k").unwrap().is_none());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":25,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    after_fast.close_fast().unwrap();
    trace.write_to_dir(out_dir);
}

fn trace_24_crash_torn_state_slot0_never_revives_stale_clean(out_dir: &Path) {
    let name = "24_crash_torn_state_slot0_never_revives_stale_clean";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let data = trace_superblock(512 * 1024, 5);

    let mut s1 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    s1.put_value(b"slot0-k", b"slot0-v").unwrap();
    s1.close_warm().unwrap();
    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"empty\"}".to_owned());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":24,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    trace.push(
        "{\"op\":\"recovery_warm_close\",\"data_id\":24,\"image_id\":1,\"image_gen\":1,\"state_gen\":3,\"slot\":0}"
            .to_owned(),
    );

    let mut s2 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(s2.startup(), StartupMode::Warm);
    s2.put_value(b"slot0-k", b"slot0-v-mutated").unwrap();
    s2.close_fast().unwrap();
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":25,\"expect_outcome\":\"warm\"}".to_owned(),
    );

    // Corrupt state slot 0 (first 4 KiB page) to simulate a torn write on crash!
    let mut state_bytes = fs::read(&directory.paths.state).unwrap();
    assert_eq!(state_bytes.len(), STATE_FILE_SIZE);
    state_bytes[..RECOVERY_PAGE_SIZE].fill(0xee);
    fs::write(&directory.paths.state, &state_bytes).unwrap();
    trace.push(
        "{\"op\":\"recovery_crash\",\"fault\":\"mutated_data_and_torn_slot0\",\"new_epoch\":2}"
            .to_owned(),
    );

    let mut s3 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(s3.startup(), StartupMode::Cold);
    assert!(s3.get_value(b"slot0-k").unwrap().is_none());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":26,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    s3.close_fast().unwrap();
    trace.write_to_dir(out_dir);
}

fn trace_25_crash_torn_state_slot1_never_revives_stale_clean(out_dir: &Path) {
    let name = "25_crash_torn_state_slot1_never_revives_stale_clean";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let data = trace_superblock(512 * 1024, 5);

    let mut s1 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    s1.put_value(b"slot1-k", b"slot1-v").unwrap();
    s1.close_warm().unwrap();
    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"empty\"}".to_owned());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":25,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    trace.push(
        "{\"op\":\"recovery_warm_close\",\"data_id\":25,\"image_id\":1,\"image_gen\":1,\"state_gen\":3,\"slot\":0}"
            .to_owned(),
    );

    let mut s2 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(s2.startup(), StartupMode::Warm);
    s2.put_value(b"slot1-k", b"slot1-v-mutated").unwrap();
    s2.close_fast().unwrap();
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":26,\"expect_outcome\":\"warm\"}".to_owned(),
    );

    // Corrupt state slot 1 (second 4 KiB page) to simulate a torn write on crash!
    let mut state_bytes = fs::read(&directory.paths.state).unwrap();
    assert_eq!(state_bytes.len(), STATE_FILE_SIZE);
    state_bytes[RECOVERY_PAGE_SIZE..].fill(0xdd);
    fs::write(&directory.paths.state, &state_bytes).unwrap();
    trace.push(
        "{\"op\":\"recovery_crash\",\"fault\":\"mutated_data_and_torn_slot1\",\"new_epoch\":3}"
            .to_owned(),
    );

    let mut s3 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(s3.startup(), StartupMode::Cold);
    assert!(s3.get_value(b"slot1-k").unwrap().is_none());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":27,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    s3.close_fast().unwrap();
    trace.write_to_dir(out_dir);
}

fn trace_26_crash_aborted_image_before_clean_state_reopens_cold(out_dir: &Path) {
    let name = "26_crash_aborted_image_before_clean_state_reopens_cold";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let data = trace_superblock(512 * 1024, 5);

    // First produce a real recovery image bytes snapshot from a warm close
    let mut s1 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    s1.put_value(b"aborted-k", b"aborted-v").unwrap();
    s1.close_warm().unwrap();
    let saved_image = fs::read(&directory.paths.image).unwrap();

    // Reopen warm (overwriting BOTH state slots with RUNNING) and close fast
    let mut s2 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(s2.startup(), StartupMode::Warm);
    s2.close_fast().unwrap();

    // Reinstall the saved image file on disk WITHOUT a matching CLEAN state slot
    fs::write(&directory.paths.image, &saved_image).unwrap();

    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"empty\"}".to_owned());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":26,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    trace.push(
        "{\"op\":\"recovery_crash\",\"fault\":\"aborted_close_before_clean_install\",\"data_id\":26,\"image_id\":1,\"image_gen\":1}"
            .to_owned(),
    );

    let mut s3 = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(s3.startup(), StartupMode::Cold);
    assert!(s3.get_value(b"aborted-k").unwrap().is_none());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":27,\"expect_outcome\":\"cold\"}".to_owned(),
    );
    s3.close_fast().unwrap();
    trace.write_to_dir(out_dir);
}

fn trace_27_foreign_non_crdata_file_preserved_byte_for_byte(out_dir: &Path) {
    let name = "27_foreign_non_crdata_file_preserved_byte_for_byte";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let foreign_bytes = b"\x7fELF-user-database-file-must-never-be-overwritten".to_vec();
    fs::write(&directory.paths.data, &foreign_bytes).unwrap();

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let open_err = rt.block_on(async {
        let storage = StorageOptions::new(256 * 1024 * 1024).build().unwrap();
        let runtime = RuntimeOptions {
            append_shards: 2,
            ..RuntimeOptions::default()
        };
        let config = CacheConfig::new(storage, runtime).unwrap();
        match Cache::open(&directory.paths.data, config).await {
            Ok(_) => panic!("opening a foreign non-CRDATA file must fail"),
            Err(err) => err,
        }
    });
    assert_eq!(open_err.kind(), ErrorKind::InvalidInput);
    assert_eq!(fs::read(&directory.paths.data).unwrap(), foreign_bytes);

    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"foreign\"}".to_owned());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":27,\"expect_outcome\":\"reject_invalid_input\"}"
            .to_owned(),
    );
    trace.write_to_dir(out_dir);
}

fn trace_28_legacy_format_v1_crdata_silent_cold_reset(out_dir: &Path) {
    let name = "28_legacy_format_v1_crdata_silent_cold_reset";
    let mut trace = TraceWriter::new(name, 2, 5, 1);
    let directory = TestDirectory::new(name);
    let data = trace_superblock(512 * 1024, 5);

    let v1_data = sparse_golden(include_str!("../recovery/format_v1/data_superblock.golden"));
    let v1_state = sparse_golden(include_str!("../recovery/format_v1/clean_state.golden"));
    let v1_image = sparse_golden(include_str!(
        "../recovery/format_v1/recovery_image_header.golden"
    ));
    assert_eq!(
        DataSuperblock::probe(&v1_data),
        DataSuperblockProbe::Unsupported(1)
    );
    fs::write(&directory.paths.data, &v1_data).unwrap();
    let mut state_bytes = Vec::with_capacity(STATE_FILE_SIZE);
    state_bytes.extend_from_slice(&v1_state);
    state_bytes.extend_from_slice(&v1_state);
    fs::write(&directory.paths.state, &state_bytes).unwrap();
    fs::write(&directory.paths.image, &v1_image).unwrap();

    trace.push("{\"op\":\"recovery_set_file\",\"kind\":\"crdata_v1\"}".to_owned());
    let mut session = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(session.startup(), StartupMode::Cold);
    assert!(!directory.paths.image.exists());
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":28,\"expect_outcome\":\"cold_legacy_dropped\"}"
            .to_owned(),
    );

    session.put_value(b"v2-key", b"v2-val").unwrap();
    session.close_warm().unwrap();
    trace.push(
        "{\"op\":\"recovery_warm_close\",\"data_id\":28,\"image_id\":1,\"image_gen\":1,\"state_gen\":3,\"slot\":0}"
            .to_owned(),
    );

    let mut reopened = CacheSession::for_test(directory.paths.clone(), data, 64).unwrap();
    assert_eq!(reopened.startup(), StartupMode::Warm);
    assert_eq!(
        reopened.get_value(b"v2-key").unwrap().unwrap().value(),
        b"v2-val"
    );
    trace.push(
        "{\"op\":\"recovery_open\",\"fresh_data_id\":29,\"expect_outcome\":\"warm\"}".to_owned(),
    );
    reopened.close_fast().unwrap();
    trace.write_to_dir(out_dir);
}

fn trace_29_page_aligned_large_record_packing(out_dir: &Path) {
    let mut h = ProtocolHarness::new("29_page_aligned_large_record_packing", 256 * 1024, 5, 2, 1);
    let k_small_1 = h.key_for_shard(0, 291);
    let k_large_1 = h.key_for_shard(0, 292);
    let k_small_2 = h.key_for_shard(0, 293);
    let k_large_2 = h.key_for_shard(0, 294);
    h.put_l2(&k_small_1, 2901, 64);
    assert_ne!(h.active_data_end[0] % 4096, 0);
    h.put_l2(&k_large_1, 2902, 64 * 1024);
    h.flush_partial(0);
    h.get(&k_small_1, true, Some(2901));
    h.get(&k_large_1, true, Some(2902));
    h.put_l2(&k_small_2, 2903, 96);
    h.put_l2(&k_large_2, 2904, 64 * 1024);
    h.flush_full_seal(0);
    h.get(&k_small_2, true, Some(2903));
    h.get(&k_large_2, true, Some(2904));
    h.trace.write_to_dir(out_dir);
}

#[test]
fn export_formal_protocol_traces() {
    let fallback_dir = TestDirectory::new("formal-protocol-traces");
    let out_dir = match std::env::var_os("CACHE2_TRACE_OUT_DIR") {
        Some(raw) if !raw.is_empty() => {
            let dir = PathBuf::from(raw);
            fs::create_dir_all(&dir).unwrap();
            dir
        }
        _ => fallback_dir
            .paths
            .data
            .parent()
            .expect("test directory has parent")
            .to_path_buf(),
    };

    let generators: &[fn(&Path)] = &[
        trace_01_put_and_l1_hit,
        trace_02_put_l2_bypasses_l1_and_promotes_on_get,
        trace_03_overwrite_monotonic_seqno_put_then_put_l2,
        trace_04_delete_empty_active_not_needed_fast_path,
        trace_05_delete_nonempty_active_appends_tombstone,
        trace_06_delete_contended_index_partition_tombstone_fallback,
        trace_07_partial_flush_and_l1_evict_l2_hit,
        trace_08_full_seal_double_buffer_zero_read_hole,
        trace_09_write_into_new_active_while_outgoing_flushing,
        trace_10_cuckoo_displacement_eviction_safe_miss,
        trace_11_footerless_single_oversized_admit_seal_read,
        trace_12_footerless_single_delete_and_reclaim,
        trace_13_ahead_reclaim_zero_cold_payload_io,
        trace_14_guarded_reinsert_preserves_hot_survivor,
        trace_15_guarded_reinsert_blocked_by_empty_active_delete,
        trace_16_guarded_reinsert_blocked_by_volatile_tombstone_delete,
        trace_17_guarded_reinsert_blocked_by_contended_partition_delete,
        trace_18_guarded_reinsert_blocked_by_put_l2_overwrite,
        trace_19_guarded_reinsert_blocked_by_flushed_overwrite,
        trace_20_aba_generation_reset_rejects_recycled_region_candidate,
        trace_21_multi_shard_canonical_routing_and_pool_conservation,
        trace_22_warm_close_4k_compaction_and_warm_reopen,
        trace_23_close_fast_running_reopens_cold,
        trace_24_crash_torn_state_slot0_never_revives_stale_clean,
        trace_25_crash_torn_state_slot1_never_revives_stale_clean,
        trace_26_crash_aborted_image_before_clean_state_reopens_cold,
        trace_27_foreign_non_crdata_file_preserved_byte_for_byte,
        trace_28_legacy_format_v1_crdata_silent_cold_reset,
        trace_29_page_aligned_large_record_packing,
    ];

    for generate in generators {
        generate(&out_dir);
    }

    let exported_count = fs::read_dir(&out_dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "jsonl"))
        .count();
    assert!(
        exported_count >= 29,
        "expected >= 29 exported JSONL protocol traces, found {exported_count}"
    );
}
