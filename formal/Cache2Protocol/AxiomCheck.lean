-- Copyright 2026 ScopeDB, Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

import Cache2Protocol.Packing
import Cache2Protocol.Consistency
import Cache2Protocol.PoolAndRecovery

#print axioms Cache2Protocol.Packing.two_ended_sst_disjoint_and_aligned
#print axioms Cache2Protocol.Consistency.no_read_hole_across_seal_and_publish
#print axioms Cache2Protocol.Consistency.monotonic_write_and_no_delete_resurrection
#print axioms Cache2Protocol.Consistency.unguarded_reinsert_resurrection_witness
#print axioms Cache2Protocol.Consistency.aba_free_read_and_zero_cold_io_reclaim
#print axioms Cache2Protocol.PoolAndRecovery.region_conservation_and_reclaim_liveness
#print axioms Cache2Protocol.PoolAndRecovery.crash_safe_recovery_and_foreign_guard
