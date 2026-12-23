#pragma once

// Metadata-layer merge for the Mooncake <-> external NVMe pool read path.
//
// A read entry point that merges both layers (BatchQueryMerged) queries them
// concurrently:
//   * Master metadata (batch query for the whole read)
//   * External NVMe pool metadata (one batch exists call for the whole read)
// and merges the per-key outcomes before fetching data from the selected
// source. DRAM (Master) metadata always wins when both layers hit; the
// external pool is the supplementary layer. A layer that fails or times out
// is treated as an explicit layer error (never as a silent "not found"), so a
// key is only reported as OBJECT_NOT_FOUND when both layers positively
// answered "not found".

#include <chrono>
#include <cstdint>

#include "types.h"

namespace mooncake {

// Outcome of one metadata layer query for a single key.
enum class ExternalPoolMetaState {
    kHit,
    kNotFound,
    kError,
    kUnchecked,
};

struct ExternalPoolLayerMeta {
    ExternalPoolMetaState state = ExternalPoolMetaState::kNotFound;
    ErrorCode error = ErrorCode::OK;

    static ExternalPoolLayerMeta Hit() {
        return {ExternalPoolMetaState::kHit, ErrorCode::OK};
    }
    static ExternalPoolLayerMeta NotFound() {
        return {ExternalPoolMetaState::kNotFound, ErrorCode::OK};
    }
    static ExternalPoolLayerMeta Error(ErrorCode code) {
        return {ExternalPoolMetaState::kError, code};
    }
    static ExternalPoolLayerMeta Unchecked() {
        return {ExternalPoolMetaState::kUnchecked, ErrorCode::OK};
    }
    bool IsHit() const { return state == ExternalPoolMetaState::kHit; }
    bool IsError() const { return state == ExternalPoolMetaState::kError; }
    bool MayServeFallback() const {
        return IsHit() || state == ExternalPoolMetaState::kUnchecked;
    }
};

enum class ExternalPoolReadSource {
    kNone,      // no layer can serve the key
    kDram,      // Master metadata hit (DRAM replica)
    kExternal,  // external NVMe pool metadata hit
};

struct ExternalPoolReadDecision {
    ExternalPoolReadSource source = ExternalPoolReadSource::kNone;
    // Valid when source == kNone: OBJECT_NOT_FOUND when both layers answered
    // not-found; otherwise the error of the failing layer (a layer error is
    // never downgraded to "not found").
    ErrorCode error = ErrorCode::OK;
};

// Merge rule (per key):
//   1. Master hit            -> kDram (DRAM preferred, even if external hit)
//   2. else external hit     -> kExternal
//   3. else master error     -> kNone, master error
//   4. else external error   -> kNone, external error
//   5. else                  -> kNone, OBJECT_NOT_FOUND
inline ExternalPoolReadDecision MergeExternalPoolLayerMeta(
    const ExternalPoolLayerMeta& master,
    const ExternalPoolLayerMeta& external) {
    if (master.IsHit()) {
        return {ExternalPoolReadSource::kDram, ErrorCode::OK};
    }
    if (external.IsHit()) {
        return {ExternalPoolReadSource::kExternal, ErrorCode::OK};
    }
    if (master.IsError()) {
        return {ExternalPoolReadSource::kNone, master.error};
    }
    if (external.IsError()) {
        return {ExternalPoolReadSource::kNone, external.error};
    }
    return {ExternalPoolReadSource::kNone, ErrorCode::OBJECT_NOT_FOUND};
}

// Timing of one concurrent two-lane phase. Used for the metadata phase
// (Master batch query vs external exists_batch) and for the data phase (DRAM
// batch get vs external get_batch). The two lanes are dispatched concurrently;
// intervals overlap when both lanes were in flight at the same time.
struct ExternalPoolMetaQueryTiming {
    std::chrono::steady_clock::time_point master_issued{};
    std::chrono::steady_clock::time_point master_done{};
    std::chrono::steady_clock::time_point external_issued{};
    std::chrono::steady_clock::time_point external_done{};
    uint64_t master_us = 0;
    uint64_t external_us = 0;
    uint64_t meta_phase_us = 0;
    bool overlapped = false;

    static uint64_t ElapsedUs(std::chrono::steady_clock::time_point from,
                              std::chrono::steady_clock::time_point to) {
        if (to <= from) {
            return 0;
        }
        return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::microseconds>(to - from)
                .count());
    }

    void Finalize() {
        overlapped =
            master_issued < external_done && external_issued < master_done;
        master_us = ElapsedUs(master_issued, master_done);
        external_us = ElapsedUs(external_issued, external_done);
        const auto phase_done =
            master_done > external_done ? master_done : external_done;
        const auto phase_start =
            master_issued < external_issued ? master_issued : external_issued;
        meta_phase_us = ElapsedUs(phase_start, phase_done);
    }
};

// Thread-local guard used while the external-pool read path fetches DRAM
// data with the original pre-queried BatchGet overload. While set, that
// overload runs the original DRAM-only transfer path instead of issuing a
// second external metadata query.
extern thread_local bool external_pool_dram_only_bypass;

struct ExternalPoolDramOnlyScope {
    bool previous;
    ExternalPoolDramOnlyScope();
    ~ExternalPoolDramOnlyScope();
};

// Read-path merge telemetry, snapshot via
// Client::GetExternalPoolReadMergeStatsForTesting().
struct ExternalPoolReadMergeStats {
    uint64_t meta_phase_merges = 0;  // keys merged across both layers
    uint64_t dram_selected = 0;      // merged source was DRAM
    uint64_t external_selected = 0;  // merged source was external pool
    uint64_t both_hit = 0;           // both layers hit (DRAM won)
    uint64_t master_errors = 0;      // Master metadata query failed/timed out
    uint64_t external_errors = 0;    // external metadata query failed/timed out
    uint64_t not_found = 0;          // both layers answered not-found
    uint64_t none_error = 0;         // no source and not a clean not-found
    uint64_t parallel_overlaps = 0;  // meta phases whose two layers overlapped
    // RPC accounting for the unified batch read path.
    uint64_t query_batches = 0;               // BatchQueryMerged calls
    uint64_t master_meta_batch_rpcs = 0;      // Master batch query RPCs
    uint64_t external_exists_batch_rpcs = 0;  // external exists_batch calls
    uint64_t external_get_batch_rpcs = 0;     // external get_batch calls
    uint64_t data_phase_overlaps = 0;  // data phases with DRAM+external overlap
};

}  // namespace mooncake
