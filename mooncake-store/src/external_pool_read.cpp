#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client_service.h"
#include "external_pool_read_merge.h"

namespace mooncake {

thread_local bool external_pool_dram_only_bypass = false;

ExternalPoolDramOnlyScope::ExternalPoolDramOnlyScope()
    : previous(external_pool_dram_only_bypass) {
    external_pool_dram_only_bypass = true;
}

ExternalPoolDramOnlyScope::~ExternalPoolDramOnlyScope() {
    external_pool_dram_only_bypass = previous;
}

std::vector<ExternalPoolLayerMeta> Client::QueryExternalPoolMeta(
    const std::vector<std::string>& keys, ExternalPoolMetaQueryTiming& timing,
    const char* master_stage, const char* phase_stage,
    const std::function<bool()>& query_master,
    const std::function<bool(size_t)>& master_hit) {
    struct LookupResult {
        std::vector<ExternalPoolLayerMeta> metadata;
        std::chrono::steady_clock::time_point issued;
        std::chrono::steady_clock::time_point done;
    };
    struct LookupState {
        std::atomic<bool> claimed{false};
        std::atomic<bool> abandoned{false};
    };
    auto lookup_state = external_pool_exists_workers_
                            ? std::make_shared<LookupState>()
                            : nullptr;
    auto* metric = GetExternalPoolMetric();
    auto phase_start = metric ? std::chrono::steady_clock::now()
                              : std::chrono::steady_clock::time_point{};
    auto lookup = [this, lookup_state, metric, phase_start](
                      const std::vector<std::string>& lookup_keys,
                      bool queued) {
        auto issued = std::chrono::steady_clock::now();
        std::shared_ptr<const std::atomic<bool>> abandoned;
        if (lookup_state) {
            abandoned = {lookup_state, &lookup_state->abandoned};
        }
        auto metadata = ExternalPoolExistsBatch(lookup_keys, abandoned);
        const auto done = std::chrono::steady_clock::now();
        if (metric) {
            metric->latency_us.observe(
                {"fbs_meta_lookup"},
                ExternalPoolMetaQueryTiming::ElapsedUs(issued, done));
            metric->batch_keys.observe({"fbs_meta_lookup"}, lookup_keys.size());
            if (queued) {
                metric->latency_us.observe(
                    {"fbs_meta_dispatch"},
                    ExternalPoolMetaQueryTiming::ElapsedUs(phase_start,
                                                           issued));
            }
        }
        return LookupResult{std::move(metadata), issued, done};
    };
    auto query_master_timed = [&] {
        timing.master_issued = std::chrono::steady_clock::now();
        const bool all_hit = query_master();
        timing.master_done = std::chrono::steady_clock::now();
        return all_hit;
    };
    auto record_phase = [&](bool master_all_hit, bool skipped) {
        timing.Finalize();
        RecordExternalPoolMetaTiming(timing);
        if (!metric) return;
        const auto phase_us = elapsed_us_since(phase_start);
        metric->latency_us.observe({master_stage}, timing.master_us);
        metric->latency_us.observe({phase_stage}, phase_us);
        metric->batch_keys.observe({phase_stage}, keys.size());
        if (master_all_hit) {
            metric->events.inc({"master_all_hit"});
        }
        if (skipped) {
            metric->events.inc({"fbs_meta_result_skipped"});
        } else {
            metric->latency_us.observe(
                {"fbs_meta_after_master"},
                ExternalPoolMetaQueryTiming::ElapsedUs(timing.master_done,
                                                       timing.external_done));
        }
    };
    if (external_pool_meta_miss_only_) {
        // Treat Master errors as unresolved and let FBS serve those keys.
        // Preserve each input position, including duplicate keys.
        std::vector<size_t> unresolved;
        if (!query_master_timed()) {
            for (size_t i = 0; i < keys.size(); ++i) {
                if (!master_hit(i)) unresolved.push_back(i);
            }
        }
        if (unresolved.empty()) {
            timing.external_issued = timing.external_done = timing.master_done;
            record_phase(true, true);
            if (metric)
                metric->events.inc({"fbs_meta_filtered_keys"}, keys.size());
            return {};
        }
        std::vector<std::string> subset;
        if (unresolved.size() < keys.size()) {
            subset.reserve(unresolved.size());
            for (const size_t i : unresolved) subset.push_back(keys[i]);
        }
        auto external = lookup(subset.empty() ? keys : subset, false);
        timing.external_issued = external.issued;
        timing.external_done = external.done;
        if (metric) {
            metric->events.inc({"fbs_meta_filtered_keys"},
                               keys.size() - unresolved.size());
        }
        record_phase(false, false);
        if (subset.empty()) return std::move(external.metadata);
        std::vector<ExternalPoolLayerMeta> aligned(
            keys.size(), ExternalPoolLayerMeta::Unchecked());
        for (size_t i = 0; i < unresolved.size(); ++i) {
            aligned[unresolved[i]] = external.metadata[i];
        }
        return aligned;
    }

    std::future<LookupResult> result;
    if (external_pool_exists_workers_) {
        auto task = std::make_shared<std::packaged_task<LookupResult()>>(
            [lookup, keys, lookup_state] {
                if (lookup_state->claimed.exchange(true,
                                                   std::memory_order_relaxed)) {
                    return LookupResult{};
                }
                return lookup(keys, true);
            });
        // A bounded queue prevents unused lookups from accumulating when
        // the external metadata service is slow.
        if (external_pool_exists_workers_->try_enqueue([task] { (*task)(); },
                                                       2)) {
            result = task->get_future();
        }
    } else {
        result = std::async(std::launch::async, lookup, std::cref(keys), true);
    }

    const bool master_all_hit = query_master_timed();
    if (external_pool_exists_workers_ && master_all_hit &&
        (!result.valid() || result.wait_for(std::chrono::seconds(0)) !=
                                std::future_status::ready)) {
        lookup_state->abandoned.store(true, std::memory_order_relaxed);
        lookup_state->claimed.store(true, std::memory_order_relaxed);
        timing.external_issued = timing.external_done = timing.master_issued;
        record_phase(true, true);
        // Futures from packaged_task do not wait on destruction. The task
        // owns its keys and the client joins all workers during teardown.
        return {};
    }
    // A lookup needed by a master miss can run on the caller if its
    // speculative job has not started. It need not queue behind unused work.
    const bool lookup_on_caller =
        !result.valid() ||
        (lookup_state &&
         !lookup_state->claimed.exchange(true, std::memory_order_relaxed));
    auto external = lookup_on_caller ? lookup(keys, false) : result.get();
    timing.external_issued = external.issued;
    timing.external_done = external.done;
    record_phase(master_all_hit, false);
    return std::move(external.metadata);
}

std::vector<ExternalPoolMergedKeyMeta> Client::BatchQueryMerged(
    const std::vector<std::string>& object_keys) {
    std::vector<ExternalPoolMergedKeyMeta> merged(object_keys.size());
    if (object_keys.empty()) {
        return merged;
    }
    ExternalPoolMetaQueryTiming timing;
    std::vector<tl::expected<QueryResult, ErrorCode>> master_results;
    auto external_meta = QueryExternalPoolMeta(
        object_keys, timing, "master_query", "meta_query",
        [&] {
            master_results = BatchQuery(object_keys);
            return master_results.size() == object_keys.size() &&
                   std::all_of(
                       master_results.begin(), master_results.end(),
                       [](const auto& entry) { return entry.has_value(); });
        },
        [&](size_t i) {
            return i < master_results.size() && master_results[i].has_value();
        });
    external_pool_query_batches_.fetch_add(1, std::memory_order_relaxed);
    external_pool_master_meta_batch_rpcs_.fetch_add(1,
                                                    std::memory_order_relaxed);

    size_t dram_selected = 0;
    size_t external_selected = 0;
    size_t both_hit = 0;
    size_t not_found = 0;
    size_t none_error = 0;
    size_t master_errors = 0;
    size_t external_errors = 0;
    for (size_t i = 0; i < object_keys.size(); ++i) {
        auto& entry = merged[i];
        entry.external = external_meta.empty()
                             ? ExternalPoolLayerMeta::Unchecked()
                             : external_meta[i];
        ExternalPoolLayerMeta master_meta;
        if (i < master_results.size() && master_results[i].has_value()) {
            master_meta = ExternalPoolLayerMeta::Hit();
            entry.master_query_result.emplace(
                std::move(master_results[i].value()));
        } else {
            const ErrorCode error = i < master_results.size()
                                        ? master_results[i].error()
                                        : ErrorCode::RPC_FAIL;
            master_meta = error == ErrorCode::OBJECT_NOT_FOUND
                              ? ExternalPoolLayerMeta::NotFound()
                              : ExternalPoolLayerMeta::Error(error);
        }
        entry.decision =
            MergeExternalPoolLayerMeta(master_meta, entry.external);
        RecordExternalPoolReadMerge(master_meta, entry.external,
                                    entry.decision);
        if (master_meta.IsHit() && entry.external.IsHit()) {
            ++both_hit;
        }
        if (master_meta.IsError()) {
            ++master_errors;
        }
        if (entry.external.IsError()) {
            ++external_errors;
        }
        switch (entry.decision.source) {
            case ExternalPoolReadSource::kDram:
                ++dram_selected;
                break;
            case ExternalPoolReadSource::kExternal:
                ++external_selected;
                break;
            case ExternalPoolReadSource::kNone:
                if (entry.decision.error == ErrorCode::OBJECT_NOT_FOUND) {
                    ++not_found;
                } else {
                    ++none_error;
                }
                break;
        }
    }
    if (auto* metric = GetExternalPoolMetric()) {
        metric->events.inc({"meta_query_dram_keys"}, dram_selected);
        metric->events.inc({"meta_query_fbs_keys"}, external_selected);
        metric->events.inc({"meta_query_miss_keys"}, not_found);
        metric->events.inc({"meta_query_error_keys"}, none_error);
    }
    LOG(INFO) << "external_pool_read_merge op=batch_query_merged keys="
              << object_keys.size() << " master_rpcs=1"
              << " external_meta_skipped=" << external_meta.empty()
              << " dram_selected=" << dram_selected
              << " external_selected=" << external_selected
              << " both_hit=" << both_hit << " not_found=" << not_found
              << " none_error=" << none_error
              << " master_errors=" << master_errors
              << " external_errors=" << external_errors
              << " master_ms=" << timing.master_us / 1000.0
              << " external_ms=" << timing.external_us / 1000.0
              << " meta_phase_ms=" << timing.meta_phase_us / 1000.0
              << " overlapped=" << (timing.overlapped ? 1 : 0);
    return merged;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetWithMergedMeta(
    const std::vector<std::string>& object_keys,
    const std::vector<ExternalPoolMergedKeyMeta>& merged,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool group_by_target) {
    std::vector<tl::expected<void, ErrorCode>> results(object_keys.size());
    if (merged.size() != object_keys.size()) {
        for (auto& result : results) {
            result = tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        return results;
    }

    std::vector<QueryResult> dram_query_results;
    std::vector<size_t> dram_indices;
    std::vector<std::string> dram_keys;
    std::unordered_map<std::string, std::vector<Slice>> dram_slices;
    std::vector<size_t> ext_indices;
    std::vector<std::string> ext_keys;
    std::unordered_map<std::string, std::vector<Slice>> ext_slices;
    size_t dram_selected = 0;
    size_t external_selected = 0;
    for (size_t i = 0; i < object_keys.size(); ++i) {
        const auto& entry = merged[i];
        const auto& key = object_keys[i];
        switch (entry.decision.source) {
            case ExternalPoolReadSource::kDram: {
                results[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
                if (!entry.master_query_result.has_value()) {
                    break;
                }
                auto slices_it = slices.find(key);
                if (slices_it == slices.end()) {
                    results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                    break;
                }
                ++dram_selected;
                dram_query_results.emplace_back(*entry.master_query_result);
                dram_indices.push_back(i);
                dram_keys.push_back(key);
                dram_slices[key] = slices_it->second;
                break;
            }
            case ExternalPoolReadSource::kExternal: {
                auto slices_it = slices.find(key);
                if (slices_it == slices.end()) {
                    results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                    break;
                }
                ++external_selected;
                ext_indices.push_back(i);
                ext_keys.push_back(key);
                ext_slices[key] = slices_it->second;
                break;
            }
            case ExternalPoolReadSource::kNone:
                results[i] = tl::unexpected(entry.decision.error);
                break;
        }
    }

    // Data phase: the DRAM batch read and the external get_batch run in
    // parallel; DRAM is preferred for both-hit keys.
    ExternalPoolMetaQueryTiming timing;
    std::vector<tl::expected<void, ErrorCode>> ext_results(ext_keys.size());
    std::thread external_worker;
    timing.external_issued = std::chrono::steady_clock::now();
    if (!ext_keys.empty()) {
        external_worker =
            std::thread([this, &ext_keys, &ext_slices, &ext_results, &timing] {
                ext_results = ExternalPoolGetBatch(ext_keys, ext_slices);
                timing.external_done = std::chrono::steady_clock::now();
            });
    }
    timing.master_issued = std::chrono::steady_clock::now();
    std::vector<tl::expected<void, ErrorCode>> dram_results;
    if (!dram_keys.empty()) {
        dram_results = BatchGetMasterData(dram_keys, dram_query_results,
                                          dram_slices, group_by_target);
    }
    timing.master_done = std::chrono::steady_clock::now();
    if (external_worker.joinable()) {
        external_worker.join();
    }
    if (ext_keys.empty()) {
        timing.external_done = timing.external_issued;
    }
    timing.Finalize();
    ObserveExternalPoolDataPhase(timing, !dram_keys.empty(), !ext_keys.empty());
    for (size_t j = 0; j < ext_keys.size(); ++j) {
        results[ext_indices[j]] = ext_results[j];
    }

    // A DRAM data failure can use FBS if it hit or its lookup was skipped.
    std::vector<size_t> fallback_positions;
    std::vector<std::string> fallback_keys;
    std::unordered_map<std::string, std::vector<Slice>> fallback_slices;
    for (size_t k = 0; k < dram_keys.size(); ++k) {
        const size_t index = dram_indices[k];
        if (dram_results[k]) {
            results[index] = tl::expected<void, ErrorCode>{};
            continue;
        }
        const ErrorCode error = dram_results[k].error();
        const auto& entry = merged[index];
        if (entry.external.MayServeFallback() &&
            (error == ErrorCode::OBJECT_NOT_FOUND ||
             error == ErrorCode::INVALID_REPLICA ||
             error == ErrorCode::TRANSFER_FAIL)) {
            auto slices_it = slices.find(object_keys[index]);
            if (slices_it != slices.end()) {
                fallback_positions.push_back(index);
                fallback_keys.push_back(object_keys[index]);
                fallback_slices[object_keys[index]] = slices_it->second;
                results[index] = tl::unexpected(error);
                continue;
            }
        }
        results[index] = tl::unexpected(error);
    }
    if (!fallback_keys.empty()) {
        auto fallback = ExternalPoolGetBatch(fallback_keys, fallback_slices);
        for (size_t j = 0; j < fallback_keys.size(); ++j) {
            if (fallback[j]) {
                results[fallback_positions[j]] =
                    tl::expected<void, ErrorCode>{};
            } else if (fallback[j].error() != ErrorCode::OBJECT_NOT_FOUND) {
                results[fallback_positions[j]] =
                    tl::unexpected(fallback[j].error());
            }
        }
    }
    LOG(INFO) << "external_pool_read_merge op=batch_get_merged keys="
              << object_keys.size() << " dram_keys=" << dram_keys.size()
              << " external_keys=" << ext_keys.size()
              << " dram_batch_rpcs=" << (dram_keys.empty() ? 0 : 1)
              << " external_get_batches_requested="
              << (ext_keys.empty() ? 0 : 1)
              << " dram_ms=" << timing.master_us / 1000.0
              << " external_ms=" << timing.external_us / 1000.0
              << " data_phase_ms=" << timing.meta_phase_us / 1000.0
              << " data_overlapped=" << (timing.overlapped ? 1 : 0)
              << " fallback_external_keys=" << fallback_keys.size();
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetMasterData(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool group_by_target) {
    // The external-pool data phase passes already-merged Master metadata; run
    // the original DRAM transfer path without a second external meta query.
    ExternalPoolDramOnlyScope scope;
    return BatchGet(object_keys, query_results, slices, group_by_target);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetExternalData(
    const std::vector<std::string>& object_keys,
    const std::unordered_map<std::string, std::vector<Slice>>& slices) {
    return ExternalPoolGetBatch(object_keys, slices);
}

std::vector<tl::expected<void, ErrorCode>>
Client::BatchGetPreQueriedExternalPool(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool group_by_target) {
    if (query_results.size() != object_keys.size()) {
        return BatchGetMasterData(object_keys, query_results, slices,
                                  group_by_target);
    }
    // Only reached with a backend set (see the dispatch point).
    std::vector<ExternalPoolMergedKeyMeta> merged(object_keys.size());
    ExternalPoolMetaQueryTiming timing;
    std::vector<ExternalPoolLayerMeta> external_meta;
    if (!external_pool_meta_miss_only_) {
        timing.external_issued = std::chrono::steady_clock::now();
        external_meta = ExternalPoolExistsBatch(object_keys);
        timing.external_done = std::chrono::steady_clock::now();
        timing.master_issued = timing.external_issued;
        timing.master_done = timing.external_done;
        timing.Finalize();
        RecordExternalPoolMetaTiming(timing);
    } else if (auto* metric = GetExternalPoolMetric()) {
        metric->events.inc({"fbs_meta_filtered_keys"}, object_keys.size());
    }
    size_t both_hit = 0;
    for (size_t i = 0; i < object_keys.size(); ++i) {
        auto& entry = merged[i];
        entry.external = external_meta.empty()
                             ? ExternalPoolLayerMeta::Unchecked()
                             : external_meta[i];
        // Pre-queried overload: every passed QueryResult is a Master hit, so
        // the merge always resolves to DRAM; an external hit only serves as
        // the fallback when the DRAM data read fails.
        const ExternalPoolLayerMeta master_meta = ExternalPoolLayerMeta::Hit();
        entry.master_query_result.emplace(query_results[i]);
        entry.decision =
            MergeExternalPoolLayerMeta(master_meta, entry.external);
        RecordExternalPoolReadMerge(master_meta, entry.external,
                                    entry.decision);
        if (entry.external.IsHit()) {
            ++both_hit;
        }
    }
    LOG(INFO) << "external_pool_read_merge op=batch_get_prequeried keys="
              << object_keys.size() << " master_rpcs=0"
              << " external_exists_batch_rpcs=" << !external_meta.empty()
              << " dram_selected=" << object_keys.size()
              << " external_selected=0 both_hit=" << both_hit
              << " not_found=0 none_error=0";
    return BatchGetWithMergedMeta(object_keys, merged, slices, group_by_target);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetWithExternalPool(
    const std::vector<std::string>& object_keys,
    std::unordered_map<std::string, std::vector<Slice>>& slices) {
    if (object_keys.empty()) {
        return {};
    }
    auto merged = BatchQueryMerged(object_keys);
    return BatchGetWithMergedMeta(object_keys, merged, slices);
}

tl::expected<void, ErrorCode> Client::GetSingleExternalPool(
    const std::string& object_key, std::vector<Slice>& slices) {
    std::unordered_map<std::string, std::vector<Slice>> slice_map;
    slice_map.emplace(object_key, slices);
    auto results = BatchGet(std::vector<std::string>{object_key}, slice_map);
    if (results.empty()) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return results[0];
}

tl::expected<void, ErrorCode> Client::GetWithExternalPool(
    const std::string& object_key, const QueryResult& query_result,
    std::vector<Slice>& slices) {
    std::vector<std::string> keys{object_key};
    std::vector<QueryResult> query_results{query_result};
    std::unordered_map<std::string, std::vector<Slice>> slice_map;
    slice_map.emplace(object_key, slices);
    auto results = BatchGet(keys, query_results, slice_map, false);
    if (results.empty()) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return results[0];
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchIsExistExternalPool(
    const std::vector<std::string>& keys) {
    if (keys.empty()) {
        return {};
    }
    ExternalPoolMetaQueryTiming timing;
    std::vector<tl::expected<bool, ErrorCode>> response;
    auto external_meta = QueryExternalPoolMeta(
        keys, timing, "master_exists", "meta_exists",
        [&] {
            response = master_client_.BatchExistKey(keys);
            return response.size() == keys.size() &&
                   std::all_of(
                       response.begin(), response.end(),
                       [](const auto& entry) { return entry && *entry; });
        },
        [&](size_t i) {
            return i < response.size() && response[i] && *response[i];
        });
    external_pool_master_meta_batch_rpcs_.fetch_add(1,
                                                    std::memory_order_relaxed);

    if (response.size() != keys.size()) {
        LOG(ERROR) << "BatchExistKey response size mismatch. Expected: "
                   << keys.size() << ", Got: " << response.size();
    }
    std::vector<tl::expected<bool, ErrorCode>> merged;
    merged.reserve(keys.size());
    size_t dram_selected = 0;
    size_t external_selected = 0;
    size_t both_hit = 0;
    size_t not_found = 0;
    size_t none_error = 0;
    size_t master_errors = 0;
    size_t external_errors = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        ExternalPoolLayerMeta master_meta;
        if (i >= response.size()) {
            master_meta = ExternalPoolLayerMeta::Error(ErrorCode::RPC_FAIL);
        } else if (!response[i]) {
            master_meta = ExternalPoolLayerMeta::Error(response[i].error());
        } else {
            master_meta = *response[i] ? ExternalPoolLayerMeta::Hit()
                                       : ExternalPoolLayerMeta::NotFound();
        }
        const auto external = external_meta.empty()
                                  ? ExternalPoolLayerMeta::Unchecked()
                                  : external_meta[i];
        const auto decision = MergeExternalPoolLayerMeta(master_meta, external);
        RecordExternalPoolReadMerge(master_meta, external, decision);
        if (master_meta.IsHit() && external.IsHit()) {
            ++both_hit;
        }
        if (master_meta.IsError()) {
            ++master_errors;
        }
        if (external.IsError()) {
            ++external_errors;
        }
        if (decision.source != ExternalPoolReadSource::kNone) {
            if (decision.source == ExternalPoolReadSource::kDram) {
                ++dram_selected;
            } else {
                ++external_selected;
            }
            merged.emplace_back(true);
        } else if (decision.error == ErrorCode::OBJECT_NOT_FOUND) {
            ++not_found;
            merged.emplace_back(false);
        } else {
            ++none_error;
            merged.emplace_back(tl::unexpected(decision.error));
        }
    }
    if (auto* metric = GetExternalPoolMetric()) {
        metric->events.inc({"meta_exists_dram_keys"}, dram_selected);
        metric->events.inc({"meta_exists_fbs_keys"}, external_selected);
        metric->events.inc({"meta_exists_miss_keys"}, not_found);
        metric->events.inc({"meta_exists_error_keys"}, none_error);
    }
    LOG(INFO) << "external_pool_read_merge op=batch_is_exist keys="
              << keys.size() << " master_rpcs=1"
              << " external_meta_skipped=" << external_meta.empty()
              << " dram_selected=" << dram_selected
              << " external_selected=" << external_selected
              << " both_hit=" << both_hit << " not_found=" << not_found
              << " none_error=" << none_error
              << " master_errors=" << master_errors
              << " external_errors=" << external_errors
              << " master_ms=" << timing.master_us / 1000.0
              << " external_ms=" << timing.external_us / 1000.0
              << " meta_phase_ms=" << timing.meta_phase_us / 1000.0
              << " overlapped=" << (timing.overlapped ? 1 : 0);
    return merged;
}

}  // namespace mooncake
