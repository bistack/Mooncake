#include <glog/logging.h>

#include <chrono>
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

ExternalPoolMergedBatchMeta Client::BatchQueryMerged(
    const std::vector<std::string>& object_keys) {
    ExternalPoolMergedBatchMeta merged;
    merged.keys.resize(object_keys.size());
    if (object_keys.empty()) {
        return merged;
    }
    const bool has_external = external_pool_backend_ != nullptr;
    std::vector<ExternalPoolLayerMeta> external_meta(
        object_keys.size(), ExternalPoolLayerMeta::NotFound());
    std::thread external_worker;
    merged.timing.external_issued = std::chrono::steady_clock::now();
    if (has_external) {
        external_worker = std::thread([this, &object_keys, &external_meta,
                                       &merged] {
            external_meta = ExternalPoolExistsBatch(object_keys);
            merged.timing.external_done = std::chrono::steady_clock::now();
        });
    }
    merged.timing.master_issued = std::chrono::steady_clock::now();
    auto master_results = BatchQuery(object_keys);
    merged.timing.master_done = std::chrono::steady_clock::now();
    if (external_worker.joinable()) {
        external_worker.join();
    }
    if (!has_external) {
        merged.timing.external_done = merged.timing.external_issued;
    }
    merged.timing.Finalize();
    external_pool_query_batches_.fetch_add(1, std::memory_order_relaxed);
    external_pool_master_meta_batch_rpcs_.fetch_add(1,
                                                    std::memory_order_relaxed);
    if (has_external) {
        RecordExternalPoolMetaTiming(merged.timing);
    }

    size_t dram_selected = 0;
    size_t external_selected = 0;
    size_t both_hit = 0;
    size_t not_found = 0;
    size_t none_error = 0;
    size_t master_errors = 0;
    size_t external_errors = 0;
    for (size_t i = 0; i < object_keys.size(); ++i) {
        auto& entry = merged.keys[i];
        entry.external = external_meta[i];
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
        entry.master = master_meta;
        entry.decision =
            MergeExternalPoolLayerMeta(master_meta, entry.external);
        if (has_external) {
            RecordExternalPoolReadMerge(master_meta, entry.external,
                                        entry.decision);
        }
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
    LOG(INFO) << "external_pool_read_merge op=batch_query_merged keys="
              << object_keys.size() << " master_rpcs=1"
              << " external_exists_batch_rpcs=" << (has_external ? 1 : 0)
              << " dram_selected=" << dram_selected
              << " external_selected=" << external_selected
              << " both_hit=" << both_hit << " not_found=" << not_found
              << " none_error=" << none_error
              << " master_errors=" << master_errors
              << " external_errors=" << external_errors
              << " master_ms=" << merged.timing.master_us / 1000.0
              << " external_ms=" << merged.timing.external_us / 1000.0
              << " meta_phase_ms=" << merged.timing.meta_phase_us / 1000.0
              << " overlapped=" << (merged.timing.overlapped ? 1 : 0);
    return merged;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetWithMergedMeta(
    const std::vector<std::string>& object_keys,
    const ExternalPoolMergedBatchMeta& merged,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool group_by_target) {
    std::vector<tl::expected<void, ErrorCode>> results(object_keys.size());
    if (merged.keys.size() != object_keys.size()) {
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
        const auto& entry = merged.keys[i];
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
                dram_query_results.emplace_back(
                    *entry.master_query_result);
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
        external_worker = std::thread([this, &ext_keys, &ext_slices,
                                       &ext_results, &timing] {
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
    if (!external_worker.joinable() && ext_keys.empty()) {
        timing.external_done = timing.external_issued;
    }
    timing.Finalize();
    if (!ext_keys.empty() && !dram_keys.empty() && timing.overlapped) {
        external_pool_data_phase_overlaps_.fetch_add(
            1, std::memory_order_relaxed);
    }
    for (size_t j = 0; j < ext_keys.size(); ++j) {
        results[ext_indices[j]] = ext_results[j];
    }

    // DRAM results; a both-hit key whose DRAM data read fails reuses the
    // already-merged external hit with one fallback get_batch (no metadata
    // query).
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
        const auto& entry = merged.keys[index];
        if (entry.external.IsHit() &&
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
              << " external_get_batch_rpcs=" << (ext_keys.empty() ? 0 : 1)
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

std::vector<tl::expected<void, ErrorCode>> Client::BatchGetPreQueriedExternalPool(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool group_by_target) {
    if (query_results.size() != object_keys.size()) {
        return BatchGetMasterData(object_keys, query_results, slices,
                                  group_by_target);
    }
    const bool has_external = external_pool_backend_ != nullptr;
    ExternalPoolMergedBatchMeta merged;
    merged.keys.resize(object_keys.size());
    ExternalPoolMetaQueryTiming timing;
    std::vector<ExternalPoolLayerMeta> external_meta(
        object_keys.size(), ExternalPoolLayerMeta::NotFound());
    timing.external_issued = std::chrono::steady_clock::now();
    if (has_external) {
        external_meta = ExternalPoolExistsBatch(object_keys);
    }
    timing.external_done = std::chrono::steady_clock::now();
    timing.master_issued = timing.external_issued;
    timing.master_done = timing.external_done;
    timing.Finalize();
    if (has_external) {
        RecordExternalPoolMetaTiming(timing);
    }
    size_t dram_selected = 0;
    size_t external_selected = 0;
    size_t both_hit = 0;
    size_t not_found = 0;
    size_t none_error = 0;
    for (size_t i = 0; i < object_keys.size(); ++i) {
        auto& entry = merged.keys[i];
        entry.external = external_meta[i];
        // Pre-queried overload: every passed QueryResult is a Master hit.
        ExternalPoolLayerMeta master_meta = ExternalPoolLayerMeta::Hit();
        entry.master_query_result.emplace(query_results[i]);
        entry.master = master_meta;
        entry.decision =
            MergeExternalPoolLayerMeta(master_meta, entry.external);
        if (has_external) {
            RecordExternalPoolReadMerge(master_meta, entry.external,
                                        entry.decision);
        }
        if (master_meta.IsHit() && entry.external.IsHit()) {
            ++both_hit;
        }
        if (entry.decision.source == ExternalPoolReadSource::kDram) {
            ++dram_selected;
        } else if (entry.decision.source == ExternalPoolReadSource::kExternal) {
            ++external_selected;
        } else if (entry.decision.error == ErrorCode::OBJECT_NOT_FOUND) {
            ++not_found;
        } else {
            ++none_error;
        }
    }
    LOG(INFO) << "external_pool_read_merge op=batch_get_prequeried keys="
              << object_keys.size() << " master_rpcs=0"
              << " external_exists_batch_rpcs=" << (has_external ? 1 : 0)
              << " dram_selected=" << dram_selected
              << " external_selected=" << external_selected
              << " both_hit=" << both_hit << " not_found=" << not_found
              << " none_error=" << none_error;
    return BatchGetWithMergedMeta(object_keys, merged, slices,
                                  group_by_target);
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
    // Batch meta phase: Master BatchExistKey and one external exists_batch
    // call are issued concurrently; results merge per key (DRAM preferred).
    std::vector<ExternalPoolLayerMeta> external_meta(
        keys.size(), ExternalPoolLayerMeta::NotFound());
    ExternalPoolMetaQueryTiming timing;
    timing.external_issued = std::chrono::steady_clock::now();
    std::thread external_worker([this, &keys, &external_meta, &timing] {
        external_meta = ExternalPoolExistsBatch(keys);
        timing.external_done = std::chrono::steady_clock::now();
    });
    timing.master_issued = std::chrono::steady_clock::now();
    external_pool_master_meta_batch_rpcs_.fetch_add(1,
                                                    std::memory_order_relaxed);
    auto response = master_client_.BatchExistKey(keys);
    timing.master_done = std::chrono::steady_clock::now();
    external_worker.join();
    timing.Finalize();
    RecordExternalPoolMetaTiming(timing);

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
        const auto decision =
            MergeExternalPoolLayerMeta(master_meta, external_meta[i]);
        RecordExternalPoolReadMerge(master_meta, external_meta[i], decision);
        if (master_meta.IsHit() && external_meta[i].IsHit()) {
            ++both_hit;
        }
        if (master_meta.IsError()) {
            ++master_errors;
        }
        if (external_meta[i].IsError()) {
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
    LOG(INFO) << "external_pool_read_merge op=batch_is_exist keys="
              << keys.size() << " master_rpcs=1"
              << " external_exists_batch_rpcs=1"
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

tl::expected<bool, ErrorCode> Client::IsExistExternalPool(
    const std::string& key) {
    auto results = BatchIsExist(std::vector<std::string>{key});
    if (results.empty()) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return results[0];
}

}  // namespace mooncake
