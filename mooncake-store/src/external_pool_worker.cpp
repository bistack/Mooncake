#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client_service.h"
#include "config/external_pool_config.h"
#include "device/accelerator_registry.h"
#include "device/runtime_accelerator.h"
#include "external_pool_backend.h"

namespace mooncake {
namespace {

// Optional process-local hint used to hand the preallocated pinned staging
// slab to an external pool plugin during open(). The external pool ABI has no
// registration entry (and must not change), so the region is published to the
// plugin as "0x<base>:<bytes>" only for the duration of plugin open; a plugin
// that supports RDMA direct read registers the slab once as its read pool.
// Plugins that ignore the hint keep the existing staged read path.
constexpr const char* kStagePoolEnv = "MOONCAKE_NVME_POOL_STAGE_POOL";
constexpr size_t kExistsSubbatchKeys = 1024;
constexpr size_t kParallelExistsSubbatches = 2;

std::shared_ptr<ExternalPoolBackend> OpenBackendWithStagePool(
    const ExternalPoolConfig& config, PinnedStagingPool* stage_pool,
    std::string* error) {
    static std::mutex hint_mutex;
    std::lock_guard<std::mutex> lock(hint_mutex);
    const bool publish =
        stage_pool != nullptr && stage_pool->region_base() != nullptr;
    std::optional<std::string> previous;
    if (publish) {
        if (const char* value = std::getenv(kStagePoolEnv)) {
            previous = value;
        }
        char hint[64];
        std::snprintf(
            hint, sizeof(hint), "0x%llx:%zu",
            static_cast<unsigned long long>(
                reinterpret_cast<uintptr_t>(stage_pool->region_base())),
            stage_pool->region_bytes());
        if (setenv(kStagePoolEnv, hint, 1) != 0) {
            LOG(WARNING) << "external_pool_stage_hint setenv failed";
        }
    }
    auto backend = CreateDynamicExternalPoolBackend(config, error);
    if (publish) {
        if (previous.has_value()) {
            setenv(kStagePoolEnv, previous->c_str(), 1);
        } else {
            unsetenv(kStagePoolEnv);
        }
    }
    return backend;
}

}  // namespace

void Client::SetExternalPoolBackend(
    std::shared_ptr<ExternalPoolBackend> backend) {
    if (external_pool_backend_) {
        throw std::invalid_argument(
            "external NVMe pool backend must be configured once");
    }
    if (!backend) {
        return;
    }
    if (const char* miss_only =
            std::getenv("MOONCAKE_EXTERNAL_POOL_META_MISS_ONLY")) {
        external_pool_meta_miss_only_ = std::string_view(miss_only) == "1";
    }
    if (const char* fast_path =
            std::getenv("MOONCAKE_EXTERNAL_POOL_DRAM_FAST_PATH");
        !external_pool_meta_miss_only_ && fast_path != nullptr &&
        std::string_view(fast_path) == "1") {
        external_pool_exists_workers_ = std::make_unique<ThreadPool>(2);
    }
    if (const char* split =
            std::getenv("MOONCAKE_EXTERNAL_POOL_SPLIT_EXISTS_BATCH");
        split != nullptr && std::string_view(split) == "1") {
        external_pool_exists_subbatch_workers_ =
            std::make_unique<ThreadPool>(kParallelExistsSubbatches);
    }
    external_pool_backend_ = std::move(backend);
    LOG(INFO) << "External NVMe pool backend configured: name="
              << external_pool_backend_->name()
              << ", meta_miss_only=" << external_pool_meta_miss_only_
              << ", heartbeat_ms="
              << external_pool_heartbeat_interval_ms_.load();
    external_pool_worker_running_.store(true, std::memory_order_release);
    external_pool_worker_ = std::thread(&Client::ExternalPoolWorkerLoop, this);
}

bool Client::ExternalPoolRequested() const {
    const char* lib = std::getenv("MOONCAKE_NVME_POOL_LIB");
    return lib != nullptr && *lib != '\0';
}

tl::expected<void, ErrorCode> Client::InitExternalPool() {
    const ExternalPoolConfig config = ExternalPoolConfig::FromEnvironment();
    if (config.library_path.empty()) {
        return {};
    }
    external_pool_heartbeat_interval_ms_.store(config.heartbeat_interval_ms,
                                               std::memory_order_relaxed);
    const auto runtime_accelerators =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (config.stage_prealloc_buffers > 0 &&
        config.stage_prealloc_buffer_bytes > 0 &&
        !runtime_accelerators.Devices().empty()) {
        // Dedicated readback staging slab: one contiguous pinned allocation
        // with a 64-byte page header prefix per slot. Its quota is separate
        // from the shared D2H staging pool (pinned_buffer_pool_) so
        // preallocation never reduces the D2H slot budget, and the plugin can
        // register the whole region once as an RDMA direct-read pool.
        auto pool = std::make_unique<PinnedStagingPool>();
        if (pool->Initialize(config.stage_prealloc_buffers,
                             config.stage_prealloc_buffer_bytes)) {
            LOG(INFO) << "external_pool_stage_prealloc mode=slab slots="
                      << pool->slot_count()
                      << " slot_bytes=" << pool->slot_bytes()
                      << " header_bytes=" << PinnedStagingPool::kPageHeaderBytes
                      << " region_bytes=" << pool->region_bytes()
                      << " base=" << pool->region_base();
            external_pool_stage_pool_ = std::move(pool);
        } else {
            LOG(WARNING)
                << "external_pool_stage_prealloc failed: unable to allocate "
                << config.stage_prealloc_buffers << " x "
                << config.stage_prealloc_buffer_bytes
                << " pinned staging slab; staging falls back to on-demand "
                   "pinned or pageable memory with a warning";
        }
    }
    std::string error;
    auto backend = OpenBackendWithStagePool(
        config, external_pool_stage_pool_.get(), &error);
    if (!backend) {
        LOG(ERROR) << "Failed to load external NVMe pool plugin "
                   << config.library_path << ": " << error;
        external_pool_stage_pool_.reset();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    SetExternalPoolBackend(std::move(backend));
    return {};
}

void Client::StopExternalPoolWorker() {
    if (!external_pool_worker_.joinable()) {
        return;
    }
    {
        std::lock_guard<std::mutex> lock(external_pool_worker_mutex_);
        external_pool_worker_running_.store(false, std::memory_order_release);
    }
    external_pool_worker_cv_.notify_all();
    external_pool_worker_.join();
}

void Client::ExternalPoolWorkerLoop() {
    const std::string name =
        external_pool_backend_ ? external_pool_backend_->name() : "";
    LOG(INFO) << "External NVMe pool writeback worker started: backend=" << name
              << ", client_id=" << client_id_;
    // Opt in only for backends supporting concurrent Put on one handle.
    // One bounded batch at a time, independent of TE and foreground reads.
    std::unique_ptr<ThreadPool> writers;
    size_t writer_count = 1;
    if (const char* raw = std::getenv("MOONCAKE_EXTERNAL_POOL_WRITERS")) {
        char* end = nullptr;
        const auto count = std::strtol(raw, &end, 10);
        if (end != raw && *end == 0 && count > 1 && count <= 32) {
            writer_count = static_cast<size_t>(count);
            writers = std::make_unique<ThreadPool>(writer_count);
        }
    }
    LOG(INFO) << "External pool writers=" << writer_count;
    // Tasks arrive on the Ping heartbeat response, either pushed by
    // StorageHeartbeatThreadMain into external_pool_pending_tasks_ or pulled
    // here once the worker runs out. Results whose report RPC failed are
    // retained (never discarded) and retried before more tasks are executed,
    // so the retained set stays bounded to one batch.
    std::vector<ExternalWritebackResult> unreported;
    while (external_pool_worker_running_.load(std::memory_order_acquire)) {
        bool report_ready = true;
        if (!unreported.empty()) {
            auto notified = master_client_.NotifyExternalPoolWriteback(
                client_id_, unreported);
            if (notified) {
                unreported.clear();
            } else {
                report_ready = false;
                LOG(WARNING)
                    << "NotifyExternalPoolWriteback failed; retaining "
                    << unreported.size()
                    << " result(s) for retry: " << toString(notified.error());
            }
        }
        bool processed = false;
        if (report_ready) {
            std::vector<ReceivedExternalWritebackTask> tasks;
            {
                std::lock_guard<std::mutex> lock(external_pool_worker_mutex_);
                tasks.swap(external_pool_pending_tasks_);
            }
            // Out of tasks: ask the master at the writeback heartbeat's pace,
            // so eager writeback follows the Put rate instead of the 1 s
            // storage heartbeat.
            if (tasks.empty()) {
                const auto received_at = std::chrono::steady_clock::now();
                for (auto& task : PullExternalWritebackTasks()) {
                    tasks.push_back({std::move(task), received_at});
                }
            }
            if (!tasks.empty()) {
                processed = true;
                auto results =
                    ExecuteExternalWritebackTasks(tasks, writers.get());
                if (!results.empty()) {
                    auto notified = master_client_.NotifyExternalPoolWriteback(
                        client_id_, results);
                    if (!notified) {
                        LOG(WARNING)
                            << "NotifyExternalPoolWriteback failed; retaining "
                            << results.size() << " result(s) for retry: "
                            << toString(notified.error());
                        unreported = std::move(results);
                    }
                }
            }
        }
        if (processed && unreported.empty()) {
            continue;
        }
        std::unique_lock<std::mutex> lock(external_pool_worker_mutex_);
        external_pool_worker_cv_.wait_for(
            lock,
            std::chrono::milliseconds(
                external_pool_heartbeat_interval_ms_.load()),
            [this, &unreported] {
                return !external_pool_worker_running_.load(
                           std::memory_order_acquire) ||
                       (unreported.empty() &&
                        !external_pool_pending_tasks_.empty());
            });
    }
    // Best-effort final report; the master aborts any remaining pending and
    // in-flight tasks for this client when it offboards, releasing pins and
    // applying the retry-or-release rule.
    if (!unreported.empty()) {
        auto notified =
            master_client_.NotifyExternalPoolWriteback(client_id_, unreported);
        if (!notified) {
            LOG(WARNING) << "NotifyExternalPoolWriteback failed during "
                            "shutdown: "
                         << toString(notified.error());
        }
        unreported.clear();
    }
    LOG(INFO) << "External NVMe pool writeback worker stopped: backend="
              << name;
}

std::vector<ExternalWritebackTask> Client::PullExternalWritebackTasks() {
    std::vector<ExternalWritebackTask> tasks;
    // The same Ping heartbeat StorageHeartbeatThreadMain issues, sent by the
    // worker itself when idle; the response carries the tasks the master
    // queues for this client. Reconnecting is left to the storage heartbeat.
    auto ping = master_client_.Ping();
    if (ping && ping->external_pool_writeback_tasks) {
        tasks = std::move(*ping->external_pool_writeback_tasks);
    }
    return tasks;
}

std::vector<ExternalWritebackResult> Client::ExecuteExternalWritebackTasks(
    const std::vector<ReceivedExternalWritebackTask>& tasks,
    ThreadPool* writers) {
    auto* metric = GetExternalPoolMetric();
    auto run = [this, metric](const ReceivedExternalWritebackTask& entry) {
        const auto& task = entry.task;
        if (metric) {
            metric->latency_us.observe({"writeback_queue"},
                                       elapsed_us_since(entry.received_at));
        }
        ExternalWritebackResult result;
        result.tenant_id = task.tenant_id;
        result.key = task.key;
        result.token = task.token;
        result.success = false;
        // Past its deadline the master no longer pins the source, which may
        // by now hold another object: never store from it.
        if (task.timeout_ms != 0 &&
            std::chrono::steady_clock::now() - entry.received_at >
                std::chrono::milliseconds(task.timeout_ms)) {
            result.error = "task expired before execution";
            LOG(WARNING) << "External writeback skipped, task expired key="
                         << task.key;
            return result;
        }
        // Each store client mounts one DRAM segment; read the task's offset
        // from that segment.
        Segment segment;
        {
            std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
            if (mounted_segments_.size() != 1) {
                result.error = "missing or ambiguous writeback segment";
                return result;
            }
            segment = mounted_segments_.begin()->second;
            if (segment.name != task.segment_name || task.length == 0 ||
                task.offset > segment.size ||
                task.length > segment.size - task.offset) {
                result.error = "invalid writeback segment or range";
                return result;
            }
        }
        void* address = reinterpret_cast<void*>(segment.base + task.offset);
        // The master pins the source replica until we report, so the DRAM
        // bytes stay valid for the synchronous backend Put.
        const std::string tenant =
            task.tenant_id.empty() ? tenant_id() : task.tenant_id;
        std::vector<Slice> slices{{address, task.length}};
        const auto put_start = metric ? std::chrono::steady_clock::now()
                                      : std::chrono::steady_clock::time_point{};
        auto status = external_pool_backend_->Put(tenant, task.key, slices);
        if (metric) {
            metric->latency_us.observe({"fbs_put_backend"},
                                       elapsed_us_since(put_start));
            metric->events.inc({status.ok() ? "fbs_put_ok" : "fbs_put_error"});
            if (status.ok()) {
                metric->bytes.inc({"fbs_put"}, task.length);
            }
        }
        if (status.ok()) {
            result.success = true;
            VLOG(1) << "External writeback stored key=" << task.key
                    << ", bytes=" << task.length
                    << ", segment=" << task.segment_name
                    << ", offset=" << task.offset;
        } else {
            result.error =
                status.message.empty() ? toString(status.code) : status.message;
            LOG(WARNING) << "External writeback failed key=" << task.key
                         << ", error=" << result.error;
        }
        return result;
    };
    std::vector<ExternalWritebackResult> results;
    results.reserve(tasks.size());
    if (!writers || tasks.size() < 2) {
        for (const auto& entry : tasks) results.push_back(run(entry));
        return results;
    }
    // Preserve token order and wait for all writers before reporting completion
    // to the master. A slow writer must not outlive its source pin.
    std::vector<std::future<ExternalWritebackResult>> futures;
    futures.reserve(tasks.size());
    for (const auto& entry : tasks) {
        auto job =
            std::make_shared<std::packaged_task<ExternalWritebackResult()>>(
                [run, entry] { return run(entry); });
        futures.emplace_back(job->get_future());
        writers->enqueue([job] { (*job)(); });
    }
    for (size_t i = 0; i < tasks.size(); ++i) {
        try {
            results.push_back(futures[i].get());
        } catch (...) {
            const auto& task = tasks[i].task;
            results.push_back({task.tenant_id, task.key, task.token, false,
                               "external writeback exception"});
        }
    }
    return results;
}

std::vector<ExternalPoolLayerMeta> Client::ExternalPoolExistsBatch(
    const std::vector<std::string>& keys,
    const std::shared_ptr<const std::atomic<bool>>& abandoned) {
    if (!external_pool_backend_ || keys.empty()) {
        return std::vector<ExternalPoolLayerMeta>(
            keys.size(), ExternalPoolLayerMeta::NotFound());
    }
    // Deduplicate before partitioning, including keys repeated across
    // sub-batch boundaries.
    std::vector<std::string> unique_keys;
    std::unordered_map<std::string, size_t> key_to_unique;
    std::vector<size_t> position_to_unique(keys.size());
    unique_keys.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto [it, inserted] =
            key_to_unique.emplace(keys[i], unique_keys.size());
        if (inserted) {
            unique_keys.push_back(keys[i]);
        }
        position_to_unique[i] = it->second;
    }
    auto* metric = GetExternalPoolMetric();
    auto query = [this, abandoned,
                  metric](const std::vector<std::string>& sub_keys) {
        if (abandoned && abandoned->load(std::memory_order_relaxed)) {
            return std::vector<ExternalPoolLayerMeta>(
                sub_keys.size(), ExternalPoolLayerMeta::Unchecked());
        }
        std::vector<int32_t> exists;
        const auto backend_start =
            metric ? std::chrono::steady_clock::now()
                   : std::chrono::steady_clock::time_point{};
        auto status =
            external_pool_backend_->ExistsBatch(tenant_id(), sub_keys, &exists);
        if (metric) {
            metric->latency_us.observe({"fbs_exists_backend"},
                                       elapsed_us_since(backend_start));
            metric->batch_keys.observe({"fbs_exists_backend"}, sub_keys.size());
            if (!status.ok() || exists.size() != sub_keys.size()) {
                metric->events.inc({"fbs_exists_error"});
            }
        }
        external_pool_exists_batch_rpcs_.fetch_add(1,
                                                   std::memory_order_relaxed);
        if (!status.ok()) {
            LOG(WARNING) << "External pool exists_batch failed keys="
                         << sub_keys.size() << ", error="
                         << (status.message.empty() ? toString(status.code)
                                                    : status.message);
            return std::vector<ExternalPoolLayerMeta>(
                sub_keys.size(), ExternalPoolLayerMeta::Error(status.code));
        }
        std::vector<ExternalPoolLayerMeta> result;
        result.reserve(sub_keys.size());
        for (size_t i = 0; i < sub_keys.size(); ++i) {
            result.push_back(
                i >= exists.size()
                    ? ExternalPoolLayerMeta::Error(ErrorCode::INTERNAL_ERROR)
                    : (exists[i] ? ExternalPoolLayerMeta::Hit()
                                 : ExternalPoolLayerMeta::NotFound()));
        }
        return result;
    };

    std::vector<ExternalPoolLayerMeta> unique_meta;
    if (external_pool_exists_subbatch_workers_ &&
        unique_keys.size() > kExistsSubbatchKeys) {
        // Submit a bounded wave per logical batch. This leaves the workers
        // available to other lookups between waves and bounds queued work.
        using SubbatchResult = std::vector<ExternalPoolLayerMeta>;
        unique_meta.reserve(unique_keys.size());
        for (size_t start = 0; start < unique_keys.size();) {
            if (abandoned && abandoned->load(std::memory_order_relaxed)) {
                return std::vector<ExternalPoolLayerMeta>(
                    keys.size(), ExternalPoolLayerMeta::Unchecked());
            }
            std::vector<std::future<SubbatchResult>> wave;
            wave.reserve(kParallelExistsSubbatches);
            for (size_t n = 0;
                 n < kParallelExistsSubbatches && start < unique_keys.size();
                 ++n) {
                const size_t end =
                    std::min(start + kExistsSubbatchKeys, unique_keys.size());
                auto task =
                    std::make_shared<std::packaged_task<SubbatchResult()>>(
                        [query, chunk = std::vector<std::string>(
                                    unique_keys.begin() + start,
                                    unique_keys.begin() + end)] {
                            return query(chunk);
                        });
                wave.push_back(task->get_future());
                const auto enqueued =
                    metric ? std::chrono::steady_clock::now()
                           : std::chrono::steady_clock::time_point{};
                external_pool_exists_subbatch_workers_->enqueue([task, metric,
                                                                 enqueued] {
                    if (metric) {
                        metric->latency_us.observe({"fbs_meta_subbatch_queue"},
                                                   elapsed_us_since(enqueued));
                    }
                    (*task)();
                });
                start = end;
            }
            for (auto& chunk : wave) {
                auto result = chunk.get();
                unique_meta.insert(unique_meta.end(), result.begin(),
                                   result.end());
            }
        }
    } else {
        unique_meta = query(unique_keys);
    }
    if (unique_keys.size() == keys.size()) {
        return unique_meta;
    }
    std::vector<ExternalPoolLayerMeta> metas;
    metas.reserve(keys.size());
    for (const size_t index : position_to_unique) {
        metas.push_back(unique_meta[index]);
    }
    return metas;
}

std::vector<tl::expected<void, ErrorCode>> Client::ExternalPoolGetBatch(
    const std::vector<std::string>& keys,
    const std::unordered_map<std::string, std::vector<Slice>>& slices) {
    std::vector<tl::expected<void, ErrorCode>> results(keys.size());
    if (keys.empty()) {
        return results;
    }
    if (!external_pool_backend_) {
        for (auto& result : results) {
            result = tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return results;
    }
    auto* metric = GetExternalPoolMetric();
    const auto read_start = metric ? std::chrono::steady_clock::now()
                                   : std::chrono::steady_clock::time_point{};
    std::vector<std::string> unique_keys;
    std::unordered_map<std::string, size_t> key_to_unique;
    std::vector<size_t> position_to_unique(keys.size());
    std::vector<std::vector<Slice>> unique_slices;
    std::vector<tl::expected<void, ErrorCode>> immediate(keys.size());
    unique_keys.reserve(keys.size());
    unique_slices.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto slices_it = slices.find(keys[i]);
        if (slices_it == slices.end()) {
            immediate[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            position_to_unique[i] = SIZE_MAX;
            continue;
        }
        auto [it, inserted] =
            key_to_unique.emplace(keys[i], unique_keys.size());
        if (inserted) {
            unique_keys.push_back(keys[i]);
            unique_slices.push_back(slices_it->second);
        }
        position_to_unique[i] = it->second;
    }
    if (!unique_keys.empty()) {
        // The plugin writes the object bytes directly into the supplied
        // slices. Device-resident destinations (for example vLLM KV-cache
        // GPU buffers) cannot be written by the plugin's host-side copy, so
        // stage such keys in host memory and copy the result into the
        // destination after the backend read completes. Host destinations
        // stay zero-copy.
        // Device destinations are staged in the client's preallocated pinned
        // staging slab (one contiguous region, fixed slots with a 64-byte page
        // header prefix, reused across calls). The slab is registered once by
        // the plugin as its RDMA direct-read pool, so the readback lands
        // directly in the pinned slot and the subsequent H2D copy is the only
        // payload copy. If the slab was not preallocated, fall back to the
        // shared PinnedBufferPool (on-demand pinned, pageable on failure);
        // slab misses/oversized keys fall back to pageable staging with a
        // warning and never fail the request.
        const auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        PinnedStagingPool* stage_slab = external_pool_stage_pool_.get();
        // Bound the device staging footprint *before* acquiring slots. An
        // oversized batch would force the entire plugin call off direct I/O.
        // Split after deduplication so repeated keys are still read once.
        size_t limit = unique_keys.size();
        if (const char* raw =
                std::getenv("MOONCAKE_EXTERNAL_POOL_READ_BATCH_KEYS")) {
            char* end = nullptr;
            const long n = std::strtol(raw, &end, 10);
            if (end != raw && *end == 0 && n > 0) {
                limit = std::min(limit, static_cast<size_t>(n));
            }
        }
        auto read_batch = [&](const std::vector<std::string>& batch_keys,
                              const std::vector<std::vector<Slice>>&
                                  batch_slices) {
            const auto stage_start =
                metric ? std::chrono::steady_clock::now()
                       : std::chrono::steady_clock::time_point{};
            auto backend_slices = batch_slices;
            std::vector<PinnedStagingPool::Buffer> staging(batch_keys.size());
            std::vector<bool> staged(batch_keys.size(), false);
            size_t staged_keys = 0;
            size_t pinned_keys = 0;
            size_t direct_keys = 0;
            size_t staged_bytes = 0;
            size_t requested_bytes = 0;
            for (size_t i = 0; i < batch_slices.size(); ++i) {
                size_t total = 0;
                bool has_device_destination = false;
                for (const auto& slice : batch_slices[i]) {
                    if (runtime_accelerator.FindDeviceForPointer(slice.ptr) !=
                        nullptr) {
                        has_device_destination = true;
                    }
                    total += slice.size;
                }
                requested_bytes += total;
                if (!has_device_destination || total == 0) {
                    continue;
                }
                if (stage_slab != nullptr) {
                    staging[i] = stage_slab->Acquire(total);
                } else {
                    staging[i] = PinnedStagingPool::Buffer::FromPoolBuffer(
                        pinned_buffer_pool_->Acquire(total));
                }
                backend_slices[i].assign(1, Slice{staging[i].data, total});
                staged[i] = true;
                ++staged_keys;
                staged_bytes += total;
                if (staging[i].pinned) {
                    ++pinned_keys;
                    if (staging[i].direct) {
                        ++direct_keys;
                    }
                } else {
                    LOG(WARNING)
                        << "external_pool_read_stage pinned allocation "
                           "unavailable, "
                           "falling back to pageable staging key="
                        << batch_keys[i] << ", bytes=" << total;
                }
            }
            if (metric) {
                metric->latency_us.observe({"fbs_stage_prepare"},
                                           elapsed_us_since(stage_start));
            }
            if (staged_keys > 0) {
                LOG(INFO) << "external_pool_read_stage op=get_batch keys="
                          << staged_keys << " direct_keys=" << direct_keys
                          << " pinned_keys=" << pinned_keys
                          << " bytes=" << staged_bytes
                          << " total_keys=" << batch_keys.size();
            }
            std::vector<ExternalPoolGetResult> item_results;
            const auto backend_start =
                metric ? std::chrono::steady_clock::now()
                       : std::chrono::steady_clock::time_point{};
            auto status = external_pool_backend_->GetBatch(
                tenant_id(), batch_keys, backend_slices, &item_results);
            if (metric) {
                metric->latency_us.observe({"fbs_get_backend"},
                                           elapsed_us_since(backend_start));
            }
            external_pool_get_batch_rpcs_.fetch_add(1,
                                                    std::memory_order_relaxed);
            std::vector<tl::expected<void, ErrorCode>> statuses(
                batch_keys.size());
            uint64_t copy_us = 0;
            size_t copied_bytes = 0;
            size_t copied_keys = 0;
            if (!status.ok()) {
                LOG(WARNING) << "External pool get_batch failed keys="
                             << batch_keys.size() << ", error="
                             << (status.message.empty() ? toString(status.code)
                                                        : status.message);
                for (auto& entry : statuses) {
                    entry = tl::unexpected(status.code);
                }
            } else {
                for (size_t i = 0; i < batch_keys.size(); ++i) {
                    if (i < item_results.size() &&
                        item_results[i].code == ErrorCode::OK) {
                        if (staged[i]) {
                            const auto copy_start =
                                metric
                                    ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
                            size_t offset = 0;
                            bool copied = true;
                            for (const auto& slice : batch_slices[i]) {
                                if (slice.size == 0) {
                                    continue;
                                }
                                if (!runtime_accelerator.CopyFromHost(
                                        slice.ptr, staging[i].data + offset,
                                        slice.size)) {
                                    LOG(ERROR)
                                        << "External pool host-to-device copy "
                                           "failed key="
                                        << batch_keys[i]
                                        << ", destination=" << slice.ptr
                                        << ", size=" << slice.size;
                                    copied = false;
                                    break;
                                }
                                offset += slice.size;
                            }
                            if (metric) {
                                copy_us += elapsed_us_since(copy_start);
                                copied_bytes += offset;
                                ++copied_keys;
                            }
                            if (!copied) {
                                statuses[i] =
                                    tl::unexpected(ErrorCode::TRANSFER_FAIL);
                                continue;
                            }
                        }
                        statuses[i] = {};
                    } else if (i < item_results.size()) {
                        if (item_results[i].code !=
                            ErrorCode::OBJECT_NOT_FOUND) {
                            LOG(WARNING)
                                << "External pool get failed key="
                                << batch_keys[i]
                                << ", error=" << toString(item_results[i].code);
                        }
                        statuses[i] = tl::unexpected(item_results[i].code);
                    } else {
                        statuses[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                }
            }
            const auto release_start =
                metric ? std::chrono::steady_clock::now()
                       : std::chrono::steady_clock::time_point{};
            for (size_t i = 0; i < staging.size(); ++i) {
                if (!staged[i]) {
                    continue;
                }
                if (stage_slab != nullptr) {
                    stage_slab->Release(std::move(staging[i]));
                } else {
                    pinned_buffer_pool_->Release(
                        std::move(staging[i].fallback));
                }
            }
            if (metric) {
                if (staged_keys > 0) {
                    metric->latency_us.observe({"fbs_stage_release"},
                                               elapsed_us_since(release_start));
                    metric->events.inc({"fbs_stage_keys"}, staged_keys);
                    metric->events.inc({"fbs_direct_slot_keys"}, direct_keys);
                    metric->events.inc({"fbs_pageable_keys"},
                                       staged_keys - pinned_keys);
                }
                if (copied_keys > 0) {
                    metric->latency_us.observe({"fbs_h2d"}, copy_us);
                    metric->bytes.inc({"fbs_h2d"}, copied_bytes);
                }
                metric->batch_keys.observe({"fbs_get_backend"},
                                           batch_keys.size());
                metric->bytes.inc({"fbs_get_requested"}, requested_bytes);
                size_t missing_keys = 0;
                size_t failed_keys = 0;
                for (const auto& result : statuses) {
                    if (!result) {
                        if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                            ++missing_keys;
                        } else {
                            ++failed_keys;
                        }
                    }
                }
                metric->events.inc(
                    {"fbs_get_hit_keys"},
                    batch_keys.size() - missing_keys - failed_keys);
                metric->events.inc({"fbs_get_miss_keys"}, missing_keys);
                metric->events.inc({"fbs_get_error_keys"}, failed_keys);
            }
            return statuses;
        };
        std::vector<tl::expected<void, ErrorCode>> unique_statuses;
        if (limit == unique_keys.size()) {
            unique_statuses = read_batch(unique_keys, unique_slices);
        } else {
            unique_statuses.reserve(unique_keys.size());
            for (size_t begin = 0; begin < unique_keys.size(); begin += limit) {
                const size_t end = std::min(begin + limit, unique_keys.size());
                auto batch = read_batch(
                    {unique_keys.begin() + begin, unique_keys.begin() + end},
                    {unique_slices.begin() + begin,
                     unique_slices.begin() + end});
                unique_statuses.insert(unique_statuses.end(), batch.begin(),
                                       batch.end());
            }
            VLOG(1) << "External pool read keys=" << unique_keys.size()
                    << " batch_limit=" << limit << " get_batch_rpcs="
                    << (unique_keys.size() + limit - 1) / limit;
        }
        for (size_t i = 0; i < keys.size(); ++i) {
            if (position_to_unique[i] == SIZE_MAX) {
                results[i] = immediate[i];
            } else {
                results[i] = unique_statuses[position_to_unique[i]];
            }
        }
        if (metric) {
            metric->latency_us.observe({"fbs_get_logical"},
                                       elapsed_us_since(read_start));
            metric->batch_keys.observe({"fbs_get_logical"}, unique_keys.size());
        }
        return results;
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        results[i] = immediate[i];
    }
    return results;
}

void Client::RecordExternalPoolReadMerge(
    const ExternalPoolLayerMeta& master, const ExternalPoolLayerMeta& external,
    const ExternalPoolReadDecision& decision) {
    external_pool_merge_keys_.fetch_add(1, std::memory_order_relaxed);
    if (master.IsError()) {
        external_pool_master_errors_.fetch_add(1, std::memory_order_relaxed);
    }
    if (external.IsError()) {
        external_pool_external_errors_.fetch_add(1, std::memory_order_relaxed);
    }
    if (master.IsHit() && external.IsHit()) {
        external_pool_both_hit_.fetch_add(1, std::memory_order_relaxed);
    }
    switch (decision.source) {
        case ExternalPoolReadSource::kDram:
            external_pool_dram_selected_.fetch_add(1,
                                                   std::memory_order_relaxed);
            break;
        case ExternalPoolReadSource::kExternal:
            external_pool_external_selected_.fetch_add(
                1, std::memory_order_relaxed);
            break;
        case ExternalPoolReadSource::kNone:
            if (decision.error == ErrorCode::OBJECT_NOT_FOUND) {
                external_pool_not_found_.fetch_add(1,
                                                   std::memory_order_relaxed);
            } else {
                external_pool_none_error_.fetch_add(1,
                                                    std::memory_order_relaxed);
            }
            break;
    }
}

void Client::RecordExternalPoolMetaTiming(
    const ExternalPoolMetaQueryTiming& timing) {
    if (timing.overlapped) {
        external_pool_parallel_overlaps_.fetch_add(1,
                                                   std::memory_order_relaxed);
    }
}

void Client::ObserveExternalPoolDataPhase(
    const ExternalPoolMetaQueryTiming& timing, bool has_dram,
    bool has_external) {
    if (timing.overlapped && has_dram && has_external) {
        external_pool_data_phase_overlaps_.fetch_add(1,
                                                     std::memory_order_relaxed);
    }
    if (auto* metric = GetExternalPoolMetric()) {
        if (has_dram) {
            metric->latency_us.observe({"read_dram_lane"}, timing.master_us);
        }
        if (has_external) {
            metric->latency_us.observe({"read_fbs_lane"}, timing.external_us);
        }
        if (has_dram || has_external) {
            metric->latency_us.observe({"read_initial_phase"},
                                       timing.meta_phase_us);
        }
    }
}

ExternalPoolReadMergeStats Client::GetExternalPoolReadMergeStatsForTesting()
    const {
    ExternalPoolReadMergeStats stats;
    stats.meta_phase_merges =
        external_pool_merge_keys_.load(std::memory_order_relaxed);
    stats.dram_selected =
        external_pool_dram_selected_.load(std::memory_order_relaxed);
    stats.external_selected =
        external_pool_external_selected_.load(std::memory_order_relaxed);
    stats.both_hit = external_pool_both_hit_.load(std::memory_order_relaxed);
    stats.master_errors =
        external_pool_master_errors_.load(std::memory_order_relaxed);
    stats.external_errors =
        external_pool_external_errors_.load(std::memory_order_relaxed);
    stats.not_found = external_pool_not_found_.load(std::memory_order_relaxed);
    stats.none_error =
        external_pool_none_error_.load(std::memory_order_relaxed);
    stats.parallel_overlaps =
        external_pool_parallel_overlaps_.load(std::memory_order_relaxed);
    stats.query_batches =
        external_pool_query_batches_.load(std::memory_order_relaxed);
    stats.master_meta_batch_rpcs =
        external_pool_master_meta_batch_rpcs_.load(std::memory_order_relaxed);
    stats.external_exists_batch_rpcs =
        external_pool_exists_batch_rpcs_.load(std::memory_order_relaxed);
    stats.external_get_batch_rpcs =
        external_pool_get_batch_rpcs_.load(std::memory_order_relaxed);
    stats.data_phase_overlaps =
        external_pool_data_phase_overlaps_.load(std::memory_order_relaxed);
    return stats;
}

}  // namespace mooncake
