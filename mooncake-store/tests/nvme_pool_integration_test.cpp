// End-to-end test for the Mooncake <-> external NVMe pool integration.
//
// The test loads a real plugin shared library (built separately with Bazel
// from the NVMe pool repository) through MOONCAKE_NVME_POOL_LIB, runs an
// in-process master with MOONCAKE_EXTERNAL_POOL_ENABLED=1 and verifies:
//   1. Every object is written back to the external pool at its PutEnd
//      (eager writeback through the heartbeat) while its DRAM replica stays;
//      once eviction drops the last DRAM replica the master erases its
//      metadata (the pool owns the object metadata).
//   2. IsExist/BatchIsExist merge both layers in parallel (per-key hit).
//   3. Get/BatchGet fall back to the external pool when the DRAM layer misses.
//   4. When both layers hold a key, a DRAM read is preferred.
//   5. Without a plugin the client degrades gracefully; a bad plugin path
//      fails client creation with an explicit error.

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "allocator.h"
#include "client_service.h"
#include "external_pool_backend.h"
#include "common/client_buffer_allocation.h"
#include "embedded_master.h"
#include "master_config.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "real_client.h"
#include "test_server_helpers.h"
#include "types.h"

namespace mooncake {
namespace testing {
namespace {

std::string MakePayload(size_t size, uint8_t seed) {
    std::string payload(size, '\0');
    for (size_t i = 0; i < size; ++i) {
        payload[i] = static_cast<char>((seed + i * 31u) & 0xFFu);
    }
    return payload;
}

struct EnvValue {
    bool present = false;
    std::string value;
};

EnvValue SaveEnv(const char* name) {
    EnvValue saved;
    if (const char* value = std::getenv(name)) {
        saved.present = true;
        saved.value = value;
    }
    return saved;
}

void RestoreEnv(const char* name, const EnvValue& saved) {
    if (saved.present) {
        setenv(name, saved.value.c_str(), 1);
    } else {
        unsetenv(name);
    }
}

struct ClientRuntime {
    std::shared_ptr<Client> client;
    std::unique_ptr<SimpleAllocator> allocator;
    void* segment_ptr = nullptr;
    size_t segment_size = 0;
    std::string hostname;
};

// Creates a TCP client with a registered local IO buffer and, when
// segment_size > 0, one mounted DRAM segment that Put can allocate from.
ClientRuntime CreateRuntime(const std::string& hostname,
                            const std::string& master_address,
                            size_t segment_size) {
    ClientRuntime runtime;
    runtime.hostname = hostname;
    auto created = Client::Create(hostname, "P2PHANDSHAKE", "tcp", std::nullopt,
                                  master_address);
    if (!created.has_value()) {
        ADD_FAILURE() << "Client::Create failed for " << hostname;
        return runtime;
    }
    runtime.client = *created;
    constexpr size_t kIoAllocatorSize = 64 * 1024 * 1024;
    runtime.allocator = std::make_unique<SimpleAllocator>(kIoAllocatorSize);
    auto registered = runtime.client->RegisterLocalMemory(
        runtime.allocator->getBase(), kIoAllocatorSize, "cpu:0", false, false);
    if (!registered.has_value()) {
        ADD_FAILURE() << "RegisterLocalMemory failed: "
                      << toString(registered.error());
    }
    if (segment_size > 0) {
        runtime.segment_size = segment_size;
        runtime.segment_ptr = allocate_buffer_allocator_memory(segment_size);
        if (runtime.segment_ptr == nullptr) {
            ADD_FAILURE() << "Failed to allocate " << segment_size
                          << " byte segment";
            return runtime;
        }
        auto mounted = runtime.client->MountSegment(
            runtime.segment_ptr, runtime.segment_size, "tcp");
        if (!mounted.has_value()) {
            ADD_FAILURE() << "MountSegment failed: "
                          << toString(mounted.error());
            free_memory("", runtime.segment_ptr);
            runtime.segment_ptr = nullptr;
            runtime.segment_size = 0;
        }
    }
    return runtime;
}

void CleanupRuntime(ClientRuntime& runtime) {
    if (runtime.client && runtime.segment_ptr) {
        auto unmounted = runtime.client->UnmountSegment(runtime.segment_ptr,
                                                        runtime.segment_size);
        EXPECT_TRUE(unmounted.has_value())
            << "UnmountSegment failed: " << toString(unmounted.error());
    }
    runtime.client.reset();
    runtime.allocator.reset();
    if (runtime.segment_ptr) {
        free_memory("", runtime.segment_ptr);
        runtime.segment_ptr = nullptr;
    }
    runtime.segment_size = 0;
}

bool PutWithRetry(ClientRuntime& runtime, const std::string& key,
                  const std::string& payload, const ReplicateConfig& config,
                  int attempts = 600) {
    if (!runtime.client || !runtime.allocator) {
        return false;
    }
    void* buffer = runtime.allocator->allocate(payload.size());
    if (buffer == nullptr) {
        return false;
    }
    std::memcpy(buffer, payload.data(), payload.size());
    std::vector<Slice> slices{{buffer, payload.size()}};
    bool stored = false;
    for (int i = 0; i < attempts; ++i) {
        auto result = runtime.client->Put(key, slices, config);
        if (result.has_value()) {
            stored = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    runtime.allocator->deallocate(buffer, payload.size());
    return stored;
}

std::string ReadKey(ClientRuntime& runtime, const std::string& key,
                    size_t size) {
    std::string out(size, '\0');
    if (!runtime.client || !runtime.allocator) {
        ADD_FAILURE() << "ReadKey called with uninitialized runtime";
        return out;
    }
    void* buffer = runtime.allocator->allocate(size);
    if (buffer == nullptr) {
        ADD_FAILURE() << "Failed to allocate read buffer for key=" << key;
        return out;
    }
    std::vector<Slice> slices{{buffer, size}};
    auto result = runtime.client->Get(key, slices);
    if (result.has_value()) {
        std::memcpy(out.data(), buffer, size);
    } else {
        ADD_FAILURE() << "Get failed for key=" << key
                      << ", error=" << toString(result.error());
    }
    runtime.allocator->deallocate(buffer, size);
    return out;
}

class ExternalPoolIntegrationTest : public ::testing::Test {
   protected:
    void SetUp() override {
        const char* lib = std::getenv("MOONCAKE_NVME_POOL_LIB");
        if (lib == nullptr || *lib == '\0') {
            GTEST_SKIP() << "MOONCAKE_NVME_POOL_LIB is not set; skipping "
                            "real NVMe pool plugin integration test";
        }
        saved_enabled_ = SaveEnv("MOONCAKE_EXTERNAL_POOL_ENABLED");
        env_saved_ = true;
        setenv("MOONCAKE_EXTERNAL_POOL_ENABLED", "1", 1);
        // Short leases: Query/IsExist extend a read lease, so keep it small
        // enough that background eviction can run between status polls.
        InProcMasterConfig config = InProcMasterConfigBuilder()
                                        .set_eviction_high_watermark_ratio(0.4)
                                        .set_default_kv_lease_ttl(50)
                                        .build();
        ASSERT_TRUE(master_.Start(config));
        started_ = true;
        // Buffer allocator rejects segments below 16 MiB.
        writer_ = CreateRuntime("127.0.0.1:19111", master_.master_address(),
                                16 * 1024 * 1024);
        reader_ = CreateRuntime("127.0.0.1:19112", master_.master_address(), 0);
    }

    void TearDown() override {
        CleanupRuntime(writer_);
        CleanupRuntime(reader_);
        if (started_) {
            master_.Stop();
            started_ = false;
        }
        if (env_saved_) {
            RestoreEnv("MOONCAKE_EXTERNAL_POOL_ENABLED", saved_enabled_);
            env_saved_ = false;
        }
    }

    InProcMaster master_;
    ClientRuntime writer_;
    ClientRuntime reader_;
    EnvValue saved_enabled_;
    bool started_ = false;
    bool env_saved_ = false;
};

TEST_F(ExternalPoolIntegrationTest, WritebackEvictionAndReadMerge) {
    ASSERT_NE(writer_.client, nullptr);
    ASSERT_NE(reader_.client, nullptr);
    ASSERT_NE(writer_.segment_ptr, nullptr);
    ASSERT_TRUE(writer_.client->HasExternalPoolBackend());
    ASSERT_TRUE(reader_.client->HasExternalPoolBackend());

    ReplicateConfig config;
    config.replica_num = 1;

    constexpr size_t kObjectSize = 1024 * 1024;
    constexpr int kObjectCount = 12;
    std::unordered_map<std::string, std::string> payloads;
    for (int i = 0; i < kObjectCount; ++i) {
        const std::string key = "external-pool-key-" + std::to_string(i);
        payloads[key] = MakePayload(kObjectSize, static_cast<uint8_t>(i + 1));
        ASSERT_TRUE(PutWithRetry(writer_, key, payloads[key], config))
            << "put failed for key=" << key;
    }

    // Wait until the background eviction thread has dropped at least one key
    // from DRAM. The key was already written back to the external pool at
    // its PutEnd; eviction of a landed object needs no second writeback, and
    // the master erases its metadata.
    std::string evicted_key;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(40);
    while (std::chrono::steady_clock::now() < deadline) {
        for (const auto& entry : payloads) {
            const std::string& key = entry.first;
            auto query = reader_.client->Query(key);
            if (!query.has_value() &&
                query.error() == ErrorCode::OBJECT_NOT_FOUND) {
                auto exists = reader_.client->IsExist(key);
                if (exists.has_value() && *exists) {
                    evicted_key = key;
                    break;
                }
            }
        }
        if (!evicted_key.empty()) {
            break;
        }
        // Sleep past the 50 ms read lease so eviction is not starved by the
        // status poll itself.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }
    ASSERT_FALSE(evicted_key.empty())
        << "no key was evicted to the external pool within the timeout";

    // IsExist and BatchIsExist merge DRAM and external pool hits.
    std::vector<std::string> keys;
    keys.reserve(payloads.size());
    for (const auto& entry : payloads) {
        keys.push_back(entry.first);
    }
    std::sort(keys.begin(), keys.end());
    auto batch_exists = reader_.client->BatchIsExist(keys);
    ASSERT_EQ(batch_exists.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(batch_exists[i].has_value()) << keys[i];
        EXPECT_TRUE(*batch_exists[i]) << keys[i];
        auto exists = reader_.client->IsExist(keys[i]);
        ASSERT_TRUE(exists.has_value()) << keys[i];
        EXPECT_TRUE(*exists) << keys[i];
    }

    // Get on an evicted key falls back to the external pool and returns the
    // original bytes.
    const std::string from_pool = ReadKey(reader_, evicted_key, kObjectSize);
    EXPECT_EQ(from_pool, payloads[evicted_key]);

    // BatchGet across a mixed set (DRAM-resident + external-only keys).
    std::unordered_map<std::string, std::vector<Slice>> slices_map;
    std::unordered_map<std::string, void*> buffers;
    for (const auto& key : keys) {
        void* buffer = reader_.allocator->allocate(kObjectSize);
        ASSERT_NE(buffer, nullptr) << key;
        std::memset(buffer, 0, kObjectSize);
        buffers[key] = buffer;
        slices_map[key] = {{buffer, kObjectSize}};
    }
    auto batch_get = reader_.client->BatchGet(keys, slices_map);
    ASSERT_EQ(batch_get.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const std::string error_text = batch_get[i].has_value()
                                           ? std::string()
                                           : toString(batch_get[i].error());
        EXPECT_TRUE(batch_get[i].has_value())
            << keys[i] << " error=" << error_text;
        if (batch_get[i].has_value()) {
            EXPECT_EQ(std::memcmp(buffers[keys[i]], payloads[keys[i]].data(),
                                  kObjectSize),
                      0)
                << keys[i];
        }
    }
    for (const auto& key : keys) {
        reader_.allocator->deallocate(buffers[key], kObjectSize);
    }

    // DRAM preferred when both layers hold the key: rewrite an evicted key
    // with new content, then read it back; the new DRAM replica must win
    // over the stale external pool value.
    const std::string updated = MakePayload(kObjectSize, 0x5A);
    ASSERT_TRUE(PutWithRetry(writer_, evicted_key, updated, config));
    const std::string after_rewrite =
        ReadKey(reader_, evicted_key, kObjectSize);
    EXPECT_EQ(after_rewrite, updated);

    // Fill the DRAM segment without reading the rewritten key in between, so
    // it ages past its read lease and behind the fillers only until the
    // older objects are gone; then it is the eviction victim. Its eager
    // writeback must have replaced the old external pool value.
    constexpr int kFillersPerRound = 6;
    const auto rewrite_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(40);
    bool rewritten_evicted = false;
    bool dram_evicted = false;
    int filler = 0;
    while (std::chrono::steady_clock::now() < rewrite_deadline &&
           !rewritten_evicted) {
        // Allow background eviction to process the previous round.
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        for (int i = 0; i < kFillersPerRound; ++i) {
            const std::string filler_key =
                "external-pool-filler-" + std::to_string(filler++);
            const std::string filler_payload =
                MakePayload(kObjectSize, static_cast<uint8_t>(filler));
            (void)PutWithRetry(writer_, filler_key, filler_payload, config,
                               /*attempts=*/40);
        }
        // Query renews the lease on the very key we want to evict. Probe
        // the master without granting a lease or consulting the plugin.
        auto resident = reader_.client->ProbeKey(evicted_key);
        ASSERT_TRUE(resident.has_value()) << toString(resident.error());
        if (!*resident) {
            dram_evicted = true;
            auto exists = reader_.client->IsExist(evicted_key);
            if (exists.has_value() && *exists) {
                const std::string reread =
                    ReadKey(reader_, evicted_key, kObjectSize);
                if (reread == updated) {
                    rewritten_evicted = true;
                }
            }
        }
    }
    ASSERT_TRUE(dram_evicted) << "rewritten key remained in DRAM";
    EXPECT_TRUE(rewritten_evicted)
        << "external read did not return the updated payload after eviction";
}

TEST(ExternalPoolFallbackTest, GracefulWithoutPluginAndExplicitError) {
    const EnvValue saved_lib = SaveEnv("MOONCAKE_NVME_POOL_LIB");
    const EnvValue saved_params = SaveEnv("MOONCAKE_NVME_POOL_PARAMS");
    unsetenv("MOONCAKE_NVME_POOL_LIB");
    unsetenv("MOONCAKE_NVME_POOL_PARAMS");

    InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));

    // Normal DRAM path still works without the plugin.
    ClientRuntime runtime = CreateRuntime(
        "127.0.0.1:19121", master.master_address(), 16 * 1024 * 1024);
    ASSERT_NE(runtime.client, nullptr);
    ASSERT_NE(runtime.segment_ptr, nullptr);
    ASSERT_FALSE(runtime.client->HasExternalPoolBackend());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string payload = MakePayload(4096, 7);
    ASSERT_TRUE(PutWithRetry(runtime, "no-plugin-key", payload, config));
    EXPECT_EQ(ReadKey(runtime, "no-plugin-key", payload.size()), payload);
    auto exists = runtime.client->IsExist("no-plugin-key");
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(*exists);
    CleanupRuntime(runtime);

    // A configured-but-missing plugin fails client creation explicitly.
    setenv("MOONCAKE_NVME_POOL_LIB", "/nonexistent/libmooncake_nvme_pool.so",
           1);
    auto failed = Client::Create("127.0.0.1:19122", "P2PHANDSHAKE", "tcp",
                                 std::nullopt, master.master_address());
    EXPECT_FALSE(failed.has_value());
    master.Stop();

    RestoreEnv("MOONCAKE_NVME_POOL_LIB", saved_lib);
    RestoreEnv("MOONCAKE_NVME_POOL_PARAMS", saved_params);
}

// ---------------------------------------------------------------------------
// Read-path merge tests with an injected fake external pool backend.
// These cover the parallel two-layer metadata merge for Get/BatchGet without
// needing the real plugin (the E2E plugin test stays in the fixtures above).
// ---------------------------------------------------------------------------

ExternalPoolReadMergeStats SubtractStats(
    const ExternalPoolReadMergeStats& after,
    const ExternalPoolReadMergeStats& before) {
    ExternalPoolReadMergeStats diff;
    diff.meta_phase_merges = after.meta_phase_merges - before.meta_phase_merges;
    diff.dram_selected = after.dram_selected - before.dram_selected;
    diff.external_selected = after.external_selected - before.external_selected;
    diff.both_hit = after.both_hit - before.both_hit;
    diff.master_errors = after.master_errors - before.master_errors;
    diff.external_errors = after.external_errors - before.external_errors;
    diff.not_found = after.not_found - before.not_found;
    diff.none_error = after.none_error - before.none_error;
    diff.parallel_overlaps = after.parallel_overlaps - before.parallel_overlaps;
    diff.query_batches = after.query_batches - before.query_batches;
    diff.master_meta_batch_rpcs =
        after.master_meta_batch_rpcs - before.master_meta_batch_rpcs;
    diff.external_exists_batch_rpcs =
        after.external_exists_batch_rpcs - before.external_exists_batch_rpcs;
    diff.external_get_batch_rpcs =
        after.external_get_batch_rpcs - before.external_get_batch_rpcs;
    diff.data_phase_overlaps =
        after.data_phase_overlaps - before.data_phase_overlaps;
    return diff;
}

tl::expected<std::string, ErrorCode> TryReadKey(ClientRuntime& runtime,
                                                const std::string& key,
                                                size_t size) {
    if (!runtime.client || !runtime.allocator) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    void* buffer = runtime.allocator->allocate(size);
    if (buffer == nullptr) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    std::memset(buffer, 0, size);
    std::vector<Slice> slices{{buffer, size}};
    auto result = runtime.client->Get(key, slices);
    if (!result) {
        runtime.allocator->deallocate(buffer, size);
        return tl::unexpected(result.error());
    }
    std::string out(static_cast<const char*>(buffer), size);
    runtime.allocator->deallocate(buffer, size);
    return out;
}

tl::expected<std::string, ErrorCode> TryReadKeyWithQueryResult(
    ClientRuntime& runtime, const std::string& key, const QueryResult& qr,
    size_t size) {
    if (!runtime.client || !runtime.allocator) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    void* buffer = runtime.allocator->allocate(size);
    if (buffer == nullptr) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    std::memset(buffer, 0, size);
    std::vector<Slice> slices{{buffer, size}};
    auto result = runtime.client->Get(key, qr, slices);
    if (!result) {
        runtime.allocator->deallocate(buffer, size);
        return tl::unexpected(result.error());
    }
    std::string out(static_cast<const char*>(buffer), size);
    runtime.allocator->deallocate(buffer, size);
    return out;
}

class FakeExternalPoolBackend : public ExternalPoolBackend {
   public:
    const std::string& name() const override { return name_; }

    // Batch metadata query: one call for the whole read; duplicate keys are
    // already collapsed by the client. A per-key injected error fails the
    // whole batch, which is how the plugin batch status behaves.
    ExternalPoolStatus ExistsBatch(const std::string& tenant_id,
                                   const std::vector<std::string>& keys,
                                   std::vector<int32_t>* exists) override {
        (void)tenant_id;
        int delay_ms = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++exists_batch_calls_;
            max_exists_batch_size_ =
                std::max(max_exists_batch_size_, keys.size());
            for (const auto& key : keys) {
                ++exists_calls_[key];
                auto it = exists_delay_ms_.find(key);
                if (it != exists_delay_ms_.end() && it->second > delay_ms) {
                    delay_ms = it->second;
                }
            }
        }
        if (exists_gate_.valid()) exists_gate_.wait();
        if (delay_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
        }
        exists->assign(keys.size(), 0);
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& key : keys) {
            auto err_it = exists_errors_.find(key);
            if (err_it != exists_errors_.end()) {
                return ExternalPoolStatus::Error(err_it->second,
                                                 "injected exists error");
            }
        }
        for (size_t i = 0; i < keys.size(); ++i) {
            (*exists)[i] = objects_.find(keys[i]) != objects_.end() ? 1 : 0;
        }
        return ExternalPoolStatus::Ok();
    }

    ExternalPoolStatus Put(const std::string& tenant_id, const std::string& key,
                           const std::vector<Slice>& slices) override {
        (void)tenant_id;
        std::string data;
        for (const auto& slice : slices) {
            if (slice.ptr != nullptr && slice.size > 0) {
                data.append(static_cast<const char*>(slice.ptr), slice.size);
            }
        }
        std::lock_guard<std::mutex> lock(mutex_);
        ++put_calls_;
        objects_[key] = std::move(data);
        return ExternalPoolStatus::Ok();
    }

    // Batch data read: one call for all keys that resolved to the external
    // pool; per-item results carry success / not-found / injected errors.
    ExternalPoolStatus GetBatch(
        const std::string& tenant_id, const std::vector<std::string>& keys,
        const std::vector<std::vector<Slice>>& slices,
        std::vector<ExternalPoolGetResult>* results) override {
        (void)tenant_id;
        results->assign(keys.size(), ExternalPoolGetResult{});
        int delay_ms = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++get_batch_calls_;
            for (const auto& key : keys) {
                ++get_calls_[key];
                auto delay_it = get_delay_ms_.find(key);
                if (delay_it != get_delay_ms_.end() &&
                    delay_it->second > delay_ms) {
                    delay_ms = delay_it->second;
                }
            }
        }
        if (delay_ms > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
        }
        for (size_t i = 0; i < keys.size(); ++i) {
            const std::string& key = keys[i];
            if (i >= slices.size()) {
                (*results)[i].code = ErrorCode::INVALID_PARAMS;
                continue;
            }
            std::string data;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                auto err_it = get_errors_.find(key);
                if (err_it != get_errors_.end()) {
                    (*results)[i].code = err_it->second;
                    continue;
                }
                auto it = objects_.find(key);
                if (it == objects_.end()) {
                    (*results)[i].code = ErrorCode::OBJECT_NOT_FOUND;
                    continue;
                }
                data = it->second;
            }
            size_t capacity = 0;
            for (const auto& slice : slices[i]) {
                capacity += slice.size;
            }
            if (capacity != data.size()) {
                (*results)[i].code = ErrorCode::OBJECT_NOT_FOUND;
                continue;
            }
            size_t offset = 0;
            for (const auto& slice : slices[i]) {
                if (slice.size > 0 && slice.ptr != nullptr) {
                    std::memcpy(slice.ptr, data.data() + offset, slice.size);
                }
                offset += slice.size;
            }
            (*results)[i].code = ErrorCode::OK;
        }
        return ExternalPoolStatus::Ok();
    }

    void PutObject(const std::string& key, const std::string& data) {
        std::lock_guard<std::mutex> lock(mutex_);
        objects_[key] = data;
    }
    void SetExistsGate(std::shared_future<void> gate) {
        exists_gate_ = std::move(gate);
    }

    size_t MaxExistsBatchSize() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return max_exists_batch_size_;
    }

    void SetExistsError(const std::string& key, ErrorCode code) {
        std::lock_guard<std::mutex> lock(mutex_);
        exists_errors_[key] = code;
    }
    void SetGetError(const std::string& key, ErrorCode code) {
        std::lock_guard<std::mutex> lock(mutex_);
        get_errors_[key] = code;
    }
    void SetExistsDelayMs(const std::string& key, int ms) {
        std::lock_guard<std::mutex> lock(mutex_);
        exists_delay_ms_[key] = ms;
    }
    void SetGetDelayMs(const std::string& key, int ms) {
        std::lock_guard<std::mutex> lock(mutex_);
        get_delay_ms_[key] = ms;
    }
    uint64_t ExistsBatchCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return exists_batch_calls_;
    }
    uint64_t GetBatchCalls() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return get_batch_calls_;
    }
    uint64_t ExistsCalls(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = exists_calls_.find(key);
        return it == exists_calls_.end() ? 0 : it->second;
    }
    uint64_t GetCalls(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = get_calls_.find(key);
        return it == get_calls_.end() ? 0 : it->second;
    }

   private:
    const std::string name_ = "fake-external-pool";
    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::string> objects_;
    std::unordered_map<std::string, ErrorCode> exists_errors_;
    std::unordered_map<std::string, ErrorCode> get_errors_;
    std::unordered_map<std::string, int> exists_delay_ms_;
    std::unordered_map<std::string, int> get_delay_ms_;
    std::unordered_map<std::string, uint64_t> exists_calls_;
    std::unordered_map<std::string, uint64_t> get_calls_;
    uint64_t exists_batch_calls_ = 0;
    size_t max_exists_batch_size_ = 0;
    std::shared_future<void> exists_gate_;
    uint64_t get_batch_calls_ = 0;
    uint64_t put_calls_ = 0;
};

class ExternalPoolReadMergeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_lib_ = SaveEnv("MOONCAKE_NVME_POOL_LIB");
        saved_params_ = SaveEnv("MOONCAKE_NVME_POOL_PARAMS");
        saved_enabled_ = SaveEnv("MOONCAKE_EXTERNAL_POOL_ENABLED");
        unsetenv("MOONCAKE_NVME_POOL_LIB");
        unsetenv("MOONCAKE_NVME_POOL_PARAMS");
        unsetenv("MOONCAKE_EXTERNAL_POOL_ENABLED");
        env_saved_ = true;
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        started_ = true;
        fake_ = std::make_shared<FakeExternalPoolBackend>();
        const char* metric_env = "MOONCAKE_EXTERNAL_POOL_METRICS";
        const auto saved_metric = SaveEnv(metric_env);
        setenv(metric_env, "1", 1);
        runtime_ = CreateRuntime("127.0.0.1:19131", master_.master_address(),
                                 16 * 1024 * 1024);
        RestoreEnv(metric_env, saved_metric);
        ASSERT_NE(runtime_.client, nullptr);
        ASSERT_NE(runtime_.segment_ptr, nullptr);
        ASSERT_FALSE(runtime_.client->HasExternalPoolBackend());
        runtime_.client->SetExternalPoolBackend(fake_);
        ASSERT_TRUE(runtime_.client->HasExternalPoolBackend());
    }

    void TearDown() override {
        if (runtime_.client) {
            CleanupRuntime(runtime_);
        }
        if (started_) {
            master_.Stop();
            started_ = false;
        }
        if (env_saved_) {
            RestoreEnv("MOONCAKE_NVME_POOL_LIB", saved_lib_);
            RestoreEnv("MOONCAKE_NVME_POOL_PARAMS", saved_params_);
            RestoreEnv("MOONCAKE_EXTERNAL_POOL_ENABLED", saved_enabled_);
            env_saved_ = false;
        }
    }

    InProcMaster master_;
    ClientRuntime runtime_;
    std::shared_ptr<FakeExternalPoolBackend> fake_;
    EnvValue saved_lib_;
    EnvValue saved_params_;
    EnvValue saved_enabled_;
    bool started_ = false;
    bool env_saved_ = false;
};

class ExternalPoolDramFastPathTest : public ExternalPoolReadMergeTest {
   protected:
    void SetUp() override {
        const char* name = "MOONCAKE_EXTERNAL_POOL_DRAM_FAST_PATH";
        auto saved = SaveEnv(name);
        setenv(name, "1", 1);
        ExternalPoolReadMergeTest::SetUp();
        RestoreEnv(name, saved);
    }
};

class ExternalPoolSplitExistsTest : public ExternalPoolDramFastPathTest {
   protected:
    void SetUp() override {
        const char* name = "MOONCAKE_EXTERNAL_POOL_SPLIT_EXISTS_BATCH";
        auto saved = SaveEnv(name);
        setenv(name, "1", 1);
        ExternalPoolDramFastPathTest::SetUp();
        RestoreEnv(name, saved);
    }
};

class ExternalPoolMetaMissOnlyTest : public ExternalPoolReadMergeTest {
   protected:
    void SetUp() override {
        const char* name = "MOONCAKE_EXTERNAL_POOL_META_MISS_ONLY";
        const auto saved = SaveEnv(name);
        setenv(name, "1", 1);
        ExternalPoolReadMergeTest::SetUp();
        RestoreEnv(name, saved);
    }
};

TEST_F(ExternalPoolMetaMissOnlyTest, QueriesOnlyUnresolvedKeys) {
    constexpr size_t kSize = 4096;
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(
        PutWithRetry(runtime_, "dram-a", MakePayload(kSize, 1), config));
    ASSERT_TRUE(
        PutWithRetry(runtime_, "dram-b", MakePayload(kSize, 2), config));
    const auto fbs_payload = MakePayload(kSize, 3);
    fake_->PutObject("dram-b", fbs_payload);
    fake_->PutObject("fbs", MakePayload(kSize, 4));
    const std::vector<std::string> hit{"dram-a", "dram-b"};
    const auto exists = runtime_.client->BatchIsExist(hit);
    ASSERT_EQ(exists.size(), hit.size());
    EXPECT_TRUE(exists[0].value_or(false));
    EXPECT_TRUE(exists[1].value_or(false));
    const auto all_hit = runtime_.client->BatchQueryMerged(hit);
    ASSERT_EQ(all_hit.size(), hit.size());
    EXPECT_EQ(all_hit[1].external.state, ExternalPoolMetaState::kUnchecked);
    EXPECT_EQ(fake_->ExistsBatchCalls(), 0u);

    const std::vector<std::string> keys{"fbs", "dram-a", "missing", "dram-b",
                                        "fbs"};
    const auto mixed_exists = runtime_.client->BatchIsExist(keys);
    ASSERT_EQ(mixed_exists.size(), keys.size());
    for (size_t i : {0, 1, 3, 4}) EXPECT_TRUE(mixed_exists[i].value_or(false));
    ASSERT_TRUE(mixed_exists[2]);
    EXPECT_FALSE(*mixed_exists[2]);
    const auto mixed = runtime_.client->BatchQueryMerged(keys);
    ASSERT_EQ(mixed.size(), keys.size());
    EXPECT_EQ(mixed[0].decision.source, ExternalPoolReadSource::kExternal);
    EXPECT_EQ(mixed[1].decision.source, ExternalPoolReadSource::kDram);
    EXPECT_EQ(mixed[2].decision.error, ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(mixed[3].external.state, ExternalPoolMetaState::kUnchecked);
    EXPECT_EQ(mixed[4].decision.source, ExternalPoolReadSource::kExternal);
    EXPECT_EQ(fake_->ExistsBatchCalls(), 2u);
    EXPECT_EQ(fake_->ExistsCalls("fbs"), 2u);
    EXPECT_EQ(fake_->ExistsCalls("missing"), 2u);
    EXPECT_EQ(fake_->ExistsCalls("dram-a"), 0u);
    EXPECT_EQ(fake_->ExistsCalls("dram-b"), 0u);

    // A usable replica can disappear after metadata resolution, including in
    // the pre-queried API. The unchecked key falls back to FBS data directly.
    std::vector<QueryResult> stale;
    stale.emplace_back(
        std::vector<Replica::Descriptor>{},
        std::chrono::steady_clock::now() + std::chrono::minutes(1));
    std::string buffer(kSize, '\0');
    std::unordered_map<std::string, std::vector<Slice>> slices{
        {"dram-b", {{buffer.data(), buffer.size()}}}};
    const auto read = runtime_.client->BatchGet({"dram-b"}, stale, slices);
    ASSERT_EQ(read.size(), 1u);
    ASSERT_TRUE(read[0].has_value()) << toString(read[0].error());
    EXPECT_EQ(buffer, fbs_payload);
    EXPECT_EQ(fake_->ExistsBatchCalls(), 2u);
    EXPECT_EQ(fake_->GetCalls("dram-b"), 1u);

    const auto metrics = runtime_.client->SerializeMetrics();
    ASSERT_TRUE(metrics);
    EXPECT_NE(metrics->find("event=\"fbs_meta_filtered_keys\"} 9\n"),
              std::string::npos);
}

TEST_F(ExternalPoolSplitExistsTest, CapsAndRunsTwoSubbatchesInParallel) {
    std::vector<std::string> keys;
    for (size_t i = 0; i < 2049; ++i) {
        keys.push_back("split-" + std::to_string(i));
    }
    fake_->PutObject(keys[0], "first hit");
    fake_->PutObject(keys.back(), "last hit");
    fake_->SetExistsError(keys[1024], ErrorCode::RPC_TIMEOUT);
    keys.push_back(keys.front());
    keys.push_back(keys[1024]);

    std::promise<void> fbs_ready;
    fake_->SetExistsGate(fbs_ready.get_future().share());
    auto exists = std::async(std::launch::async, [&] {
        return runtime_.client->BatchIsExist(keys);
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    while (fake_->ExistsBatchCalls() < 2 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    // Both initial sub-batches must be inside the plugin at the same time.
    EXPECT_EQ(fake_->ExistsBatchCalls(), 2u);
    fbs_ready.set_value();

    const auto result = exists.get();
    ASSERT_EQ(result.size(), keys.size());
    EXPECT_EQ(fake_->ExistsBatchCalls(), 3u);
    EXPECT_EQ(fake_->MaxExistsBatchSize(), 1024u);
    EXPECT_EQ(fake_->ExistsCalls(keys.front()), 1u);
    EXPECT_EQ(fake_->ExistsCalls(keys[1024]), 1u);
    EXPECT_TRUE(result[0].value_or(false));
    ASSERT_TRUE(result[1].has_value());
    EXPECT_FALSE(*result[1]);
    ASSERT_FALSE(result[1024].has_value());
    EXPECT_EQ(result[1024].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_TRUE(result[2048].value_or(false));
    EXPECT_TRUE(result[2049].value_or(false));
    ASSERT_FALSE(result[2050].has_value());
    EXPECT_EQ(result[2050].error(), ErrorCode::RPC_TIMEOUT);
}

TEST_F(ExternalPoolDramFastPathTest, AllHitsReturnWhileFbsIsBlocked) {
    constexpr size_t kSize = 4096;
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(
        PutWithRetry(runtime_, "fast-dram", MakePayload(kSize, 1), config));
    ASSERT_TRUE(
        PutWithRetry(runtime_, "fast-both", MakePayload(kSize, 2), config));
    const auto external_payload = MakePayload(kSize, 3);
    fake_->PutObject("fast-both", external_payload);
    fake_->PutObject("fast-external", MakePayload(kSize, 4));
    const std::vector<std::string> hits{"fast-dram", "fast-both"};
    const std::vector<std::string> mixed{"fast-dram", "fast-external",
                                         "fast-missing"};

    std::promise<void> fbs_ready;
    fake_->SetExistsGate(fbs_ready.get_future().share());
    auto query = std::async(std::launch::async, [&] {
        return runtime_.client->BatchQueryMerged(hits);
    });
    auto exists = std::async(std::launch::async, [&] {
        return runtime_.client->BatchIsExist(hits);
    });
    EXPECT_EQ(query.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    EXPECT_EQ(exists.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    auto needs_fbs = std::async(std::launch::async, [&] {
        return runtime_.client->BatchIsExist(mixed);
    });
    EXPECT_EQ(needs_fbs.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    fbs_ready.set_value();

    auto merged = query.get();
    auto all = exists.get();
    auto partial = needs_fbs.get();
    ASSERT_EQ(merged.size(), 2u);
    EXPECT_EQ(merged[1].decision.source, ExternalPoolReadSource::kDram);
    EXPECT_EQ(merged[1].external.state, ExternalPoolMetaState::kUnchecked);
    ASSERT_EQ(all.size(), 2u);
    EXPECT_TRUE(all[0].value_or(false));
    EXPECT_TRUE(all[1].value_or(false));
    ASSERT_EQ(partial.size(), 3u);
    EXPECT_TRUE(partial[0].value_or(false));
    EXPECT_TRUE(partial[1].value_or(false));
    ASSERT_TRUE(partial[2].has_value());
    EXPECT_FALSE(*partial[2]);

    // The metadata hit was valid at lookup time. Simulate a replica that
    // disappears before the data read, using the unchecked external state.
    merged[1].master_query_result.emplace(
        std::vector<Replica::Descriptor>{},
        std::chrono::steady_clock::now() + std::chrono::minutes(1));
    std::string buffer(kSize, '\0');
    std::unordered_map<std::string, std::vector<Slice>> slices{
        {"fast-both", {{buffer.data(), buffer.size()}}}};
    std::vector<ExternalPoolMergedKeyMeta> fallback;
    fallback.push_back(std::move(merged[1]));
    const auto read = runtime_.client->BatchGetWithMergedMeta({"fast-both"},
                                                              fallback, slices);
    ASSERT_EQ(read.size(), 1u);
    ASSERT_TRUE(read[0].has_value()) << toString(read[0].error());
    EXPECT_EQ(buffer, external_payload);

    const auto metrics = runtime_.client->SerializeMetrics();
    ASSERT_TRUE(metrics);
    EXPECT_NE(metrics->find("event=\"fbs_meta_result_skipped\"} 2\n"),
              std::string::npos);
    EXPECT_NE(metrics->find("event=\"meta_exists_fbs_keys\"} 1\n"),
              std::string::npos);
    EXPECT_NE(metrics->find("stage=\"fbs_meta_after_master\"} 1\n"),
              std::string::npos);
}

TEST_F(ExternalPoolReadMergeTest, BoundedReadsKeepOrderAndDuplicateResults) {
    std::vector<std::string> keys{"a", "b", "missing", "c",
                                  "a", "d", "missing", "invalid"};
    std::unordered_map<std::string, std::vector<Slice>> buffers;
    std::vector<std::string> data(5, std::string(4096, '0'));
    for (size_t i = 0; i < data.size(); ++i) {
        const std::string key = i == 4 ? "missing" : std::string(1, 'a' + i);
        if (i != 4) fake_->PutObject(key, MakePayload(4096, 11 + i));
        buffers[key] = {{data[i].data(), data[i].size()}};
    }
    const char* name = "MOONCAKE_EXTERNAL_POOL_READ_BATCH_KEYS";
    const auto saved = SaveEnv(name);
    setenv(name, "2", 1);
    auto results = runtime_.client->BatchGetExternalData(keys, buffers);
    RestoreEnv(name, saved);
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_EQ(fake_->GetBatchCalls(), 3u);
    for (size_t i : {0, 1, 3, 4, 5}) EXPECT_TRUE(results[i]);
    for (size_t i : {2, 6}) {
        ASSERT_FALSE(results[i]);
        EXPECT_EQ(results[i].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    ASSERT_FALSE(results.back());
    EXPECT_EQ(results.back().error(), ErrorCode::INVALID_PARAMS);
    for (size_t i = 0; i < 4; ++i)
        EXPECT_EQ(data[i], MakePayload(4096, 11 + i));
    const auto metrics = runtime_.client->SerializeMetrics();
    ASSERT_TRUE(metrics);
    EXPECT_NE(metrics->find("stage=\"fbs_get_backend\"} 3\n"),
              std::string::npos);
    EXPECT_NE(metrics->find("stage=\"fbs_get_logical\"} 5\n"),
              std::string::npos);
    EXPECT_NE(metrics->find("event=\"fbs_get_hit_keys\"} 4\n"),
              std::string::npos);
    EXPECT_NE(metrics->find("event=\"fbs_get_miss_keys\"} 1\n"),
              std::string::npos);
    EXPECT_EQ(metrics->find("stage=\"fbs_h2d\""), std::string::npos);
}

TEST_F(ExternalPoolReadMergeTest, ReadMergeCoversAllHitCombinationsAndErrors) {
    constexpr size_t kSize = 4096;
    ReplicateConfig config;
    config.replica_num = 1;
    const std::string payload_dram_only = MakePayload(kSize, 11);
    const std::string payload_both_dram = MakePayload(kSize, 22);
    const std::string payload_both_external = MakePayload(kSize, 33);
    const std::string payload_external_only = MakePayload(kSize, 44);
    const std::string payload_dram_ext_timeout = MakePayload(kSize, 55);

    ASSERT_TRUE(
        PutWithRetry(runtime_, "merge-dram-only", payload_dram_only, config));
    ASSERT_TRUE(
        PutWithRetry(runtime_, "merge-both", payload_both_dram, config));
    ASSERT_TRUE(PutWithRetry(runtime_, "merge-dram-ext-timeout",
                             payload_dram_ext_timeout, config));
    fake_->PutObject("merge-both", payload_both_external);
    fake_->PutObject("merge-external-only", payload_external_only);
    fake_->SetExistsError("merge-dram-ext-timeout", ErrorCode::RPC_TIMEOUT);
    fake_->SetExistsError("merge-ext-timeout", ErrorCode::RPC_TIMEOUT);
    fake_->SetExistsError("merge-ext-io-error", ErrorCode::RPC_FAIL);

    auto before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();

    // 1. Master hit only.
    auto read = TryReadKey(runtime_, "merge-dram-only", kSize);
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_dram_only);
    EXPECT_EQ(fake_->ExistsCalls("merge-dram-only"), 1u)
        << "external metadata must be queried in parallel even on DRAM hit";
    EXPECT_EQ(fake_->GetCalls("merge-dram-only"), 0u);

    // 2. External hit only.
    read = TryReadKey(runtime_, "merge-external-only", kSize);
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_external_only);
    EXPECT_EQ(fake_->GetCalls("merge-external-only"), 1u);

    // 3. Both layers hit: DRAM content wins and external data is not read.
    read = TryReadKey(runtime_, "merge-both", kSize);
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_both_dram);
    EXPECT_EQ(fake_->ExistsCalls("merge-both"), 1u);
    EXPECT_EQ(fake_->GetCalls("merge-both"), 0u);

    // 4. Both layers miss: OBJECT_NOT_FOUND.
    read = TryReadKey(runtime_, "merge-missing", kSize);
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(fake_->ExistsCalls("merge-missing"), 1u);

    // 5. Master hit + external timeout: DRAM still serves the read; the
    // external layer error is recorded explicitly.
    read = TryReadKey(runtime_, "merge-dram-ext-timeout", kSize);
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_dram_ext_timeout);

    // 6. Master not-found + external timeout: explicit timeout error, never
    // downgraded to OBJECT_NOT_FOUND.
    read = TryReadKey(runtime_, "merge-ext-timeout", kSize);
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), ErrorCode::RPC_TIMEOUT);

    // 7. Master not-found + external IO error: explicit IO error.
    read = TryReadKey(runtime_, "merge-ext-io-error", kSize);
    ASSERT_FALSE(read.has_value());
    EXPECT_EQ(read.error(), ErrorCode::RPC_FAIL);

    auto after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 7u);
    EXPECT_EQ(diff.dram_selected, 3u);      // dram-only, both, dram+ext timeout
    EXPECT_EQ(diff.external_selected, 1u);  // external-only
    EXPECT_EQ(diff.both_hit, 1u);           // both
    EXPECT_EQ(diff.master_errors, 0u);
    EXPECT_EQ(diff.external_errors, 3u);  // 3 injected external failures
    EXPECT_EQ(diff.not_found, 1u);
    EXPECT_EQ(diff.none_error, 2u);  // timeout + io error

    // BatchGet over a mixed batch: DRAM-only, external-only, both, miss.
    // The injected per-key exists errors above are exercised one key at a time
    // (a batch exists call has a single status for the whole batch).
    const std::vector<std::string> keys = {"merge-dram-only",
                                           "merge-external-only", "merge-both",
                                           "merge-missing"};
    std::unordered_map<std::string, std::vector<Slice>> slices_map;
    std::unordered_map<std::string, void*> buffers;
    for (const auto& key : keys) {
        void* buffer = runtime_.allocator->allocate(kSize);
        ASSERT_NE(buffer, nullptr) << key;
        std::memset(buffer, 0, kSize);
        buffers[key] = buffer;
        slices_map[key] = {{buffer, kSize}};
    }
    std::unordered_map<std::string, uint64_t> exists_before;
    for (const auto& key : keys) {
        exists_before[key] = fake_->ExistsCalls(key);
    }
    const uint64_t exists_batch_before = fake_->ExistsBatchCalls();
    const uint64_t get_batch_before = fake_->GetBatchCalls();
    before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto batch_results = runtime_.client->BatchGet(keys, slices_map);
    ASSERT_EQ(batch_results.size(), keys.size());

    EXPECT_TRUE(batch_results[0].has_value())
        << toString(batch_results[0].error());
    EXPECT_EQ(std::memcmp(buffers["merge-dram-only"], payload_dram_only.data(),
                          kSize),
              0);
    EXPECT_TRUE(batch_results[1].has_value())
        << toString(batch_results[1].error());
    EXPECT_EQ(std::memcmp(buffers["merge-external-only"],
                          payload_external_only.data(), kSize),
              0);
    EXPECT_TRUE(batch_results[2].has_value())
        << toString(batch_results[2].error());
    EXPECT_EQ(
        std::memcmp(buffers["merge-both"], payload_both_dram.data(), kSize), 0);
    ASSERT_FALSE(batch_results[3].has_value());
    EXPECT_EQ(batch_results[3].error(), ErrorCode::OBJECT_NOT_FOUND);

    // One batch exists call covers the whole BatchGet, and one batch get call
    // covers every key whose merged source is the external pool.
    EXPECT_EQ(fake_->ExistsBatchCalls(), exists_batch_before + 1)
        << "BatchGet must issue exactly one external exists_batch call";
    EXPECT_EQ(fake_->GetBatchCalls(), get_batch_before + 1)
        << "BatchGet must issue exactly one external get_batch call";
    for (const auto& key : keys) {
        EXPECT_EQ(fake_->ExistsCalls(key), exists_before[key] + 1)
            << "BatchGet must query external metadata in parallel for " << key;
    }
    // DRAM-preferred key still never triggers an external data read.
    EXPECT_EQ(fake_->GetCalls("merge-both"), 0u);
    EXPECT_EQ(fake_->GetCalls("merge-dram-only"), 0u);
    // One external get from the single-key read above, one from this batch.
    EXPECT_EQ(fake_->GetCalls("merge-external-only"), 2u);
    after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 4u);
    EXPECT_EQ(diff.dram_selected, 2u);      // dram-only + both
    EXPECT_EQ(diff.external_selected, 1u);  // external-only
    EXPECT_EQ(diff.both_hit, 1u);
    EXPECT_EQ(diff.not_found, 1u);
    EXPECT_EQ(diff.none_error, 0u);
    EXPECT_EQ(diff.external_errors, 0u);
    EXPECT_EQ(diff.master_errors, 0u);
    EXPECT_EQ(diff.query_batches, 1u);
    EXPECT_EQ(diff.master_meta_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_exists_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_get_batch_rpcs, 1u);

    for (const auto& key : keys) {
        runtime_.allocator->deallocate(buffers[key], kSize);
    }
}

TEST_F(ExternalPoolReadMergeTest,
       PrequeriedOverloadsIssueExternalMetaAndPreferDram) {
    constexpr size_t kSize = 4096;
    ReplicateConfig config;
    config.replica_num = 1;
    const std::string payload_dram = MakePayload(kSize, 0x51);
    const std::string payload_both_dram = MakePayload(kSize, 0x52);
    const std::string payload_both_external = MakePayload(kSize, 0x53);
    const std::string payload_external = MakePayload(kSize, 0x54);
    ASSERT_TRUE(PutWithRetry(runtime_, "pre-dram", payload_dram, config));
    ASSERT_TRUE(PutWithRetry(runtime_, "pre-both", payload_both_dram, config));
    fake_->PutObject("pre-both", payload_both_external);
    fake_->PutObject("pre-ext", payload_external);

    // Get(key, query_result, slices): external metadata is queried even
    // though the pre-queried Master metadata hits; DRAM data wins.
    auto query_result = runtime_.client->Query("pre-both");
    ASSERT_TRUE(query_result.has_value()) << toString(query_result.error());
    const uint64_t exists_before = fake_->ExistsCalls("pre-both");
    auto before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto read = TryReadKeyWithQueryResult(runtime_, "pre-both",
                                          query_result.value(), kSize);
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_both_dram);
    EXPECT_EQ(fake_->ExistsCalls("pre-both"), exists_before + 1);
    EXPECT_EQ(fake_->GetCalls("pre-both"), 0u);
    auto after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 1u);
    EXPECT_EQ(diff.dram_selected, 1u);
    EXPECT_EQ(diff.both_hit, 1u);

    // BatchGet(keys, query_results, slices): same parallel external metadata
    // query for every key, DRAM preferred.
    const std::vector<std::string> keys = {"pre-dram", "pre-both"};
    auto batch_query = runtime_.client->BatchQuery(keys);
    ASSERT_EQ(batch_query.size(), keys.size());
    ASSERT_TRUE(batch_query[0].has_value());
    ASSERT_TRUE(batch_query[1].has_value());
    std::vector<QueryResult> query_results;
    query_results.reserve(keys.size());
    query_results.emplace_back(batch_query[0].value());
    query_results.emplace_back(batch_query[1].value());
    std::unordered_map<std::string, std::vector<Slice>> slices_map;
    std::unordered_map<std::string, void*> buffers;
    for (const auto& key : keys) {
        void* buffer = runtime_.allocator->allocate(kSize);
        ASSERT_NE(buffer, nullptr) << key;
        std::memset(buffer, 0, kSize);
        buffers[key] = buffer;
        slices_map[key] = {{buffer, kSize}};
    }
    std::unordered_map<std::string, uint64_t> exists_before_map;
    for (const auto& key : keys) {
        exists_before_map[key] = fake_->ExistsCalls(key);
    }
    before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto batch_results =
        runtime_.client->BatchGet(keys, query_results, slices_map);
    ASSERT_EQ(batch_results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_TRUE(batch_results[i].has_value())
            << keys[i] << " error=" << toString(batch_results[i].error());
    }
    EXPECT_EQ(std::memcmp(buffers["pre-dram"], payload_dram.data(), kSize), 0);
    EXPECT_EQ(std::memcmp(buffers["pre-both"], payload_both_dram.data(), kSize),
              0);
    for (const auto& key : keys) {
        EXPECT_EQ(fake_->ExistsCalls(key), exists_before_map[key] + 1)
            << "BatchGet(query_results) must query external metadata for "
            << key;
    }
    EXPECT_EQ(fake_->GetCalls("pre-both"), 0u);
    after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 2u);
    EXPECT_EQ(diff.dram_selected, 2u);
    EXPECT_EQ(diff.both_hit, 1u);  // pre-both only; pre-dram is not in fake
    for (const auto& key : keys) {
        runtime_.allocator->deallocate(buffers[key], kSize);
    }
}

TEST_F(ExternalPoolReadMergeTest, ParallelMetaQueryOverlapsAcrossLayers) {
    constexpr size_t kSize = 4096;
    ReplicateConfig config;
    config.replica_num = 1;
    const std::string payload_dram = MakePayload(kSize, 0x61);
    const std::string payload_external = MakePayload(kSize, 0x62);
    ASSERT_TRUE(PutWithRetry(runtime_, "overlap-dram", payload_dram, config));
    fake_->PutObject("overlap-external", payload_external);
    fake_->SetExistsDelayMs("overlap-external", 200);
    fake_->SetExistsDelayMs("overlap-dram", 200);

    // Single Get on an external-only key: both metadata layers are in flight
    // concurrently (overlap recorded) and the external layer is awaited.
    auto before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto t0 = std::chrono::steady_clock::now();
    auto read = TryReadKey(runtime_, "overlap-external", kSize);
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_external);
    EXPECT_GE(elapsed_ms, 120);
    auto after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 1u);
    EXPECT_EQ(diff.external_selected, 1u);
    EXPECT_EQ(diff.parallel_overlaps, 1u)
        << "Master and external metadata queries did not overlap";

    // Single Get on a DRAM-hit key: external metadata is still queried in
    // parallel and awaited before the merge decides DRAM wins.
    before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    t0 = std::chrono::steady_clock::now();
    read = TryReadKey(runtime_, "overlap-dram", kSize);
    elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - t0)
                     .count();
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload_dram);
    EXPECT_GE(elapsed_ms, 120);
    EXPECT_EQ(fake_->GetCalls("overlap-dram"), 0u);
    after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 1u);
    EXPECT_EQ(diff.dram_selected, 1u);
    EXPECT_EQ(diff.parallel_overlaps, 1u);

    // BatchGet: the external metadata worker runs concurrently with the
    // Master batch metadata query and both layers are merged.
    const std::vector<std::string> keys = {"overlap-dram", "overlap-external"};
    std::unordered_map<std::string, std::vector<Slice>> slices_map;
    std::unordered_map<std::string, void*> buffers;
    for (const auto& key : keys) {
        void* buffer = runtime_.allocator->allocate(kSize);
        ASSERT_NE(buffer, nullptr) << key;
        std::memset(buffer, 0, kSize);
        buffers[key] = buffer;
        slices_map[key] = {{buffer, kSize}};
    }
    before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    t0 = std::chrono::steady_clock::now();
    auto batch_results = runtime_.client->BatchGet(keys, slices_map);
    elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - t0)
                     .count();
    ASSERT_EQ(batch_results.size(), 2u);
    EXPECT_TRUE(batch_results[0].has_value());
    EXPECT_TRUE(batch_results[1].has_value());
    EXPECT_EQ(std::memcmp(buffers["overlap-dram"], payload_dram.data(), kSize),
              0);
    EXPECT_EQ(std::memcmp(buffers["overlap-external"], payload_external.data(),
                          kSize),
              0);
    EXPECT_GE(elapsed_ms, 120);
    after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 2u);
    EXPECT_EQ(diff.dram_selected, 1u);
    EXPECT_EQ(diff.external_selected, 1u);
    EXPECT_EQ(diff.parallel_overlaps, 1u);
    for (const auto& key : keys) {
        runtime_.allocator->deallocate(buffers[key], kSize);
    }
}

class ExternalPoolReadFailTest : public ::testing::TestWithParam<bool> {};

TEST_P(ExternalPoolReadFailTest, MasterLayerFailureIsExplicit) {
    const EnvValue saved_lib = SaveEnv("MOONCAKE_NVME_POOL_LIB");
    const EnvValue saved_params = SaveEnv("MOONCAKE_NVME_POOL_PARAMS");
    const EnvValue saved_enabled = SaveEnv("MOONCAKE_EXTERNAL_POOL_ENABLED");
    unsetenv("MOONCAKE_NVME_POOL_LIB");
    unsetenv("MOONCAKE_NVME_POOL_PARAMS");
    unsetenv("MOONCAKE_EXTERNAL_POOL_ENABLED");

    InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    ClientRuntime runtime = CreateRuntime(
        "127.0.0.1:19141", master.master_address(), 16 * 1024 * 1024);
    ASSERT_NE(runtime.client, nullptr);
    ASSERT_NE(runtime.segment_ptr, nullptr);
    auto fake = std::make_shared<FakeExternalPoolBackend>();
    const char* miss_only = "MOONCAKE_EXTERNAL_POOL_META_MISS_ONLY";
    const auto saved_miss_only = SaveEnv(miss_only);
    setenv(miss_only, GetParam() ? "1" : "0", 1);
    runtime.client->SetExternalPoolBackend(fake);
    RestoreEnv(miss_only, saved_miss_only);

    constexpr size_t kSize = 4096;
    const std::string payload = MakePayload(kSize, 0x71);
    fake->PutObject("master-down-ext-hit", payload);
    fake->SetExistsError("master-down-both-error", ErrorCode::RPC_TIMEOUT);

    // Force the Master metadata layer to fail (server stopped): every Master
    // query now returns an RPC error instead of a not-found answer.
    master.Stop();

    auto before = runtime.client->GetExternalPoolReadMergeStatsForTesting();
    auto read = TryReadKey(runtime, "master-down-ext-hit", kSize);
    ASSERT_TRUE(read.has_value()) << toString(read.error());
    EXPECT_EQ(*read, payload);
    auto after = runtime.client->GetExternalPoolReadMergeStatsForTesting();
    auto diff = SubtractStats(after, before);
    EXPECT_EQ(diff.meta_phase_merges, 1u);
    EXPECT_EQ(diff.master_errors, 1u);
    EXPECT_EQ(diff.external_selected, 1u);

    // Master error + external not-found: explicit error, never silently
    // reported as OBJECT_NOT_FOUND.
    before = runtime.client->GetExternalPoolReadMergeStatsForTesting();
    read = TryReadKey(runtime, "master-down-missing", kSize);
    ASSERT_FALSE(read.has_value());
    EXPECT_NE(read.error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_NE(read.error(), ErrorCode::OK);
    after = runtime.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.master_errors, 1u);
    EXPECT_EQ(diff.none_error, 1u);
    EXPECT_EQ(diff.not_found, 0u);

    // Both layers error (Master RPC error + external timeout): explicit error.
    before = runtime.client->GetExternalPoolReadMergeStatsForTesting();
    read = TryReadKey(runtime, "master-down-both-error", kSize);
    ASSERT_FALSE(read.has_value());
    EXPECT_NE(read.error(), ErrorCode::OBJECT_NOT_FOUND);
    after = runtime.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.master_errors, 1u);
    EXPECT_EQ(diff.external_errors, 1u);
    EXPECT_EQ(diff.none_error, 1u);

    // Cleanup without UnmountSegment: the master is already stopped.
    runtime.client.reset();
    runtime.allocator.reset();
    if (runtime.segment_ptr != nullptr) {
        free_memory("", runtime.segment_ptr);
        runtime.segment_ptr = nullptr;
    }
    runtime.segment_size = 0;
    RestoreEnv("MOONCAKE_NVME_POOL_LIB", saved_lib);
    RestoreEnv("MOONCAKE_NVME_POOL_PARAMS", saved_params);
    RestoreEnv("MOONCAKE_EXTERNAL_POOL_ENABLED", saved_enabled);
}

INSTANTIATE_TEST_SUITE_P(MetadataModes, ExternalPoolReadFailTest,
                         ::testing::Bool());

TEST_F(ExternalPoolReadMergeTest, BatchOfOneAndMultiKeyUseTheSameBatchPath) {
    constexpr size_t kSize = 4096;
    ReplicateConfig config;
    config.replica_num = 1;
    const std::string payload_dram = MakePayload(kSize, 0x91);
    const std::string payload_ext = MakePayload(kSize, 0x92);
    ASSERT_TRUE(PutWithRetry(runtime_, "b1-dram", payload_dram, config));
    fake_->PutObject("b1-ext", payload_ext);

    auto read_into = [&](const std::string& key,
                         std::string* out) -> tl::expected<void, ErrorCode> {
        void* buffer = runtime_.allocator->allocate(kSize);
        if (buffer == nullptr) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        std::memset(buffer, 0, kSize);
        std::vector<Slice> slices{{buffer, kSize}};
        auto result = runtime_.client->Get(key, slices);
        if (result) {
            out->assign(static_cast<const char*>(buffer), kSize);
        }
        runtime_.allocator->deallocate(buffer, kSize);
        return result;
    };

    // Batch size 1 (single key Get): same batch pipeline, one Master query,
    // one external exists_batch, one external get_batch.
    std::string out;
    uint64_t exists_batch_before = fake_->ExistsBatchCalls();
    uint64_t get_batch_before = fake_->GetBatchCalls();
    auto before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto single = read_into("b1-ext", &out);
    ASSERT_TRUE(single.has_value()) << toString(single.error());
    EXPECT_EQ(out, payload_ext);
    auto after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto diff = SubtractStats(after, before);
    EXPECT_EQ(diff.query_batches, 1u);
    EXPECT_EQ(diff.master_meta_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_exists_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_get_batch_rpcs, 1u);
    EXPECT_EQ(diff.meta_phase_merges, 1u);
    EXPECT_EQ(diff.external_selected, 1u);
    EXPECT_EQ(fake_->ExistsBatchCalls(), exists_batch_before + 1);
    EXPECT_EQ(fake_->GetBatchCalls(), get_batch_before + 1);

    // Multi-key BatchGet: still one Master batch query and one external
    // exists_batch for both keys, then one external get_batch for the key
    // that resolved to the external pool.
    const std::vector<std::string> keys = {"b1-dram", "b1-ext"};
    std::unordered_map<std::string, std::vector<Slice>> slices_map;
    std::unordered_map<std::string, void*> buffers;
    for (const auto& key : keys) {
        void* buffer = runtime_.allocator->allocate(kSize);
        ASSERT_NE(buffer, nullptr) << key;
        std::memset(buffer, 0, kSize);
        buffers[key] = buffer;
        slices_map[key] = {{buffer, kSize}};
    }
    // Note: keys are listed in DRAM-first order; make external meta overlap
    // detectable by delaying only the external exists batch.
    fake_->SetExistsDelayMs("b1-ext", 120);
    exists_batch_before = fake_->ExistsBatchCalls();
    get_batch_before = fake_->GetBatchCalls();
    before = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    auto results = runtime_.client->BatchGet(keys, slices_map);
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value()) << toString(results[0].error());
    ASSERT_TRUE(results[1].has_value()) << toString(results[1].error());
    EXPECT_EQ(std::memcmp(buffers["b1-dram"], payload_dram.data(), kSize), 0);
    EXPECT_EQ(std::memcmp(buffers["b1-ext"], payload_ext.data(), kSize), 0);
    after = runtime_.client->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.query_batches, 1u);
    EXPECT_EQ(diff.master_meta_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_exists_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_get_batch_rpcs, 1u);
    EXPECT_EQ(diff.meta_phase_merges, 2u);
    EXPECT_EQ(diff.dram_selected, 1u);
    EXPECT_EQ(diff.external_selected, 1u);
    EXPECT_EQ(diff.parallel_overlaps, 1u);
    EXPECT_EQ(fake_->ExistsBatchCalls(), exists_batch_before + 1);
    EXPECT_EQ(fake_->GetBatchCalls(), get_batch_before + 1);
    EXPECT_EQ(fake_->GetCalls("b1-ext"), 1u + 1u);
    EXPECT_EQ(fake_->GetCalls("b1-dram"), 0u);
    for (const auto& key : keys) {
        runtime_.allocator->deallocate(buffers[key], kSize);
    }

    // BatchIsExist: one Master BatchExistKey and one external exists_batch
    // for the whole batch.
    exists_batch_before = fake_->ExistsBatchCalls();
    auto exists = runtime_.client->BatchIsExist(keys);
    ASSERT_EQ(exists.size(), keys.size());
    EXPECT_TRUE(exists[0].has_value() && *exists[0]);
    EXPECT_TRUE(exists[1].has_value() && *exists[1]);
    EXPECT_EQ(fake_->ExistsBatchCalls(), exists_batch_before + 1);
}

// RealClient public read entry points (the kvcache/gkv read start point):
// get_into (single key = batch of one) and batch_get_into (multi key) must
// start with the concurrent two-layer metadata query and run the DRAM and
// external data reads in parallel.
class RealClientExternalPoolReadTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_lib_ = SaveEnv("MOONCAKE_NVME_POOL_LIB");
        saved_params_ = SaveEnv("MOONCAKE_NVME_POOL_PARAMS");
        saved_enabled_ = SaveEnv("MOONCAKE_EXTERNAL_POOL_ENABLED");
        unsetenv("MOONCAKE_NVME_POOL_LIB");
        unsetenv("MOONCAKE_NVME_POOL_PARAMS");
        unsetenv("MOONCAKE_EXTERNAL_POOL_ENABLED");
        env_saved_ = true;
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        started_ = true;
        client_ = RealClient::create();
        ASSERT_EQ(client_->setup_real("127.0.0.1:0", "P2PHANDSHAKE",
                                      16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                      "", master_.master_address()),
                  0);
        fake_ = std::make_shared<FakeExternalPoolBackend>();
        client_->client_->SetExternalPoolBackend(fake_);
    }

    void TearDown() override {
        if (client_) {
            EXPECT_EQ(client_->tearDownAll(), 0);
            client_.reset();
        }
        if (started_) {
            master_.Stop();
            started_ = false;
        }
        if (env_saved_) {
            RestoreEnv("MOONCAKE_NVME_POOL_LIB", saved_lib_);
            RestoreEnv("MOONCAKE_NVME_POOL_PARAMS", saved_params_);
            RestoreEnv("MOONCAKE_EXTERNAL_POOL_ENABLED", saved_enabled_);
            env_saved_ = false;
        }
    }

    void* AllocRegistered(size_t size) {
        void* raw = nullptr;
        if (posix_memalign(&raw, 4096, size) != 0) {
            return nullptr;
        }
        std::memset(raw, 0, size);
        if (client_->register_buffer(raw, size) != 0) {
            free(raw);
            return nullptr;
        }
        return raw;
    }

    InProcMaster master_;
    std::shared_ptr<RealClient> client_;
    std::shared_ptr<FakeExternalPoolBackend> fake_;
    EnvValue saved_lib_;
    EnvValue saved_params_;
    EnvValue saved_enabled_;
    bool started_ = false;
    bool env_saved_ = false;
};

TEST_F(RealClientExternalPoolReadTest,
       ReadStartIssuesParallelMetaAndParallelBatchGet) {
    constexpr size_t kSize = 4096;
    const std::string payload_dram = MakePayload(kSize, 0xA1);
    const std::string payload_ext = MakePayload(kSize, 0xA2);
    ASSERT_EQ(client_->put("rc-dram",
                           std::span<const char>(payload_dram.data(), kSize)),
              0);
    fake_->PutObject("rc-ext", payload_ext);
    fake_->SetExistsDelayMs("rc-ext", 150);
    fake_->SetGetDelayMs("rc-ext", 150);

    // Single key get_into == batch of one through the unified batch path.
    void* buf = AllocRegistered(kSize);
    ASSERT_NE(buf, nullptr);
    auto before = client_->client_->GetExternalPoolReadMergeStatsForTesting();
    uint64_t exists_batch_before = fake_->ExistsBatchCalls();
    uint64_t get_batch_before = fake_->GetBatchCalls();
    int64_t single = client_->get_into("rc-ext", buf, kSize);
    EXPECT_EQ(single, static_cast<int64_t>(kSize));
    EXPECT_EQ(std::memcmp(buf, payload_ext.data(), kSize), 0);
    auto after = client_->client_->GetExternalPoolReadMergeStatsForTesting();
    auto diff = SubtractStats(after, before);
    EXPECT_EQ(diff.query_batches, 1u);
    EXPECT_EQ(diff.master_meta_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_exists_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_get_batch_rpcs, 1u);
    EXPECT_EQ(diff.meta_phase_merges, 1u);
    EXPECT_EQ(diff.external_selected, 1u);
    EXPECT_EQ(diff.parallel_overlaps, 1u)
        << "RealClient read start must launch Master query and external "
           "exists_batch in parallel";
    EXPECT_EQ(fake_->ExistsBatchCalls(), exists_batch_before + 1);
    EXPECT_EQ(fake_->GetBatchCalls(), get_batch_before + 1);
    EXPECT_EQ(client_->unregister_buffer(buf), 0);
    free(buf);

    // Multi key batch_get_into: one Master batch query + one external
    // exists_batch at the start, then DRAM data read and external get_batch
    // run in parallel.
    void* dram_buf = AllocRegistered(kSize);
    void* ext_buf = AllocRegistered(kSize);
    ASSERT_NE(dram_buf, nullptr);
    ASSERT_NE(ext_buf, nullptr);
    const std::vector<std::string> keys = {"rc-dram", "rc-ext"};
    before = client_->client_->GetExternalPoolReadMergeStatsForTesting();
    exists_batch_before = fake_->ExistsBatchCalls();
    get_batch_before = fake_->GetBatchCalls();
    auto results =
        client_->batch_get_into(keys, std::vector<void*>{dram_buf, ext_buf},
                                std::vector<size_t>{kSize, kSize});
    ASSERT_EQ(results.size(), 2u);
    EXPECT_EQ(results[0], static_cast<int64_t>(kSize));
    EXPECT_EQ(results[1], static_cast<int64_t>(kSize));
    EXPECT_EQ(std::memcmp(dram_buf, payload_dram.data(), kSize), 0);
    EXPECT_EQ(std::memcmp(ext_buf, payload_ext.data(), kSize), 0);
    after = client_->client_->GetExternalPoolReadMergeStatsForTesting();
    diff = SubtractStats(after, before);
    EXPECT_EQ(diff.query_batches, 1u);
    EXPECT_EQ(diff.master_meta_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_exists_batch_rpcs, 1u);
    EXPECT_EQ(diff.external_get_batch_rpcs, 1u);
    EXPECT_EQ(diff.meta_phase_merges, 2u);
    EXPECT_EQ(diff.dram_selected, 1u);
    EXPECT_EQ(diff.external_selected, 1u);
    EXPECT_EQ(diff.parallel_overlaps, 1u);
    EXPECT_EQ(diff.data_phase_overlaps, 1u)
        << "DRAM data read and external get_batch must run in parallel";
    EXPECT_EQ(fake_->ExistsBatchCalls(), exists_batch_before + 1)
        << "multi-key read start must send one batch exists for all keys";
    EXPECT_EQ(fake_->GetBatchCalls(), get_batch_before + 1);
    EXPECT_EQ(fake_->GetCalls("rc-dram"), 0u);
    EXPECT_EQ(client_->unregister_buffer(dram_buf), 0);
    EXPECT_EQ(client_->unregister_buffer(ext_buf), 0);
    free(dram_buf);
    free(ext_buf);
}

// Master-side fixture for the external NVMe pool writeback lifecycle: one
// serving client with a 16 MiB DRAM segment, the eviction thread stopped so
// eviction runs only when a test asks, and the client's heartbeat and
// reports issued by the test. Every PutEnd queues its object for eager
// writeback.
class ExternalPoolWritebackTest : public ::testing::Test {
   protected:
    using MasterServiceTestPeer = mooncake::test::MasterServiceTestPeer;
    static constexpr size_t kObjectSize = 4096;

    void StartService(size_t max_tasks_per_heartbeat = 16,
                      size_t max_pending_tasks = 0) {
        MasterServiceConfig config;
        config.external_pool_config.enabled = true;
        config.external_pool_config.task_timeout_ms = 1000;
        config.external_pool_config.max_tasks_per_heartbeat =
            max_tasks_per_heartbeat;
        if (max_pending_tasks != 0) {
            config.external_pool_config.max_pending_tasks = max_pending_tasks;
        }
        config.default_kv_lease_ttl = 0;
        config.put_start_release_timeout_sec = 60;
        service = std::make_unique<MasterService>(config);
        MasterServiceTestPeer::StopEvictionForTesting(*service);
        peer = std::make_unique<MasterServiceTestPeer>(*service);
        client_id = generate_uuid();
        Segment segment;
        segment.id = generate_uuid();
        segment.name = "external-pool-writeback-segment";
        segment.base = 0x300000000ULL;
        segment.size = 16 * 1024 * 1024;
        segment.te_endpoint = segment.name;
        ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    }

    static ReplicateConfig SingleReplica() {
        ReplicateConfig replica_config;
        replica_config.replica_num = 1;
        return replica_config;
    }

    void PutObject(const std::string& key) {
        auto start = service->PutStart(client_id, key, TenantId::Default(),
                                       kObjectSize, SingleReplica());
        ASSERT_TRUE(start.has_value()) << toString(start.error());
        auto end = service->PutEnd(client_id, key, TenantId::Default(),
                                   ReplicaType::MEMORY);
        ASSERT_TRUE(end.has_value()) << toString(end.error());
    }
    static MasterServiceTestPeer::ObjectIdentity ObjectIdentityOf(
        const std::string& key) {
        return MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key};
    }
    std::optional<route::ReadGuard> Hold(const std::string& key) const {
        return MasterServiceTestPeer::ReadObject(*service,
                                                 ObjectIdentityOf(key));
    }
    bool ObjectValid(const std::string& key) {
        auto guard = Hold(key);
        return guard.has_value() && guard->metadata().IsValid();
    }
    size_t MemoryReplicas(const std::string& key) {
        size_t count = 0;
        auto guard = Hold(key);
        if (guard.has_value()) {
            for (const auto& replica : guard->metadata().GetAllReplicas()) {
                if (replica.is_memory_replica()) {
                    ++count;
                }
            }
        }
        return count;
    }
    // refcnt of the memory replica: 1 while a writeback pins it, 0 once
    // landed, -1 when there is none.
    int MemoryReplicaRefcnt(const std::string& key) {
        auto guard = Hold(key);
        if (!guard.has_value()) {
            return -1;
        }
        for (const auto& replica : guard->metadata().GetAllReplicas()) {
            if (replica.is_memory_replica()) {
                return static_cast<int>(replica.get_refcnt());
            }
        }
        return -1;
    }
    bool OffloadingTaskPresent(const std::string& key) {
        auto guard = Hold(key);
        return guard.has_value() && guard->state().offloading_task.has_value();
    }
    route::ExternalWritebackState WritebackState(const std::string& key) {
        auto guard = Hold(key);
        if (!guard.has_value()) {
            return route::ExternalWritebackState::kNone;
        }
        return guard->state().external_writeback_state();
    }

    size_t Pending() const {
        return peer->ExternalPoolPendingTasksForTesting(client_id);
    }
    size_t InFlight() const {
        return peer->ExternalPoolInFlightTasksForTesting(client_id);
    }
    void Evict() { peer->RunBatchEvictForTesting(1.0, 1.0); }
    // Past task_timeout_ms (1000 in this fixture).
    void ReapPastDeadline() {
        peer->ReapExpiredExternalPoolTasksForTesting(
            std::chrono::system_clock::now() + std::chrono::seconds(2));
    }
    std::vector<ExternalWritebackTask> Heartbeat() {
        auto result = service->ExternalPoolHeartbeat(client_id);
        EXPECT_TRUE(result.has_value());
        if (!result) {
            return std::vector<ExternalWritebackTask>{};
        }
        return std::move(*result);
    }
    static ExternalWritebackResult ResultFor(const ExternalWritebackTask& task,
                                             bool success,
                                             const std::string& error) {
        ExternalWritebackResult result;
        result.tenant_id = TenantId::Default().value();
        result.key = task.key;
        result.token = task.token;
        result.success = success;
        result.error = error;
        return result;
    }
    void Notify(const ExternalWritebackTask& task, bool success,
                const std::string& error) {
        auto notified = service->NotifyExternalPoolWriteback(
            client_id, {ResultFor(task, success, error)});
        EXPECT_TRUE(notified.has_value());
    }

    std::unique_ptr<MasterService> service;
    std::unique_ptr<MasterServiceTestPeer> peer;
    UUID client_id;
};

// A first attempt whose report never reaches the Master keeps DRAM and is
// retried once on the next eviction; the retry releases the source DRAM
// replica and pin whether its result is success or failure, and a retry that
// is never reported is released by the fallback timeout reaper.
TEST_F(ExternalPoolWritebackTest, UnreportedWritebackRetriesOnceThenReleases) {
    StartService();

    // --- Key A: first report lost -> retry result failure -> DRAM released.
    const std::string key_a = "wb-retry-failed-release";
    PutObject(key_a);
    Evict();
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_TRUE(OffloadingTaskPresent(key_a));
    EXPECT_EQ(MemoryReplicas(key_a), 1u);
    EXPECT_EQ(MemoryReplicaRefcnt(key_a), 1);
    EXPECT_EQ(WritebackState(key_a),
              route::ExternalWritebackState::kEagerActive);

    auto tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].key, key_a);
    EXPECT_EQ(tasks[0].length, kObjectSize);
    const uint64_t first_token = tasks[0].token;
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 1u);

    // The report never reaches the Master: after the deadline the source pin
    // is released, DRAM stays, and one retry is scheduled.
    ReapPastDeadline();
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_TRUE(ObjectValid(key_a));
    EXPECT_EQ(MemoryReplicas(key_a), 1u);
    EXPECT_EQ(MemoryReplicaRefcnt(key_a), 0);
    EXPECT_FALSE(OffloadingTaskPresent(key_a));
    EXPECT_EQ(WritebackState(key_a), route::ExternalWritebackState::kRetryDue);

    // The next eviction performs exactly one retry (no duplicate writeback
    // while the retry task is still pending/dispatched).
    Evict();
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_TRUE(OffloadingTaskPresent(key_a));
    EXPECT_EQ(WritebackState(key_a),
              route::ExternalWritebackState::kRetryActive);
    Evict();
    EXPECT_EQ(Pending(), 1u);
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].key, key_a);
    const uint64_t retry_token = tasks[0].token;
    EXPECT_NE(retry_token, first_token);
    EXPECT_EQ(InFlight(), 1u);

    // Retry failed: Master still releases the source DRAM replica and pin.
    Notify(tasks[0], false, "injected retry writeback failure");
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_FALSE(ObjectValid(key_a));
    EXPECT_EQ(MemoryReplicas(key_a), 0u);
    // A duplicate result is harmless and no further writeback is queued.
    Notify(tasks[0], false, "duplicate report");
    Evict();
    EXPECT_EQ(Pending(), 0u);
    EXPECT_TRUE(Heartbeat().empty());

    // --- Key B: retry also never reported -> timeout fallback releases DRAM.
    const std::string key_b = "wb-retry-lost-release";
    PutObject(key_b);
    Evict();
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].key, key_b);
    ReapPastDeadline();
    EXPECT_TRUE(ObjectValid(key_b));
    EXPECT_EQ(MemoryReplicas(key_b), 1u);
    EXPECT_EQ(WritebackState(key_b), route::ExternalWritebackState::kRetryDue);
    Evict();
    EXPECT_EQ(Pending(), 1u);
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].key, key_b);
    EXPECT_EQ(WritebackState(key_b),
              route::ExternalWritebackState::kRetryActive);
    ReapPastDeadline();
    EXPECT_FALSE(ObjectValid(key_b));
    EXPECT_EQ(MemoryReplicas(key_b), 0u);
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 0u);
    Evict();
    EXPECT_EQ(Pending(), 0u);
    EXPECT_TRUE(Heartbeat().empty());

    // --- Key C: first attempt reports failure -> DRAM kept; the retry
    // succeeds -> DRAM released.
    const std::string key_c = "wb-first-fail-retry-success";
    PutObject(key_c);
    Evict();
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].key, key_c);
    Notify(tasks[0], false, "injected first attempt failure");
    EXPECT_TRUE(ObjectValid(key_c));
    EXPECT_EQ(MemoryReplicas(key_c), 1u);
    EXPECT_FALSE(OffloadingTaskPresent(key_c));
    EXPECT_EQ(WritebackState(key_c), route::ExternalWritebackState::kRetryDue);
    Evict();
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_EQ(tasks[0].key, key_c);
    EXPECT_EQ(WritebackState(key_c),
              route::ExternalWritebackState::kRetryActive);
    Notify(tasks[0], true, "");
    EXPECT_FALSE(ObjectValid(key_c));
    EXPECT_EQ(MemoryReplicas(key_c), 0u);
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 0u);
}

// Eager writeback: PutEnd alone queues the task (no eviction or watermark
// involved); the existing Ping heartbeat hands it to the owning client; on
// success the DRAM replica stays as the fast tier, and eviction later drops
// it without queuing another writeback.
TEST_F(ExternalPoolWritebackTest, EagerWritebackLandsAndKeepsDram) {
    StartService();
    const std::string key = "wb-eager-landed";

    PutObject(key);
    // The eviction thread is stopped: PutEnd alone queued the writeback.
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_TRUE(OffloadingTaskPresent(key));
    EXPECT_EQ(WritebackState(key), route::ExternalWritebackState::kEagerActive);
    EXPECT_TRUE(ObjectValid(key));
    EXPECT_EQ(MemoryReplicas(key), 1u);
    EXPECT_EQ(MemoryReplicaRefcnt(key), 1);

    // The pinned source cannot be evicted while the writeback is in flight.
    Evict();
    EXPECT_EQ(MemoryReplicas(key), 1u);
    EXPECT_EQ(Pending(), 1u);

    auto tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    EXPECT_EQ(tasks[0].key, key);
    EXPECT_EQ(tasks[0].length, kObjectSize);
    EXPECT_EQ(tasks[0].timeout_ms, 1000u);
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 1u);
    EXPECT_FALSE(service->GetExternalPoolReplica(key, TenantId::Default()));

    Notify(tasks[0], true, "");
    EXPECT_EQ(InFlight(), 0u);
    auto replica = service->GetExternalPoolReplica(key, TenantId::Default());
    ASSERT_TRUE(replica);
    EXPECT_EQ(replica->object_size, kObjectSize);
    EXPECT_EQ(replica->writeback_token, tasks[0].token);
    // Landed: DRAM kept and unpinned, no task, no longer queued.
    EXPECT_TRUE(ObjectValid(key));
    EXPECT_EQ(MemoryReplicas(key), 1u);
    EXPECT_EQ(MemoryReplicaRefcnt(key), 0);
    EXPECT_FALSE(OffloadingTaskPresent(key));
    EXPECT_EQ(WritebackState(key), route::ExternalWritebackState::kLanded);
    EXPECT_EQ(Pending(), 0u);

    // A duplicate report is harmless.
    Notify(tasks[0], true, "");
    EXPECT_EQ(WritebackState(key), route::ExternalWritebackState::kLanded);

    // Eviction now drops the DRAM replica without another writeback.
    Evict();
    EXPECT_FALSE(ObjectValid(key));
    EXPECT_EQ(MemoryReplicas(key), 0u);
    replica = service->GetExternalPoolReplica(key, TenantId::Default());
    ASSERT_TRUE(replica);
    EXPECT_EQ(replica->writeback_token, tasks[0].token);
    EXPECT_EQ(Pending(), 0u);
    EXPECT_TRUE(Heartbeat().empty());
}

// A first eager attempt that fails or goes unreported keeps DRAM and gets
// the single retry from the next eviction; the retry's success releases the
// source, as for any eviction-driven writeback.
TEST_F(ExternalPoolWritebackTest, EagerWritebackFailureRetriesOnceOnEviction) {
    StartService();

    // --- Reported failure.
    const std::string key_a = "wb-eager-fail";
    PutObject(key_a);
    auto tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    Notify(tasks[0], false, "injected first attempt failure");
    EXPECT_FALSE(service->GetExternalPoolReplica(key_a, TenantId::Default()));
    EXPECT_TRUE(ObjectValid(key_a));
    EXPECT_EQ(MemoryReplicas(key_a), 1u);
    EXPECT_EQ(MemoryReplicaRefcnt(key_a), 0);
    EXPECT_FALSE(OffloadingTaskPresent(key_a));
    EXPECT_EQ(WritebackState(key_a), route::ExternalWritebackState::kRetryDue);
    // Nothing is re-queued before an eviction asks for it.
    EXPECT_EQ(Pending(), 0u);
    Evict();
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(WritebackState(key_a),
              route::ExternalWritebackState::kRetryActive);
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    Notify(tasks[0], true, "");
    EXPECT_FALSE(ObjectValid(key_a));
    EXPECT_EQ(MemoryReplicas(key_a), 0u);
    const auto retried_replica =
        service->GetExternalPoolReplica(key_a, TenantId::Default());
    ASSERT_TRUE(retried_replica);
    EXPECT_EQ(retried_replica->writeback_token, tasks[0].token);

    // --- Unreported, then the retry also fails.
    const std::string key_b = "wb-eager-unreported";
    PutObject(key_b);
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    ReapPastDeadline();
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_TRUE(ObjectValid(key_b));
    EXPECT_EQ(MemoryReplicas(key_b), 1u);
    EXPECT_EQ(WritebackState(key_b), route::ExternalWritebackState::kRetryDue);
    Evict();
    tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    Notify(tasks[0], false, "injected retry failure");
    EXPECT_FALSE(ObjectValid(key_b));
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 0u);
}

// An object PutEnd could not queue (the client's pending queue was full)
// keeps its DRAM replica untouched; eviction then queues it, and that
// writeback's success releases the source because eviction asked for it.
TEST_F(ExternalPoolWritebackTest, EvictionQueuesWhatPutEndCouldNot) {
    StartService(/*max_tasks_per_heartbeat=*/16,
                 /*max_pending_tasks=*/1);

    const std::string key_a = "wb-evict-fallback-a";
    const std::string key_b = "wb-evict-fallback-b";
    PutObject(key_a);
    PutObject(key_b);
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(WritebackState(key_a),
              route::ExternalWritebackState::kEagerActive);
    EXPECT_EQ(WritebackState(key_b), route::ExternalWritebackState::kNone);
    EXPECT_FALSE(OffloadingTaskPresent(key_b));
    EXPECT_EQ(MemoryReplicaRefcnt(key_b), 0);

    // key_a's task moves in flight; eviction then queues key_b itself.
    auto key_a_tasks = Heartbeat();
    ASSERT_EQ(key_a_tasks.size(), 1u);
    EXPECT_EQ(key_a_tasks[0].key, key_a);
    Evict();
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(WritebackState(key_b),
              route::ExternalWritebackState::kFirstActive);
    EXPECT_TRUE(OffloadingTaskPresent(key_b));
    EXPECT_EQ(MemoryReplicas(key_b), 1u);

    auto key_b_tasks = Heartbeat();
    ASSERT_EQ(key_b_tasks.size(), 1u);
    EXPECT_EQ(key_b_tasks[0].key, key_b);
    Notify(key_b_tasks[0], true, "");
    EXPECT_FALSE(ObjectValid(key_b));
    EXPECT_EQ(MemoryReplicas(key_b), 0u);
    EXPECT_EQ(Pending(), 0u);

    // key_a was queued at PutEnd: its success keeps its DRAM replica.
    EXPECT_EQ(InFlight(), 1u);
    Notify(key_a_tasks[0], true, "");
    EXPECT_EQ(InFlight(), 0u);
    EXPECT_EQ(WritebackState(key_a), route::ExternalWritebackState::kLanded);
    EXPECT_EQ(MemoryReplicas(key_a), 1u);
}

// Upsert takes a landed key over for new contents: what the external pool
// holds of it no longer counts, so the publication at UpsertEnd queues a
// fresh eager writeback.
TEST_F(ExternalPoolWritebackTest, UpsertAfterLandedWritebackQueuesAgain) {
    StartService();
    const std::string key = "wb-eager-upsert";
    PutObject(key);
    auto tasks = Heartbeat();
    ASSERT_EQ(tasks.size(), 1u);
    Notify(tasks[0], true, "");
    ASSERT_EQ(WritebackState(key), route::ExternalWritebackState::kLanded);
    ASSERT_TRUE(service->GetExternalPoolReplica(key, TenantId::Default()));

    auto start = service->UpsertStart(client_id, key, TenantId::Default(),
                                      kObjectSize, SingleReplica());
    ASSERT_TRUE(start.has_value()) << toString(start.error());
    EXPECT_FALSE(service->GetExternalPoolReplica(key, TenantId::Default()));
    Notify(tasks[0], true, "");
    EXPECT_FALSE(service->GetExternalPoolReplica(key, TenantId::Default()));
    // New contents are being written: nothing is queued until they publish.
    EXPECT_NE(WritebackState(key), route::ExternalWritebackState::kLanded);
    EXPECT_EQ(Pending(), 0u);
    auto end = service->UpsertEnd(client_id, key, TenantId::Default(),
                                  ReplicaType::MEMORY);
    ASSERT_TRUE(end.has_value()) << toString(end.error());
    EXPECT_EQ(Pending(), 1u);
    EXPECT_EQ(WritebackState(key), route::ExternalWritebackState::kEagerActive);
    EXPECT_TRUE(OffloadingTaskPresent(key));
    EXPECT_EQ(MemoryReplicas(key), 1u);
    auto fresh_tasks = Heartbeat();
    ASSERT_EQ(fresh_tasks.size(), 1u);
    EXPECT_NE(fresh_tasks[0].token, tasks[0].token);
    Notify(fresh_tasks[0], true, "");
    const auto replica =
        service->GetExternalPoolReplica(key, TenantId::Default());
    ASSERT_TRUE(replica);
    EXPECT_EQ(replica->writeback_token, fresh_tasks[0].token);
}

// One batch in flight per client: the heartbeat hands out nothing more until
// tasks are reported, and the task tells the client how long its source
// stays pinned.
TEST_F(ExternalPoolWritebackTest, HeartbeatKeepsOneBatchInFlight) {
    StartService(/*max_tasks_per_heartbeat=*/2);
    for (int i = 0; i < 5; ++i) {
        PutObject("wb-batch-" + std::to_string(i));
    }
    EXPECT_EQ(Pending(), 5u);

    auto first = Heartbeat();
    ASSERT_EQ(first.size(), 2u);
    EXPECT_EQ(Pending(), 3u);
    EXPECT_EQ(InFlight(), 2u);
    for (const auto& task : first) {
        EXPECT_EQ(task.timeout_ms, 1000u);
    }
    // Still two in flight: nothing more until one is reported.
    EXPECT_TRUE(Heartbeat().empty());

    Notify(first[0], true, "");
    const std::string landed_key = first[0].key;
    EXPECT_EQ(InFlight(), 1u);
    auto second = Heartbeat();
    ASSERT_EQ(second.size(), 1u);
    EXPECT_EQ(Pending(), 2u);
    EXPECT_EQ(InFlight(), 2u);
    EXPECT_NE(second[0].token, first[0].token);
    EXPECT_NE(second[0].token, first[1].token);

    // Client offboarding aborts the rest: first attempts keep DRAM and mark
    // the single retry due.
    peer->AbortExternalPoolClientTasksForTesting(client_id);
    EXPECT_EQ(Pending(), 0u);
    EXPECT_EQ(InFlight(), 0u);
    for (int i = 0; i < 5; ++i) {
        const std::string key = "wb-batch-" + std::to_string(i);
        EXPECT_TRUE(ObjectValid(key)) << key;
        EXPECT_EQ(MemoryReplicas(key), 1u) << key;
        EXPECT_EQ(MemoryReplicaRefcnt(key), 0) << key;
        // The landed one stays landed; the other four are retry candidates.
        const auto expected = key == landed_key
                                  ? route::ExternalWritebackState::kLanded
                                  : route::ExternalWritebackState::kRetryDue;
        EXPECT_EQ(WritebackState(key), expected) << key;
    }
}

}  // namespace
}  // namespace testing
}  // namespace mooncake
