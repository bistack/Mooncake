#pragma once

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>

namespace mooncake {

// Configuration for the optional external NVMe pool integration.
//
// Master side (environment variables so the master binary needs no new flags):
//   MOONCAKE_EXTERNAL_POOL_ENABLED=1   enable eager writeback: every object is
//                                      queued at its PutEnd and delivered to
//                                      its store client by the Ping heartbeat
//   MOONCAKE_EXTERNAL_POOL_MAX_TASKS   tasks handed to one client per
//                                      heartbeat, and the most it holds in
//                                      flight (default 16)
//   MOONCAKE_EXTERNAL_POOL_QUEUE_LIMIT per-client pending task limit (default
//   4096) MOONCAKE_EXTERNAL_POOL_TASK_TIMEOUT_MS how long a queued or
//   dispatched
//                                      writeback may stay unreported before
//                                      the master treats it as unreported: a
//                                      first attempt keeps DRAM and schedules
//                                      the one retry, the retry releases it
//                                      (default 30000)
//
// Client side (environment variables):
//   MOONCAKE_NVME_POOL_LIB             path of the plugin shared library
//   MOONCAKE_NVME_POOL_PARAMS          plugin params JSON string
//   MOONCAKE_NVME_POOL_PARAMS_FILE     path to a file holding the params JSON
//   MOONCAKE_NVME_POOL_NAME            optional display name for logs
//   MOONCAKE_NVME_POOL_HEARTBEAT_MS    how often an idle writeback worker
//                                      asks the master for tasks (default 100)
//   MOONCAKE_EXTERNAL_POOL_STAGE_BUFFERS
//       pinned device-readback staging slots preallocated per client at
//       startup as one contiguous pinned slab (default 24; 0 disables
//       preallocation)
//   MOONCAKE_EXTERNAL_POOL_STAGE_BUFFER_BYTES
//       payload bytes per preallocated staging slot (default 6291456 = 6 MiB;
//       0 disables preallocation). Every slot also reserves 64 bytes before
//       its payload for the page header so a plugin that supports RDMA direct
//       read can write into the slab without an intermediate copy.
struct ExternalPoolConfig {
    bool enabled = false;
    std::string library_path;
    std::string params_json;
    std::string name;
    size_t max_tasks_per_heartbeat = 16;
    size_t max_pending_tasks = 4096;
    uint64_t heartbeat_interval_ms = 100;
    // External writeback task timeout: once a task has been queued (or
    // dispatched) for this long without a reported result, the master treats
    // it as an unreported failure: the first attempt keeps DRAM and schedules
    // one retry on the next eviction; the retry releases the DRAM.
    uint64_t task_timeout_ms = 30000;
    // Device-readback staging slab preallocated at client startup so the
    // request path only reuses preallocated pinned slots (never allocates on
    // its first call) and the whole slab can be registered as an RDMA direct
    // read pool. Sized to cover 23 keys / ~124.7 MB per client.
    size_t stage_prealloc_buffers = 24;
    size_t stage_prealloc_buffer_bytes = 6 * 1024 * 1024;

    static ExternalPoolConfig FromEnvironment() {
        ExternalPoolConfig config;
        if (const char* value = std::getenv("MOONCAKE_EXTERNAL_POOL_ENABLED")) {
            const std::string text(value);
            config.enabled =
                (text == "1" || text == "true" || text == "TRUE" ||
                 text == "on" || text == "ON");
        }
        if (const char* value = std::getenv("MOONCAKE_NVME_POOL_LIB")) {
            config.library_path = value;
        }
        if (const char* value = std::getenv("MOONCAKE_NVME_POOL_PARAMS")) {
            config.params_json = value;
        }
        if (const char* path = std::getenv("MOONCAKE_NVME_POOL_PARAMS_FILE")) {
            std::ifstream input(path);
            if (input) {
                std::ostringstream buffer;
                buffer << input.rdbuf();
                if (!buffer.str().empty()) {
                    config.params_json = buffer.str();
                }
            }
        }
        if (const char* value = std::getenv("MOONCAKE_NVME_POOL_NAME")) {
            config.name = value;
        }
        ParseUint64Env("MOONCAKE_EXTERNAL_POOL_MAX_TASKS",
                       &config.max_tasks_per_heartbeat);
        ParseUint64Env("MOONCAKE_EXTERNAL_POOL_QUEUE_LIMIT",
                       &config.max_pending_tasks);
        ParseUint64Env("MOONCAKE_NVME_POOL_HEARTBEAT_MS",
                       &config.heartbeat_interval_ms);
        ParseUint64Env("MOONCAKE_EXTERNAL_POOL_TASK_TIMEOUT_MS",
                       &config.task_timeout_ms);
        ParseUint64Env("MOONCAKE_EXTERNAL_POOL_STAGE_BUFFERS",
                       &config.stage_prealloc_buffers);
        ParseUint64Env("MOONCAKE_EXTERNAL_POOL_STAGE_BUFFER_BYTES",
                       &config.stage_prealloc_buffer_bytes);
        if (config.max_tasks_per_heartbeat == 0) {
            config.max_tasks_per_heartbeat = 1;
        }
        if (config.max_pending_tasks == 0) {
            config.max_pending_tasks = 1;
        }
        if (config.heartbeat_interval_ms == 0) {
            config.heartbeat_interval_ms = 100;
        }
        if (config.task_timeout_ms == 0) {
            config.task_timeout_ms = 30000;
        }
        return config;
    }

   private:
    template <typename T>
    static void ParseUint64Env(const char* name, T* out) {
        if (const char* value = std::getenv(name)) {
            char* end = nullptr;
            const unsigned long long parsed = std::strtoull(value, &end, 10);
            if (end != value && end != nullptr && *end == '\0') {
                *out = static_cast<T>(parsed);
            }
        }
    }
};

}  // namespace mooncake
