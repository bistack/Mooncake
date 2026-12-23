#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "config/external_pool_config.h"
#include "types.h"

namespace mooncake {

// Result of one external pool operation. code == ErrorCode::OK means success.
struct ExternalPoolStatus {
    ErrorCode code = ErrorCode::OK;
    std::string message;

    bool ok() const { return code == ErrorCode::OK; }
    static ExternalPoolStatus Ok() { return {}; }
    static ExternalPoolStatus Error(ErrorCode code, std::string message) {
        return ExternalPoolStatus{code, std::move(message)};
    }
};

// Per-item outcome of one batch external pool read.
struct ExternalPoolGetResult {
    ErrorCode code = ErrorCode::OK;  // OK, OBJECT_NOT_FOUND, or a layer error
};

// Backend-neutral interface Mooncake uses to talk to an external NVMe pool.
// Keys are (tenant_id, key) pairs; slices describe a contiguous object as the
// ordered concatenation of the caller's memory slices.
//
// The read path is batch-only: metadata lookup is one ExistsBatch call for a
// whole read, data fetch is one GetBatch call for all keys that resolved to
// the external pool.
class ExternalPoolBackend {
   public:
    virtual ~ExternalPoolBackend() = default;

    virtual const std::string& name() const = 0;

    // One batch metadata query. *exists is resized to keys.size(); entries are
    // 1 (present) or 0 (missing) when the batch status is OK.
    virtual ExternalPoolStatus ExistsBatch(const std::string& tenant_id,
                                           const std::vector<std::string>& keys,
                                           std::vector<int32_t>* exists) = 0;

    virtual ExternalPoolStatus Put(const std::string& tenant_id,
                                   const std::string& key,
                                   const std::vector<Slice>& slices) = 0;

    // One batch data read. results is resized to keys.size(). Each key's
    // slices are sized by the caller to the complete object length.
    virtual ExternalPoolStatus GetBatch(
        const std::string& tenant_id, const std::vector<std::string>& keys,
        const std::vector<std::vector<Slice>>& slices,
        std::vector<ExternalPoolGetResult>* results) = 0;
};

// Loads a plugin shared library through the C ABI in nvme_pool_plugin.h
// (dlopen + dlsym(MOONCAKE_NVME_POOL_ENTRY_SYMBOL)). Returns nullptr and sets
// *error on any failure: missing file, missing symbol, incomplete API table,
// or a failing open(). The plugin library stays mapped for the process
// lifetime.
std::shared_ptr<ExternalPoolBackend> CreateDynamicExternalPoolBackend(
    const ExternalPoolConfig& config, std::string* error);

}  // namespace mooncake
