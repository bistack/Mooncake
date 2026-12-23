#pragma once

// C ABI between the Mooncake store client and an external NVMe-pool client
// library (the "NVMe pool plugin").
//
// Mooncake never links the NVMe pool at build time. At runtime the store
// client dlopen()s the path in MOONCAKE_NVME_POOL_LIB, resolves the entry
// symbol below and calls the returned function table.
//
// ABI contract (single, unversioned ABI):
//   const mooncake_nvme_pool_api_t* mooncake_nvme_pool_get_api(void);
//   * The entry symbol must be exported with C linkage.
//   * Returns a pointer to the plugin's static function table, or NULL on
//     failure. The table is owned by the plugin and must stay valid until
//     process exit.
//   * table->struct_size must be >= sizeof(mooncake_nvme_pool_api_t) and every
//     required function pointer must be non-NULL.
//   * The read path is batch-only: metadata lookup is exists_batch and data
//     fetch is get_batch. There are no single-key exists/get entry points.
//
// Object key convention: (tenant_id, key) is an opaque UTF-8 pair. The
// plugin is responsible for mapping the pair to its physical storage key.
// Mooncake uses the default tenant id "default".
//
// Semantics:
//   * put: store the ordered concatenation of slices as one object and make
//     it durable before returning OK. Replacing an existing object is allowed
//     and must succeed (idempotent writeback retries).
//   * exists_batch: one batch call for all keys. *out_exists has one entry
//     per key: 1 when the object exists, 0 otherwise. A non-OK return status
//     means the whole batch failed; the output entries are undefined.
//   * get_batch: one batch call for all items. Each item names a key and the
//     destination slices whose ordered concatenation receives the complete
//     object. out_results has one entry per item: status OK with bytes_read,
//     or NOT_FOUND for a missing object / length mismatch, or a per-item
//     error. A non-OK return status means the whole batch failed. The caller
//     sizes slices to the object length.
//   * remove: best-effort delete; plugins without delete support return
//     MOONCAKE_NVME_POOL_NOT_SUPPORTED.
//   * errmsg: every call that returns a non-OK status may set *errmsg to a
//     NUL-terminated plugin-allocated string; the caller frees it with
//     free_errmsg (or frees nothing when the function pointer is NULL).
//
// All functions are thread-safe for a single handle after open returns.

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define MOONCAKE_NVME_POOL_ENTRY_SYMBOL "mooncake_nvme_pool_get_api"

typedef enum mooncake_nvme_pool_status {
    MOONCAKE_NVME_POOL_OK = 0,
    MOONCAKE_NVME_POOL_NOT_FOUND = 1,
    MOONCAKE_NVME_POOL_ALREADY_EXISTS = 2,
    MOONCAKE_NVME_POOL_INVALID_ARGUMENT = 3,
    MOONCAKE_NVME_POOL_IO_ERROR = 4,
    MOONCAKE_NVME_POOL_CORRUPTION = 5,
    MOONCAKE_NVME_POOL_NO_SPACE = 6,
    MOONCAKE_NVME_POOL_UNAVAILABLE = 7,
    MOONCAKE_NVME_POOL_NOT_SUPPORTED = 8,
    MOONCAKE_NVME_POOL_ABORTED = 9,
    MOONCAKE_NVME_POOL_TIMEOUT = 10,
    MOONCAKE_NVME_POOL_INTERNAL = 11
} mooncake_nvme_pool_status_t;

typedef struct mooncake_nvme_pool_handle mooncake_nvme_pool_t;

typedef struct mooncake_nvme_pool_slice {
    const void* data;
    size_t len;
} mooncake_nvme_pool_slice_t;

typedef struct mooncake_nvme_pool_mutable_slice {
    void* data;
    size_t len;
} mooncake_nvme_pool_mutable_slice_t;

typedef struct mooncake_nvme_pool_get_item {
    const char* key;
    mooncake_nvme_pool_mutable_slice_t* slices;
    size_t slice_count;
} mooncake_nvme_pool_get_item_t;

typedef struct mooncake_nvme_pool_get_result {
    mooncake_nvme_pool_status_t status;
    uint64_t bytes_read;
} mooncake_nvme_pool_get_result_t;

typedef struct mooncake_nvme_pool_config {
    uint32_t struct_size;
    // Optional display name for logs (may be NULL).
    const char* name;
    // Optional plugin configuration JSON string (may be NULL or "").
    const char* params_json;
} mooncake_nvme_pool_config_t;

typedef struct mooncake_nvme_pool_api {
    uint32_t struct_size;
    const char* (*backend_name)(void);
    mooncake_nvme_pool_status_t (*open)(
        const mooncake_nvme_pool_config_t* config,
        mooncake_nvme_pool_t** out_handle, char** errmsg);
    void (*close)(mooncake_nvme_pool_t* handle);
    mooncake_nvme_pool_status_t (*put)(mooncake_nvme_pool_t* handle,
                                       const char* tenant_id, const char* key,
                                       const mooncake_nvme_pool_slice_t* slices,
                                       size_t slice_count, char** errmsg);
    mooncake_nvme_pool_status_t (*exists_batch)(mooncake_nvme_pool_t* handle,
                                                const char* tenant_id,
                                                const char* const* keys,
                                                size_t key_count,
                                                int32_t* out_exists,
                                                char** errmsg);
    mooncake_nvme_pool_status_t (*get_batch)(
        mooncake_nvme_pool_t* handle, const char* tenant_id,
        const mooncake_nvme_pool_get_item_t* items, size_t item_count,
        mooncake_nvme_pool_get_result_t* out_results, char** errmsg);
    mooncake_nvme_pool_status_t (*remove)(mooncake_nvme_pool_t* handle,
                                          const char* tenant_id,
                                          const char* key, char** errmsg);
    void (*free_errmsg)(char* errmsg);
} mooncake_nvme_pool_api_t;

typedef const mooncake_nvme_pool_api_t* (*mooncake_nvme_pool_get_api_fn)(void);

const mooncake_nvme_pool_api_t* mooncake_nvme_pool_get_api(void);

#ifdef __cplusplus
}
#endif
