#include "external_pool_backend.h"

#include <dlfcn.h>

#include <cstring>
#include <utility>

#include "nvme_pool_plugin.h"

namespace mooncake {
namespace {

ExternalPoolStatus MapPluginStatus(mooncake_nvme_pool_status_t status,
                                   std::string message) {
    ErrorCode code = ErrorCode::INTERNAL_ERROR;
    switch (status) {
        case MOONCAKE_NVME_POOL_OK:
            code = ErrorCode::OK;
            break;
        case MOONCAKE_NVME_POOL_NOT_FOUND:
            code = ErrorCode::OBJECT_NOT_FOUND;
            break;
        case MOONCAKE_NVME_POOL_ALREADY_EXISTS:
            code = ErrorCode::OBJECT_ALREADY_EXISTS;
            break;
        case MOONCAKE_NVME_POOL_INVALID_ARGUMENT:
            code = ErrorCode::INVALID_PARAMS;
            break;
        case MOONCAKE_NVME_POOL_IO_ERROR:
        case MOONCAKE_NVME_POOL_CORRUPTION:
        case MOONCAKE_NVME_POOL_ABORTED:
        case MOONCAKE_NVME_POOL_INTERNAL:
            code = ErrorCode::INTERNAL_ERROR;
            break;
        case MOONCAKE_NVME_POOL_NO_SPACE:
            code = ErrorCode::BUFFER_OVERFLOW;
            break;
        case MOONCAKE_NVME_POOL_UNAVAILABLE:
            code = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            break;
        case MOONCAKE_NVME_POOL_NOT_SUPPORTED:
            code = ErrorCode::NOT_SUPPORTED;
            break;
        case MOONCAKE_NVME_POOL_TIMEOUT:
            code = ErrorCode::RPC_TIMEOUT;
            break;
        default:
            code = ErrorCode::INTERNAL_ERROR;
            break;
    }
    return ExternalPoolStatus{code, std::move(message)};
}

class DynamicExternalPoolBackend final : public ExternalPoolBackend {
   public:
    static std::shared_ptr<DynamicExternalPoolBackend> Open(
        const ExternalPoolConfig& config, std::string* error) {
        if (config.library_path.empty()) {
            *error = "external pool library path is empty";
            return nullptr;
        }
        void* library = dlopen(config.library_path.c_str(),
                               RTLD_NOW | RTLD_LOCAL);
        if (library == nullptr) {
            const char* detail = dlerror();
            *error = "dlopen(" + config.library_path +
                     ") failed: " + (detail ? detail : "unknown error");
            return nullptr;
        }
        dlerror();
        void* symbol =
            dlsym(library, MOONCAKE_NVME_POOL_ENTRY_SYMBOL);
        const char* symbol_error = dlerror();
        if (symbol_error != nullptr || symbol == nullptr) {
            *error = "dlsym(" + std::string(MOONCAKE_NVME_POOL_ENTRY_SYMBOL) +
                     ") failed in " + config.library_path + ": " +
                     (symbol_error ? symbol_error : "missing symbol");
            dlclose(library);
            return nullptr;
        }
        using GetApiFn = mooncake_nvme_pool_get_api_fn;
        const auto get_api = reinterpret_cast<GetApiFn>(symbol);
        const mooncake_nvme_pool_api_t* api = get_api();
        if (api == nullptr) {
            *error = "plugin " + config.library_path +
                     " returned a null API table";
            dlclose(library);
            return nullptr;
        }
        if (api->struct_size < sizeof(mooncake_nvme_pool_api_t) ||
            api->open == nullptr || api->close == nullptr ||
            api->put == nullptr || api->exists_batch == nullptr ||
            api->get_batch == nullptr || api->remove == nullptr) {
            *error = "plugin API table is incomplete (struct_size=" +
                     std::to_string(api->struct_size) + ")";
            dlclose(library);
            return nullptr;
        }

        mooncake_nvme_pool_config_t plugin_config{};
        plugin_config.struct_size = sizeof(plugin_config);
        plugin_config.name =
            config.name.empty() ? nullptr : config.name.c_str();
        plugin_config.params_json =
            config.params_json.empty() ? nullptr : config.params_json.c_str();
        mooncake_nvme_pool_t* handle = nullptr;
        char* errmsg = nullptr;
        const auto status =
            api->open(&plugin_config, &handle, &errmsg);
        std::string message = TakeError(api, errmsg);
        if (status != MOONCAKE_NVME_POOL_OK || handle == nullptr) {
            *error = "plugin open failed: " + message +
                     " (status=" + std::to_string(status) + ")";
            dlclose(library);
            return nullptr;
        }
        std::string name = config.name;
        if (name.empty() && api->backend_name != nullptr) {
            if (const char* reported = api->backend_name()) {
                name = reported;
            }
        }
        if (name.empty()) {
            name = config.library_path;
        }
        return std::shared_ptr<DynamicExternalPoolBackend>(
            new DynamicExternalPoolBackend(library, api, handle,
                                          std::move(name)));
    }

    ~DynamicExternalPoolBackend() override {
        if (api_ != nullptr && handle_ != nullptr) {
            api_->close(handle_);
            handle_ = nullptr;
        }
        // Intentionally keep the plugin library mapped for the process
        // lifetime. Plugins may embed RPC runtimes or background threads
        // whose teardown is not guaranteed to be synchronous with close(),
        // and dlclose() could unmap code those threads still reference.
        library_ = nullptr;
    }

    const std::string& name() const override { return name_; }

    ExternalPoolStatus ExistsBatch(
        const std::string& tenant_id, const std::vector<std::string>& keys,
        std::vector<int32_t>* exists) override {
        if (exists == nullptr) {
            return ExternalPoolStatus::Error(ErrorCode::INVALID_PARAMS,
                                             "exists output is null");
        }
        exists->assign(keys.size(), 0);
        if (keys.empty()) {
            return ExternalPoolStatus::Ok();
        }
        std::vector<const char*> key_ptrs;
        key_ptrs.reserve(keys.size());
        for (const auto& key : keys) {
            key_ptrs.push_back(key.c_str());
        }
        char* errmsg = nullptr;
        const auto status = api_->exists_batch(
            handle_, tenant_id.c_str(), key_ptrs.data(), key_ptrs.size(),
            exists->data(), &errmsg);
        return MapPluginStatus(status, TakeError(api_, errmsg));
    }

    ExternalPoolStatus Put(const std::string& tenant_id,
                           const std::string& key,
                           const std::vector<Slice>& slices) override {
        std::vector<mooncake_nvme_pool_slice_t> plugin_slices;
        plugin_slices.reserve(slices.size());
        for (const auto& slice : slices) {
            plugin_slices.push_back(
                mooncake_nvme_pool_slice_t{slice.ptr, slice.size});
        }
        char* errmsg = nullptr;
        const auto status = api_->put(
            handle_, tenant_id.c_str(), key.c_str(), plugin_slices.data(),
            plugin_slices.size(), &errmsg);
        return MapPluginStatus(status, TakeError(api_, errmsg));
    }

    ExternalPoolStatus GetBatch(
        const std::string& tenant_id, const std::vector<std::string>& keys,
        const std::vector<std::vector<Slice>>& slices,
        std::vector<ExternalPoolGetResult>* results) override {
        if (results == nullptr || slices.size() != keys.size()) {
            return ExternalPoolStatus::Error(
                ErrorCode::INVALID_PARAMS,
                "get_batch requires one slice list per key");
        }
        results->assign(keys.size(), ExternalPoolGetResult{});
        if (keys.empty()) {
            return ExternalPoolStatus::Ok();
        }
        // Keep the per-item slice arrays alive until the plugin call returns.
        std::vector<std::vector<mooncake_nvme_pool_mutable_slice_t>>
            item_slices(keys.size());
        std::vector<mooncake_nvme_pool_get_item_t> items(keys.size());
        std::vector<mooncake_nvme_pool_get_result_t> plugin_results(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            item_slices[i].reserve(slices[i].size());
            for (const auto& slice : slices[i]) {
                item_slices[i].push_back(
                    mooncake_nvme_pool_mutable_slice_t{slice.ptr, slice.size});
            }
            items[i].key = keys[i].c_str();
            items[i].slices = item_slices[i].data();
            items[i].slice_count = item_slices[i].size();
        }
        char* errmsg = nullptr;
        const auto status = api_->get_batch(
            handle_, tenant_id.c_str(), items.data(), items.size(),
            plugin_results.data(), &errmsg);
        auto result = MapPluginStatus(status, TakeError(api_, errmsg));
        if (!result.ok()) {
            return result;
        }
        for (size_t i = 0; i < keys.size(); ++i) {
            (*results)[i].code =
                MapPluginStatus(plugin_results[i].status, {}).code;
            (*results)[i].bytes_read = plugin_results[i].bytes_read;
        }
        return ExternalPoolStatus::Ok();
    }

   private:
    DynamicExternalPoolBackend(void* library,
                               const mooncake_nvme_pool_api_t* api,
                               mooncake_nvme_pool_t* handle, std::string name)
        : library_(library), api_(api), handle_(handle), name_(std::move(name)) {}

    static std::string TakeError(const mooncake_nvme_pool_api_t* api,
                                 char* errmsg) {
        if (errmsg == nullptr) {
            return {};
        }
        std::string message(errmsg);
        if (api->free_errmsg != nullptr) {
            api->free_errmsg(errmsg);
        }
        return message;
    }

    void* library_ = nullptr;
    const mooncake_nvme_pool_api_t* api_ = nullptr;
    mooncake_nvme_pool_t* handle_ = nullptr;
    std::string name_;
};

}  // namespace

std::shared_ptr<ExternalPoolBackend> CreateDynamicExternalPoolBackend(
    const ExternalPoolConfig& config, std::string* error) {
    std::string local_error;
    auto backend = DynamicExternalPoolBackend::Open(
        config, error != nullptr ? error : &local_error);
    return backend;
}

}  // namespace mooncake
