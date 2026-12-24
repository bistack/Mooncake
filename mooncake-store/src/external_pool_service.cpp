#include <algorithm>
#include <chrono>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "master_service.h"

namespace mooncake {
namespace {
void ClearExternalTask(ObjectMetadata& metadata, route::ObjectState& state) {
    if (auto* source =
            metadata.GetReplicaByID(state.offloading_task->source_id)) {
        source->dec_refcnt();
    }
    state.offloading_task.reset();
}
}  // namespace

std::optional<MasterService::ExternalPoolReplicaInfo>
MasterService::GetExternalPoolReplica(const std::string& key,
                                      const TenantId& tenant_id) const {
    if (!external_pool_config_.enabled) {
        return std::nullopt;
    }
    std::lock_guard lock(external_pool_replicas_mutex_);
    const auto tenant =
        external_pool_replicas_.find(ResolveRequestTenantId(tenant_id));
    if (tenant == external_pool_replicas_.end()) {
        return std::nullopt;
    }
    const auto replica = tenant->second.find(key);
    if (replica == tenant->second.end()) {
        return std::nullopt;
    }
    return replica->second;
}

void MasterService::ForgetExternalPoolReplica(const TenantId& tenant_id,
                                              const std::string& key) {
    if (!external_pool_config_.enabled) {
        return;
    }
    std::lock_guard lock(external_pool_replicas_mutex_);
    const auto tenant = external_pool_replicas_.find(tenant_id);
    if (tenant != external_pool_replicas_.end()) {
        tenant->second.erase(key);
    }
}

auto MasterService::ExternalPoolHeartbeat(const UUID& client_id)
    -> tl::expected<std::vector<ExternalWritebackTask>, ErrorCode> {
    if (!external_pool_config_.enabled) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    // MountSegment creates the serving record before ReMountSegment
    // acknowledges the client in ok_client_. Follow the release lock order.
    const auto record = FindClientRecord(client_id);
    auto guard = record ? record->TryAcquireServingGuard() : std::nullopt;
    if (!guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    return external_pool_dispatcher_.TakePending(
        client_id, external_pool_config_.max_tasks_per_heartbeat,
        external_pool_config_.max_tasks_per_heartbeat,
        std::chrono::system_clock::now(),
        std::chrono::milliseconds(external_pool_config_.task_timeout_ms));
}

void MasterService::AbortExternalPoolClientTasksLocked(const UUID& client_id) {
    const auto dropped = external_pool_dispatcher_.TakeAllTasks(client_id);
    for (const auto& task : dropped) {
        const TenantId tenant_id = enable_multi_tenants_
                                       ? TenantId(task.tenant_id)
                                       : TenantId::Default();
        AbortExternalPoolTask(MakeObjectIdentity(task.key, tenant_id),
                              task.token);
    }
}

void MasterService::AbortExternalPoolTask(const ObjectIdentity& object_id,
                                          uint64_t token) {
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return;
    }
    auto& state = accessor.GetState();
    auto& task = state.offloading_task;
    if (!task || task->token != token) {
        return;
    }
    if (state.external_writeback_state() ==
        route::ExternalWritebackState::kRetryActive) {
        // The single retry ended without a usable result: fall back to
        // releasing the source DRAM replica and its pin.
        const ReplicaID source_id = task->source_id;
        const size_t erased =
            ReleaseExternalPoolSourceLocked(accessor, object_id, source_id);
        LOG(WARNING) << "external_pool_writeback_retry_unreported key="
                     << object_id.user_key << ", token=" << token
                     << ", erased_replicas=" << erased;
        return;
    }
    // First attempt ended without success: release the pin so the object is
    // evictable again, keep DRAM and record that the single retry is due.
    ClearExternalTask(accessor.Get(), state);
    state.SetExternalWritebackState(route::ExternalWritebackState::kRetryDue);
    LOG(WARNING) << "external_pool_writeback_unreported key="
                 << object_id.user_key << ", token=" << token
                 << ", retry_due=1";
}

size_t MasterService::ReleaseExternalPoolSourceLocked(
    MetadataAccessorRW& accessor, const ObjectIdentity& object_id,
    ReplicaID source_id) {
    auto& state = accessor.GetState();
    ClearExternalTask(accessor.Get(), state);
    // A remaining replica of the same object starts with a fresh writeback
    // budget if it is later evicted.
    state.SetExternalWritebackState(route::ExternalWritebackState::kNone);
    // No queued or in-flight task may still reference the source DRAM being
    // released (or the metadata being erased).
    external_pool_dispatcher_.CancelTasksForObject(object_id.tenant_id.value(),
                                                   object_id.user_key);
    auto& metadata = accessor.Get();
    const size_t erased = EraseReplicasWithCacheTotalAccounting(
        metadata, [source_id](const Replica& replica) {
            return replica.id() == source_id;
        });
    if (!metadata.IsValid()) {
        // Last DRAM replica is gone.
        accessor.Erase(EraseMode::kFull);
    }
    return erased;
}

void MasterService::ReapExpiredExternalPoolTasks(
    std::chrono::system_clock::time_point now) {
    if (!external_pool_config_.enabled) {
        return;
    }
    const auto expired = external_pool_dispatcher_.ReapExpired(now);
    if (expired.empty()) {
        return;
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Unreported past their deadline: the same rule as an aborted task.
    for (const auto& task : expired) {
        const TenantId tenant_id = enable_multi_tenants_
                                       ? TenantId(task.tenant_id)
                                       : TenantId::Default();
        AbortExternalPoolTask(MakeObjectIdentity(task.key, tenant_id),
                              task.token);
    }
}

tl::expected<uint64_t, ErrorCode> MasterService::PushExternalPoolWriteback(
    const ObjectIdentity& object_id, Replica& replica,
    route::ObjectState& state, std::vector<UUID>* mirror_clients, bool eager) {
    const auto segment_names = replica.get_segment_names();
    if (segment_names.size() != 1 || !segment_names.front()) {
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
    }
    const auto& segment_name = *segment_names.front();
    const auto source_session = replica.getClientLiveness();
    if (!source_session || !source_session->IsServing()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    Replica::Descriptor source_descriptor;
    if (!TryGetReadableReplicaDescriptor(replica, source_descriptor) ||
        !source_descriptor.is_memory_replica()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto& buffer =
        source_descriptor.get_memory_descriptor().buffer_descriptor;
    if (buffer.size_ == 0 || buffer.buffer_address_ == 0) {
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
    }
    auto access = segment_manager_.getSegmentAccess();
    UUID owner;
    std::vector<Segment> segments;
    if (access.GetClientIdBySegmentName(segment_name, owner) != ErrorCode::OK ||
        access.GetClientSegments(owner, segments) != ErrorCode::OK) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    const auto found =
        std::find_if(segments.begin(), segments.end(), [&](const Segment& s) {
            return s.name == segment_name && buffer.buffer_address_ >= s.base &&
                   buffer.buffer_address_ - s.base < s.size;
        });
    if (found == segments.end()) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    route::ExternalWritebackState next_state;
    switch (state.external_writeback_state()) {
        case route::ExternalWritebackState::kNone:
            next_state = eager ? route::ExternalWritebackState::kEagerActive
                               : route::ExternalWritebackState::kFirstActive;
            break;
        case route::ExternalWritebackState::kRetryDue:
            next_state = route::ExternalWritebackState::kRetryActive;
            break;
        case route::ExternalWritebackState::kFirstActive:
        case route::ExternalWritebackState::kRetryActive:
        default:
            LOG(ERROR) << "external_pool_writeback_rejected: duplicate task "
                          "key="
                       << object_id.user_key << ", segment=" << segment_name;
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const Segment& segment = *found;
    const uintptr_t address = buffer.buffer_address_;
    if (segment.base == 0 || address < segment.base ||
        address - segment.base > segment.size ||
        buffer.size_ > segment.size - (address - segment.base)) {
        LOG(WARNING) << "external_pool_writeback: replica address outside "
                        "segment: key="
                     << object_id.user_key << ", segment=" << segment_name
                     << ", address=" << address << ", base=" << segment.base
                     << ", size=" << buffer.size_;
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
    }
    ExternalWritebackTask task;
    task.tenant_id = object_id.tenant_id.value();
    task.key = object_id.user_key;
    task.segment_name = segment_name;
    task.offset = static_cast<uint64_t>(address - segment.base);
    task.length = buffer.size_;
    const auto token = external_pool_dispatcher_.Enqueue(
        owner, std::move(task), std::chrono::system_clock::now(),
        std::chrono::milliseconds(external_pool_config_.task_timeout_ms));
    if (!token) {
        return tl::make_unexpected(ErrorCode::KEYS_ULTRA_LIMIT);
    }
    state.SetExternalWritebackState(next_state);
    mirror_clients->push_back(owner);
    return *token;
}

auto MasterService::NotifyExternalPoolWriteback(
    const UUID& client_id, const std::vector<ExternalWritebackResult>& results)
    -> tl::expected<void, ErrorCode> {
    if (!external_pool_config_.enabled) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const auto record = FindClientRecord(client_id);
    auto guard = record ? record->TryAcquireRetainingGuard() : std::nullopt;
    if (!guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    for (const auto& result : results) {
        const TenantId tenant_id = enable_multi_tenants_
                                       ? TenantId(result.tenant_id)
                                       : TenantId::Default();
        const auto object_id = MakeObjectIdentity(result.key, tenant_id);
        MetadataAccessorRW accessor(this, object_id);
        if (!accessor.Exists()) {
            continue;
        }
        auto& state = accessor.GetState();
        auto& task = state.offloading_task;
        if (!task || task->token == 0 || task->token != result.token) {
            continue;
        }
        if (std::find(task->mirror_clients.begin(), task->mirror_clients.end(),
                      client_id) == task->mirror_clients.end()) {
            LOG(WARNING) << "external_pool_writeback_rejected_reporter "
                            "key="
                         << result.key << ", token=" << result.token
                         << ", client_id=" << client_id;
            continue;
        }
        // Record only a dispatched write whose token and owner match the
        // current object. Keep the existing writeback state transitions.
        const auto size =
            external_pool_dispatcher_.Acknowledge(client_id, result.token);
        if (size && result.success) {
            std::lock_guard lock(external_pool_replicas_mutex_);
            external_pool_replicas_[object_id.tenant_id].insert_or_assign(
                object_id.user_key,
                ExternalPoolReplicaInfo{*size, result.token});
        }
        const auto phase = state.external_writeback_state();
        if (phase == route::ExternalWritebackState::kRetryActive) {
            // The single retry: success or failure, the source DRAM goes.
            const ReplicaID source_id = task->source_id;
            const size_t erased =
                ReleaseExternalPoolSourceLocked(accessor, object_id, source_id);
            if (result.success) {
                LOG(INFO) << "external_pool_writeback_landed client_id="
                          << client_id << ", key=" << result.key
                          << ", erased_replicas=" << erased;
            } else {
                LOG(WARNING)
                    << "external_pool_writeback_retry_failed_releasing_dram "
                       "client_id="
                    << client_id << ", key=" << result.key
                    << ", error=" << result.error
                    << ", erased_replicas=" << erased;
            }
            continue;
        }
        if (!result.success) {
            // First attempt failed: keep the DRAM replica (writeback failure
            // must not delete source data) and schedule the single retry on
            // the next eviction.
            ClearExternalTask(accessor.Get(), state);
            state.SetExternalWritebackState(
                route::ExternalWritebackState::kRetryDue);
            LOG(WARNING) << "external_pool_writeback_failed client_id="
                         << client_id << ", key=" << result.key
                         << ", error=" << result.error << ", retry_due=1";
            continue;
        }
        if (phase == route::ExternalWritebackState::kEagerActive) {
            // Queued at PutEnd and landed: the DRAM replica stays as the fast
            // tier. Eviction drops it later without another writeback.
            ClearExternalTask(accessor.Get(), state);
            state.SetExternalWritebackState(
                route::ExternalWritebackState::kLanded);
            LOG(INFO) << "external_pool_writeback_landed client_id="
                      << client_id << ", key=" << result.key << ", kept_dram=1";
            continue;
        }
        const ReplicaID source_id = task->source_id;
        const size_t erased =
            ReleaseExternalPoolSourceLocked(accessor, object_id, source_id);
        LOG(INFO) << "external_pool_writeback_landed client_id=" << client_id
                  << ", key=" << result.key << ", erased_replicas=" << erased;
    }
    return {};
}

}  // namespace mooncake
