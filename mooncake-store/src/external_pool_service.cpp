#include <algorithm>
#include <chrono>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "master_service.h"

namespace mooncake {

auto MasterService::ExternalPoolHeartbeat(const UUID& client_id,
                                     bool enable_offloading)
    -> tl::expected<std::vector<ExternalWritebackTask>, ErrorCode> {
    if (!external_pool_config_.enabled) {
        return std::vector<ExternalWritebackTask>{};
    }
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    if (enable_offloading) {
        return external_pool_dispatcher_.TakePending(
            client_id, external_pool_config_.max_tasks_per_heartbeat,
            std::chrono::system_clock::now(),
            std::chrono::milliseconds(external_pool_config_.task_timeout_ms));
    }
    // Offloading disabled: abort pending and in-flight tasks. A first attempt
    // keeps DRAM and schedules the one retry; a retry releases its source.
    AbortExternalPoolClientTasksLocked(client_id);
    return std::vector<ExternalWritebackTask>{};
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
    auto* task = state.offloading_task();
    if (task == nullptr || task->token != token) {
        return;
    }
    if (state.external_writeback_state() ==
        route::ExternalWritebackState::kRetryActive) {
        // The single retry ended without a usable result: fall back to
        // releasing the source DRAM replica and its pin.
        const ReplicaID source_id = task->source_id;
        const size_t erased = ReleaseExternalPoolSourceLocked(
            accessor, object_id, source_id);
        LOG(WARNING) << "external_pool_writeback_retry_unreported key="
                     << object_id.user_key << ", token=" << token
                     << ", erased_replicas=" << erased;
        return;
    }
    // First attempt ended without success: release the pin so the object is
    // evictable again, keep DRAM and record that the single retry is due.
    state.ClearOffloadingTask();
    state.SetExternalWritebackState(route::ExternalWritebackState::kRetryDue);
    LOG(WARNING) << "external_pool_writeback_unreported key="
                 << object_id.user_key << ", token=" << token
                 << ", retry_due=1";
}

size_t MasterService::ReleaseExternalPoolSourceLocked(
    MetadataAccessorRW& accessor, const ObjectIdentity& object_id,
    ReplicaID source_id) {
    auto& state = accessor.GetState();
    state.ClearOffloadingTask();
    // A remaining replica of the same object starts with a fresh writeback
    // budget if it is later evicted.
    state.SetExternalWritebackState(route::ExternalWritebackState::kNone);
    // No queued or in-flight task may still reference the source DRAM being
    // released (or the metadata being erased).
    external_pool_dispatcher_.CancelTasksForObject(object_id.tenant_id.value(),
                                                   object_id.user_key);
    auto& metadata = accessor.Get();
    const size_t erased = EraseReplicasWithCacheTotalAccounting(
        accessor, [source_id](const Replica& replica) {
            return replica.id() == source_id;
        });
    if (!metadata.IsValid()) {
        // Last DRAM replica is gone.
        accessor.Erase(EraseMode::kFull);
    }
    return erased;
}

size_t MasterService::ReapExpiredExternalPoolTasks(
    std::chrono::system_clock::time_point now) {
    if (!external_pool_config_.enabled) {
        return 0;
    }
    const auto expired = external_pool_dispatcher_.ReapExpired(now);
    if (expired.empty()) {
        return 0;
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    size_t handled = 0;
    for (const auto& entry : expired) {
        const auto& expired_task = entry.task;
        const TenantId tenant_id = enable_multi_tenants_
                                       ? TenantId(expired_task.tenant_id)
                                       : TenantId::Default();
        const auto object_id = MakeObjectIdentity(expired_task.key, tenant_id);
        MetadataAccessorRW accessor(this, object_id);
        if (!accessor.Exists()) {
            continue;
        }
        auto& state = accessor.GetState();
        auto* task = state.offloading_task();
        if (task == nullptr || task->token != expired_task.token) {
            continue;
        }
        if (state.external_writeback_state() ==
            route::ExternalWritebackState::kRetryActive) {
            // Fallback: the retry was never reported within its deadline, so
            // release the source replica and pin without waiting further.
            const ReplicaID source_id = task->source_id;
            const size_t erased = ReleaseExternalPoolSourceLocked(
                accessor, object_id, source_id);
            LOG(WARNING)
                << "external_pool_writeback_retry_unreported_releasing_dram "
                   "key="
                << expired_task.key << ", token=" << expired_task.token
                << ", dispatched=" << entry.dispatched
                << ", erased_replicas=" << erased;
        } else {
            // First attempt went unreported: keep DRAM, release the pin and
            // let the next eviction try once.
            state.ClearOffloadingTask();
            state.SetExternalWritebackState(
                route::ExternalWritebackState::kRetryDue);
            LOG(WARNING) << "external_pool_writeback_unreported key="
                         << expired_task.key << ", token=" << expired_task.token
                         << ", dispatched=" << entry.dispatched
                         << ", retry_due=1";
        }
        ++handled;
    }
    return handled;
}

tl::expected<uint64_t, ErrorCode> MasterService::PushExternalPoolWriteback(
    const ObjectIdentity& object_id, Replica& replica,
    route::ObjectState& state, std::vector<UUID>* mirror_clients) {
    const auto segment_names = replica.get_segment_names();
    if (segment_names.size() != 1 || !segment_names.front()) {
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
    }
    const auto& segment_name = *segment_names.front();
    const auto source_session = replica.getClientSession();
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
    auto read_access = segment_pool_.AcquireReadAccess();
    const MountedRegion* region = read_access.Catalog().FindPreferredByName(
        segment_name, RegionMedia::MEMORY);
    if (region == nullptr) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    route::ExternalWritebackState next_state;
    switch (state.external_writeback_state()) {
        case route::ExternalWritebackState::kNone:
            next_state = route::ExternalWritebackState::kFirstActive;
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
    const Segment& segment = region->segment;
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
    task.size = buffer.size_;
    task.segment_name = segment_name;
    task.offset = static_cast<uint64_t>(address - segment.base);
    task.length = buffer.size_;
    const auto token = external_pool_dispatcher_.Enqueue(
        region->client_id, std::move(task), std::chrono::system_clock::now(),
        std::chrono::milliseconds(external_pool_config_.task_timeout_ms));
    if (!token) {
        return tl::make_unexpected(ErrorCode::KEYS_ULTRA_LIMIT);
    }
    state.SetExternalWritebackState(next_state);
    if (mirror_clients != nullptr) {
        mirror_clients->push_back(region->client_id);
    }
    return *token;
}

auto MasterService::NotifyExternalPoolWriteback(
    const UUID& client_id, const std::vector<ExternalWritebackResult>& results)
    -> tl::expected<void, ErrorCode> {
    if (!external_pool_config_.enabled) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    for (const auto& result : results) {
        // The report ends the task's in-flight tracking whether or not the
        // object still matches: a late report for a stale token is ignored
        // below and never affects a later retry's token.
        external_pool_dispatcher_.Acknowledge(client_id, result.token);
        const TenantId tenant_id = enable_multi_tenants_
                                       ? TenantId(result.tenant_id)
                                       : TenantId::Default();
        const auto object_id = MakeObjectIdentity(result.key, tenant_id);
        MetadataAccessorRW accessor(this, object_id);
        if (!accessor.Exists()) {
            continue;
        }
        auto& state = accessor.GetState();
        auto* task = state.offloading_task();
        if (task == nullptr || task->token == 0 ||
            task->token != result.token) {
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
        const auto phase = state.external_writeback_state();
        if (phase == route::ExternalWritebackState::kRetryActive) {
            // The single retry: success or failure, the source DRAM goes.
            const ReplicaID source_id = task->source_id;
            const size_t erased = ReleaseExternalPoolSourceLocked(
                accessor, object_id, source_id);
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
            state.ClearOffloadingTask();
            state.SetExternalWritebackState(
                route::ExternalWritebackState::kRetryDue);
            LOG(WARNING) << "external_pool_writeback_failed client_id="
                         << client_id << ", key=" << result.key
                         << ", error=" << result.error << ", retry_due=1";
            continue;
        }
        const ReplicaID source_id = task->source_id;
        const size_t erased = ReleaseExternalPoolSourceLocked(
            accessor, object_id, source_id);
        LOG(INFO) << "external_pool_writeback_landed client_id=" << client_id
                  << ", key=" << result.key << ", erased_replicas=" << erased;
    }
    return {};
}

}  // namespace mooncake
