#pragma once

#include <chrono>

#include "common/heap_optional.h"
#include "object_runtime_state.h"

namespace mooncake {
namespace route {

// External NVMe pool writeback lifecycle for this object's current DRAM
// replica. Each attempt is tracked by ExternalPoolTaskDispatcher; this field
// lets eviction tell an untouched object from one being written back, one
// whose first attempt failed, one already using its single retry and one
// whose contents the external pool already holds.
enum class ExternalWritebackState : uint8_t {
    // No external writeback attempted for the object yet.
    kNone = 0,
    // Queued by eviction: first writeback task queued or dispatched; its
    // result releases the DRAM source replica.
    kFirstActive = 1,
    // First attempt failed or went unreported: DRAM kept, and the next
    // eviction may attempt the one retry.
    kRetryDue = 2,
    // The single retry is queued or dispatched; its outcome (or timeout)
    // releases the DRAM source replica.
    kRetryActive = 3,
    // Queued at PutEnd (eager writeback): task queued or dispatched. On
    // success the DRAM replica stays as the fast tier and the object becomes
    // kLanded; on failure or timeout it becomes kRetryDue.
    kEagerActive = 4,
    // The current contents are in the external pool: eviction drops the DRAM
    // replica without another writeback.
    kLanded = 5,
};

// The per-object runtime state kept next to the object's metadata: the task
// in flight for the key, at most one of each kind, and the promotion retry
// candidate. It lives and dies with the object, under the same lock as its
// metadata.
//
// Every object carries one, and almost every object carries neither a task nor
// a candidate, so each lives on the heap and costs a pointer while absent.
struct ObjectState {
    // A primary write or a background task is in flight for this key.
    bool is_processing{false};
    ExternalWritebackState writeback_state = ExternalWritebackState::kNone;
    ExternalWritebackState external_writeback_state() const {
        return writeback_state;
    }
    void SetExternalWritebackState(ExternalWritebackState value) {
        writeback_state = value;
    }
    HeapOptional<ReplicationTask> replication_task;
    HeapOptional<OffloadingTask> offloading_task;
    HeapOptional<PromotionTask> promotion_task;
    // The dynamic replica proposal admitted for this key and not yet started
    // by its CopyStart, and how long the key waits before the next one. Owned
    // by DynamicReplicationController; neither is work in flight.
    HeapOptional<DynamicReplicaPending> dynamic_replication_pending;
    std::chrono::steady_clock::time_point dynamic_replication_cooldown{};
    // A promotion a transient gate turned away, waiting for a retry. It is
    // not work in flight: no task holds anything for it.
    HeapOptional<PromotionCandidate> promotion_candidate;

    bool HasWorkInFlight() const {
        return is_processing || replication_task || offloading_task ||
               promotion_task;
    }
};

}  // namespace route
}  // namespace mooncake
