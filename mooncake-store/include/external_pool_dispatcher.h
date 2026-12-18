#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/functional/hash.hpp>

#include "types.h"

namespace mooncake {

// Master-side queue of external NVMe pool writeback tasks, one queue per
// owning store client. Eviction enqueues a task (bounded by
// max_pending_per_client); the client pulls tasks through the existing Ping
// heartbeat response and reports completion through
// NotifyExternalPoolWriteback. Task tokens are unique per master process.
//
// A task is tracked from enqueue until it is acknowledged or reaped:
//   pending    - queued, not handed to the client yet (还没下发)
//   in_flight  - returned by a heartbeat, awaiting the client's report
//                (已下发未回报)
// Both carry a deadline. ReapExpired removes and returns tasks whose deadline
// passed without a report, so the caller can apply the retry/release policy
// and no stale task is handed out again.
class ExternalPoolTaskDispatcher {
   public:
    using Clock = std::chrono::system_clock;

    struct ExpiredTask {
        ExternalWritebackTask task;
        // true when a heartbeat had already returned the task to its client
        // (已下发未回报), false while it was still pending (还没下发).
        bool dispatched = false;
    };

    explicit ExternalPoolTaskDispatcher(size_t max_pending_per_client = 4096)
        : max_pending_per_client_(max_pending_per_client) {}

    // Assigns a non-zero token and records the task's deadline. Returns
    // std::nullopt when the client's pending queue is at capacity (eviction
    // then keeps the object in DRAM).
    std::optional<uint64_t> Enqueue(const UUID& client_id,
                                    ExternalWritebackTask task,
                                    Clock::time_point now,
                                    std::chrono::milliseconds timeout);

    // Pops up to max_tasks pending tasks for the client, oldest first, and
    // records them in flight with a fresh deadline starting at now.
    std::vector<ExternalWritebackTask> TakePending(
        const UUID& client_id, size_t max_tasks, Clock::time_point now,
        std::chrono::milliseconds timeout);

    // Removes an in-flight task once its result was reported. A no-op when
    // the token is unknown (already reported, cancelled or reaped).
    bool Acknowledge(const UUID& client_id, uint64_t token);

    // Removes and returns every pending and in-flight task for the client
    // (used when it disables offloading or unregisters).
    std::vector<ExternalWritebackTask> TakeAllTasks(const UUID& client_id);

    // Removes every pending and in-flight task naming (tenant_id, key), so a
    // released or replaced object can never hand out a stale writeback task.
    // Returns how many tasks were dropped.
    size_t CancelTasksForObject(const std::string& tenant_id,
                                const std::string& key);

    // Removes and returns every pending or in-flight task whose deadline has
    // passed by now.
    std::vector<ExpiredTask> ReapExpired(Clock::time_point now);

    size_t PendingFor(const UUID& client_id) const;
    size_t InFlightFor(const UUID& client_id) const;

   private:
    struct PendingEntry {
        ExternalWritebackTask task;
        Clock::time_point deadline;
    };
    struct InFlightEntry {
        ExternalWritebackTask task;
        Clock::time_point deadline;
    };
    struct ClientQueue {
        std::deque<PendingEntry> pending;
        std::unordered_map<uint64_t, InFlightEntry> in_flight;

        bool empty() const { return pending.empty() && in_flight.empty(); }
    };

    bool CancelObjectInQueue(ClientQueue& queue, const std::string& tenant_id,
                             const std::string& key);

    const size_t max_pending_per_client_;
    mutable std::mutex mutex_;
    std::unordered_map<UUID, ClientQueue, boost::hash<UUID>> queues_;
    uint64_t next_token_ = 1;
};

}  // namespace mooncake
