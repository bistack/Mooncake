#include "external_pool_dispatcher.h"

#include <algorithm>
#include <utility>

namespace mooncake {

std::optional<uint64_t> ExternalPoolTaskDispatcher::Enqueue(
    const UUID& client_id, ExternalWritebackTask task, Clock::time_point now,
    std::chrono::milliseconds timeout) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& queue = queues_[client_id];
    if (queue.pending.size() >= max_pending_per_client_) {
        return std::nullopt;
    }
    const uint64_t token = next_token_++;
    if (next_token_ == 0) {
        next_token_ = 1;
    }
    task.token = token;
    queue.pending.push_back(
        PendingEntry{.task = std::move(task), .deadline = now + timeout});
    return token;
}

std::vector<ExternalWritebackTask> ExternalPoolTaskDispatcher::TakePending(
    const UUID& client_id, size_t max_tasks, Clock::time_point now,
    std::chrono::milliseconds timeout) {
    std::vector<ExternalWritebackTask> tasks;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    if (it == queues_.end()) {
        return tasks;
    }
    auto& queue = it->second;
    const size_t count = std::min(max_tasks, queue.pending.size());
    tasks.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        ExternalWritebackTask task = std::move(queue.pending.front().task);
        queue.pending.pop_front();
        queue.in_flight.emplace(
            task.token,
            InFlightEntry{.task = task, .deadline = now + timeout});
        tasks.push_back(std::move(task));
    }
    if (queue.empty()) {
        queues_.erase(it);
    }
    return tasks;
}

bool ExternalPoolTaskDispatcher::Acknowledge(const UUID& client_id,
                                             uint64_t token) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    if (it == queues_.end()) {
        return false;
    }
    const bool erased = it->second.in_flight.erase(token) > 0;
    if (it->second.empty()) {
        queues_.erase(it);
    }
    return erased;
}

std::vector<ExternalWritebackTask>
ExternalPoolTaskDispatcher::TakeAllTasks(const UUID& client_id) {
    std::vector<ExternalWritebackTask> tasks;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    if (it == queues_.end()) {
        return tasks;
    }
    auto& queue = it->second;
    tasks.reserve(queue.pending.size() + queue.in_flight.size());
    for (auto& entry : queue.pending) {
        tasks.push_back(std::move(entry.task));
    }
    for (auto& [token, entry] : queue.in_flight) {
        (void)token;
        tasks.push_back(std::move(entry.task));
    }
    queues_.erase(it);
    return tasks;
}

bool ExternalPoolTaskDispatcher::CancelObjectInQueue(
    ClientQueue& queue, const std::string& tenant_id,
    const std::string& key) {
    bool dropped = false;
    for (auto it = queue.pending.begin(); it != queue.pending.end();) {
        if (it->task.tenant_id == tenant_id && it->task.key == key) {
            it = queue.pending.erase(it);
            dropped = true;
        } else {
            ++it;
        }
    }
    for (auto it = queue.in_flight.begin(); it != queue.in_flight.end();) {
        if (it->second.task.tenant_id == tenant_id &&
            it->second.task.key == key) {
            it = queue.in_flight.erase(it);
            dropped = true;
        } else {
            ++it;
        }
    }
    return dropped;
}

size_t ExternalPoolTaskDispatcher::CancelTasksForObject(
    const std::string& tenant_id, const std::string& key) {
    size_t removed = 0;
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = queues_.begin(); it != queues_.end();) {
        const size_t before = it->second.pending.size() +
                              it->second.in_flight.size();
        CancelObjectInQueue(it->second, tenant_id, key);
        const size_t after = it->second.pending.size() +
                             it->second.in_flight.size();
        removed += before - after;
        if (it->second.empty()) {
            it = queues_.erase(it);
        } else {
            ++it;
        }
    }
    return removed;
}

std::vector<ExternalPoolTaskDispatcher::ExpiredTask>
ExternalPoolTaskDispatcher::ReapExpired(Clock::time_point now) {
    std::vector<ExpiredTask> expired;
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = queues_.begin(); it != queues_.end();) {
        auto& queue = it->second;
        for (auto pending = queue.pending.begin();
             pending != queue.pending.end();) {
            if (pending->deadline <= now) {
                expired.push_back(ExpiredTask{.task = std::move(pending->task),
                                              .dispatched = false});
                pending = queue.pending.erase(pending);
            } else {
                ++pending;
            }
        }
        for (auto inflight = queue.in_flight.begin();
             inflight != queue.in_flight.end();) {
            if (inflight->second.deadline <= now) {
                expired.push_back(
                    ExpiredTask{.task = std::move(inflight->second.task),
                                .dispatched = true});
                inflight = queue.in_flight.erase(inflight);
            } else {
                ++inflight;
            }
        }
        if (queue.empty()) {
            it = queues_.erase(it);
        } else {
            ++it;
        }
    }
    return expired;
}

size_t ExternalPoolTaskDispatcher::PendingFor(const UUID& client_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    return it == queues_.end() ? 0 : it->second.pending.size();
}

size_t ExternalPoolTaskDispatcher::InFlightFor(const UUID& client_id) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = queues_.find(client_id);
    return it == queues_.end() ? 0 : it->second.in_flight.size();
}

}  // namespace mooncake
