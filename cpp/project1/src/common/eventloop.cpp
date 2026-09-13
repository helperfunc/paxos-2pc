#include "common/eventloop.hpp"

namespace pb {

void EventLoop::post(Task t) {
    {
        std::lock_guard lk(mu_);
        if (stop_) return;
        queue_.push_back(std::move(t));
    }
    cv_.notify_one();
}

EventLoop::TimerId EventLoop::at(TimePoint when, Task t) {
    TimerId id;
    {
        std::lock_guard lk(mu_);
        id = next_id_++;
        if (stop_) return id;
        timers_.emplace(when, std::pair<TimerId, Task>{id, std::move(t)});
    }
    cv_.notify_one();
    return id;
}

EventLoop::TimerId EventLoop::after(Millis d, Task t) { return at(Clock::now() + d, std::move(t)); }

void EventLoop::cancel(TimerId id) {
    std::lock_guard lk(mu_);
    cancelled_.insert(id);
}

void EventLoop::stop() {
    {
        std::lock_guard lk(mu_);
        stop_ = true;
    }
    cv_.notify_all();
}

bool EventLoop::stopped() const {
    std::lock_guard lk(mu_);
    return stop_;
}

void EventLoop::run() {
    std::unique_lock lk(mu_);
    while (!stop_) {
        const auto now = Clock::now();
        if (!timers_.empty() && timers_.begin()->first <= now) {
            auto handle = timers_.extract(timers_.begin());
            const TimerId id = handle.mapped().first;
            Task fn = std::move(handle.mapped().second);
            if (cancelled_.erase(id) == 0) {
                lk.unlock();
                fn();
                lk.lock();
            }
            continue;
        }
        if (!queue_.empty()) {
            Task fn = std::move(queue_.front());
            queue_.pop_front();
            lk.unlock();
            fn();
            lk.lock();
            continue;
        }
        if (timers_.empty()) {
            cv_.wait(lk);
        } else {
            cv_.wait_until(lk, timers_.begin()->first);
        }
    }
    // Drop anything still queued; the loop is finished.
    queue_.clear();
    timers_.clear();
}

void EventLoop::start() { thread_ = std::thread([this] { run(); }); }

void EventLoop::join() {
    if (thread_.joinable()) thread_.join();
}

}  // namespace pb
