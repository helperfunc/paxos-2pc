// A single-threaded event loop: one task queue plus one timer heap, drained by
// one thread. Network readers, timers and control requests only *post* work
// into it, so every replica's state has exactly one writer at a time. This is
// the port's main defence against data races, because MinGW has no TSan.
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <map>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <utility>

namespace pb {

using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;
using Millis = std::chrono::milliseconds;

class EventLoop {
public:
    using Task = std::function<void()>;
    using TimerId = std::uint64_t;

    EventLoop() = default;
    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    // post queues t for execution on the loop thread. Thread-safe.
    void post(Task t);

    // at schedules t to run once at the given time. Thread-safe.
    TimerId at(TimePoint when, Task t);
    // after is at(now + d).
    TimerId after(Millis d, Task t);
    // cancel stops a timer that has not fired yet. Thread-safe.
    void cancel(TimerId id);

    // run drains tasks and timers until stop() is called.
    void run();
    // stop makes run() return. Thread-safe.
    void stop();

    // start runs the loop on its own thread; join waits for it to finish.
    void start();
    void join();

    // call runs fn on the loop thread and waits for its result. It must never
    // be called from the loop thread itself.
    template <class F>
    auto call(F&& fn) -> decltype(fn()) {
        using R = decltype(fn());
        std::promise<R> pr;
        auto fut = pr.get_future();
        post([&pr, &fn]() mutable {
            if constexpr (std::is_void_v<R>) {
                fn();
                pr.set_value();
            } else {
                pr.set_value(fn());
            }
        });
        return fut.get();
    }

    [[nodiscard]] bool stopped() const;

private:
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::deque<Task> queue_;
    std::multimap<TimePoint, std::pair<TimerId, Task>> timers_;
    std::unordered_set<TimerId> cancelled_;
    TimerId next_id_ = 1;
    bool stop_ = false;
    std::thread thread_;
};

}  // namespace pb
