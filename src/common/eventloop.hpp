// A single-threaded event loop with a periodic tick.
//
// Every replica (and the client hub) owns one: network readers, timers and
// control requests only *post* work, and one loop thread runs the handlers in
// turn.  Because no protocol state is touched by any other thread, the state
// machine needs no locks of its own, which is the main defence against data
// races on a toolchain without ThreadSanitizer.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace common {

using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;

class EventLoop {
public:
    using Task = std::function<void()>;

    EventLoop() = default;
    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;
    ~EventLoop() { stop(); }

    // start launches the loop thread.  When tick is non-zero on_tick runs
    // every tick period; task order is otherwise strictly FIFO.
    void start(std::chrono::nanoseconds tick, Task on_tick)
    {
        tick_ = tick;
        on_tick_ = std::move(on_tick);
        running_.store(true, std::memory_order_release);
        thread_ = std::thread([this] { run(); });
    }

    void post(Task t)
    {
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (stopping_) {
                return;
            }
            queue_.push_back(std::move(t));
        }
        cv_.notify_one();
    }

    // call runs t on the loop thread and waits for it to finish.  It is the
    // synchronous control path used by tests; the loop itself never calls it.
    void call(const Task& t)
    {
        std::mutex m;
        std::condition_variable done;
        bool finished = false;
        post([&] {
            t();
            {
                std::lock_guard<std::mutex> lock(m);
                finished = true;
            }
            done.notify_one();
        });
        std::unique_lock<std::mutex> lock(m);
        done.wait(lock, [&] { return finished; });
    }

    void stop()
    {
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (stopping_) {
                return;
            }
            stopping_ = true;
        }
        cv_.notify_all();
        if (thread_.joinable()) {
            thread_.join();
        }
        running_.store(false, std::memory_order_release);
    }

    bool running() const { return running_.load(std::memory_order_acquire); }

private:
    void run()
    {
        TimePoint next = Clock::now() + tick_;
        for (;;) {
            Task t;
            {
                std::unique_lock<std::mutex> lock(mu_);
                if (tick_.count() > 0) {
                    cv_.wait_until(lock, next, [this] { return stopping_ || !queue_.empty(); });
                } else {
                    cv_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
                }
                if (stopping_ && queue_.empty()) {
                    return;
                }
                if (!queue_.empty()) {
                    t = std::move(queue_.front());
                    queue_.pop_front();
                }
            }
            if (t) {
                t();
            }
            if (tick_.count() > 0 && Clock::now() >= next) {
                next = Clock::now() + tick_;
                if (on_tick_) {
                    on_tick_();
                }
            }
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<Task> queue_;
    bool stopping_ = false;
    std::atomic<bool> running_{false};
    std::chrono::nanoseconds tick_{0};
    Task on_tick_;
    std::thread thread_;
};

} // namespace common
