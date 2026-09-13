// A single-threaded event loop with a timer heap.
//
// Every replica and the client hub own one of these. Network readers, timers
// and the driver's control calls only *post* work into it; a handler therefore
// runs to completion with exclusive access to the state machine it belongs to,
// and no protocol state needs a lock. This is the main defence against data
// races in this port, because ThreadSanitizer is not available on MinGW.
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <future>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

namespace common {

class Loop {
 public:
  using Task = std::function<void()>;
  using TimerId = std::uint64_t;
  using Clock = std::chrono::steady_clock;

  Loop() = default;
  ~Loop();
  Loop(const Loop&) = delete;
  Loop& operator=(const Loop&) = delete;

  // start spawns the loop thread. stop drains nothing: it wakes the thread,
  // asks it to leave and joins it. Both are idempotent.
  void start();
  void stop();

  // post queues a task. It is safe from any thread, including from inside a
  // handler.
  void post(Task t);

  // after schedules a task to run once, at least d from now. The returned id
  // can be handed to cancel.
  TimerId after(std::chrono::milliseconds d, Task t);

  // at schedules against an existing monotonic origin. A past deadline runs
  // as soon as the loop can service it, without adding another relative wait.
  TimerId at(Clock::time_point when, Task t);

  // cancel makes a scheduled timer a no-op. Cancelling an id that has already
  // fired or does not exist is harmless.
  void cancel(TimerId id);

  bool on_loop_thread() const { return std::this_thread::get_id() == thread_id_.load(); }

  // call runs f on the loop thread and returns its result. Called from the
  // loop thread itself it simply runs f, so a handler can use it without
  // deadlocking.
  template <class F>
  auto call(F&& f) -> decltype(f()) {
    using R = decltype(f());
    if (on_loop_thread() || !running_.load()) return f();
    std::promise<R> p;
    auto fut = p.get_future();
    post([&p, &f] {
      if constexpr (std::is_void_v<R>) {
        f();
        p.set_value();
      } else {
        p.set_value(f());
      }
    });
    return fut.get();
  }

 private:
  struct Timer {
    Clock::time_point when;
    TimerId id;
    Task task;
  };
  struct Later {
    bool operator()(const Timer& a, const Timer& b) const { return a.when > b.when; }
  };

  void run();

  std::mutex mu_;
  std::condition_variable cv_;
  std::deque<Task> queue_;
  std::priority_queue<Timer, std::vector<Timer>, Later> timers_;
  std::unordered_set<TimerId> cancelled_;
  TimerId next_timer_ = 1;
  bool stopping_ = false;
  std::atomic<bool> running_{false};
  std::thread thread_;
  std::atomic<std::thread::id> thread_id_{};
};

}  // namespace common
