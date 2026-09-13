#include "common/loop.hpp"

namespace common {

Loop::~Loop() { stop(); }

void Loop::start() {
  if (running_.load()) return;
  {
    std::lock_guard<std::mutex> lk(mu_);
    stopping_ = false;
  }
  running_.store(true);
  thread_ = std::thread([this] { run(); });
  thread_id_.store(thread_.get_id());
}

void Loop::stop() {
  if (!running_.load()) return;
  {
    std::lock_guard<std::mutex> lk(mu_);
    stopping_ = true;
  }
  cv_.notify_all();
  if (thread_.joinable()) thread_.join();
  running_.store(false);
  thread_id_.store(std::thread::id{});
}

void Loop::post(Task t) {
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (stopping_) return;
    queue_.push_back(std::move(t));
  }
  cv_.notify_one();
}

Loop::TimerId Loop::after(std::chrono::milliseconds d, Task t) {
  const auto now = Clock::now();
  const auto room = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::time_point::max() - now);
  return at(d >= room ? Clock::time_point::max() : now + d, std::move(t));
}

Loop::TimerId Loop::at(Clock::time_point when, Task t) {
  TimerId id;
  {
    std::lock_guard<std::mutex> lk(mu_);
    id = next_timer_++;
    if (!stopping_) {
      timers_.push(Timer{when, id, std::move(t)});
    }
  }
  cv_.notify_one();
  return id;
}

void Loop::cancel(TimerId id) {
  std::lock_guard<std::mutex> lk(mu_);
  cancelled_.insert(id);
}

void Loop::run() {
  std::unique_lock<std::mutex> lk(mu_);
  for (;;) {
    if (stopping_) return;
    if (!queue_.empty()) {
      Task t = std::move(queue_.front());
      queue_.pop_front();
      lk.unlock();
      t();
      lk.lock();
      continue;
    }
    if (!timers_.empty()) {
      const auto when = timers_.top().when;
      if (Clock::now() >= when) {
        Timer t = std::move(const_cast<Timer&>(timers_.top()));
        timers_.pop();
        const auto it = cancelled_.find(t.id);
        if (it != cancelled_.end()) {
          cancelled_.erase(it);
          continue;
        }
        lk.unlock();
        t.task();
        lk.lock();
        continue;
      }
      cv_.wait_until(lk, when);
      continue;
    }
    cv_.wait(lk);
  }
}

}  // namespace common
