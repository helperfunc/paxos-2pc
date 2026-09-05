// A fixed-size worker pool.  The driver uses it to keep at most `window`
// transactions in flight at the client, which is what the concurrent (not
// closed-loop) mode of the project means; `wait` is the barrier a read-only
// row of a test set imposes.
#pragma once

#include <condition_variable>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace common {

class Pool {
public:
    explicit Pool(int workers)
    {
        if (workers < 1) {
            workers = 1;
        }
        threads_.reserve(static_cast<std::size_t>(workers));
        for (int i = 0; i < workers; ++i) {
            threads_.emplace_back([this] { run(); });
        }
    }

    Pool(const Pool&) = delete;
    Pool& operator=(const Pool&) = delete;

    ~Pool()
    {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& t : threads_) {
            if (t.joinable()) {
                t.join();
            }
        }
    }

    void submit(std::function<void()> fn)
    {
        {
            std::lock_guard<std::mutex> lock(mu_);
            queue_.push_back(std::move(fn));
            ++outstanding_;
        }
        cv_.notify_one();
    }

    // wait blocks until every task submitted so far has finished.
    void wait()
    {
        std::unique_lock<std::mutex> lock(mu_);
        done_.wait(lock, [this] { return outstanding_ == 0; });
    }

private:
    void run()
    {
        for (;;) {
            std::function<void()> fn;
            {
                std::unique_lock<std::mutex> lock(mu_);
                cv_.wait(lock, [this] { return stop_ || !queue_.empty(); });
                if (stop_ && queue_.empty()) {
                    return;
                }
                fn = std::move(queue_.front());
                queue_.pop_front();
            }
            fn();
            {
                std::lock_guard<std::mutex> lock(mu_);
                --outstanding_;
            }
            done_.notify_all();
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    std::condition_variable done_;
    std::deque<std::function<void()>> queue_;
    std::vector<std::thread> threads_;
    int outstanding_ = 0;
    bool stop_ = false;
};

} // namespace common
