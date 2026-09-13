// Child-process control. On Windows every child is put in a job object with
// JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, so the replicas die with the driver even
// if the driver is killed outright - the Go version had to chase orphans.
// Children are only ever addressed by handle/PID, never by image name, because
// sibling course projects run on the same machine.
#pragma once

#include <expected>
#include <string>
#include <vector>

namespace pb {

// ProcessGroup spawns child processes and guarantees they do not outlive it.
class ProcessGroup {
public:
    ProcessGroup();
    ProcessGroup(const ProcessGroup&) = delete;
    ProcessGroup& operator=(const ProcessGroup&) = delete;
    ~ProcessGroup();

    // spawn starts exe with args. stdout/stderr are inherited.
    std::expected<void, std::string> spawn(const std::string& exe, const std::vector<std::string>& args);

    // kill_all terminates every child started by this group and waits for them.
    void kill_all();

    [[nodiscard]] std::size_t size() const { return handles_.size(); }

private:
#ifdef _WIN32
    void* job_ = nullptr;
    std::vector<void*> handles_;
#else
    std::vector<int> handles_;
#endif
};

// executable_path returns the path of the running binary.
std::expected<std::string, std::string> executable_path();

}  // namespace pb
