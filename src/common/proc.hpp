// Child-process control.
//
// On Windows every child is created inside a job object with
// JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, so the replicas die with the driver even
// if it is killed rather than shut down cleanly.  Children are terminated by
// handle only, never by image name: sibling projects run on the same machine.
#pragma once

#include <expected>
#include <memory>
#include <string>
#include <vector>

namespace common {

class ProcessGroup {
public:
    ProcessGroup();
    ProcessGroup(const ProcessGroup&) = delete;
    ProcessGroup& operator=(const ProcessGroup&) = delete;
    ~ProcessGroup();

    // spawn starts exe with args; the child inherits stdout/stderr.
    std::expected<void, std::string> spawn(const std::string& exe, const std::vector<std::string>& args);

    // kill_all terminates every child started through this group.  It is
    // idempotent.
    void kill_all();

    std::size_t size() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

// executable_path reports the absolute path of the running binary.
std::string executable_path();

} // namespace common
