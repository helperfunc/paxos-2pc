// Spawning and reliably reaping the replica processes.
//
// On Windows every child is created suspended, assigned to a job object with
// JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE and then resumed, so the whole group dies
// with the driver however the driver dies — a crash, a taskkill, a debugger
// detaching. This matters because replicas that outlive their driver keep
// holding 9401..9407 and then every later run fails at start-up with a bind
// error that says nothing about the original crash.
//
// Belt and braces on top of that, each child also gets a pipe on its standard
// input; the driver holds the write end and `node --exit-with-parent` leaves as
// soon as that pipe reports end of file.
//
// Children are only ever killed by handle or PID, never by image name: sibling
// projects build and run on this machine at the same time.
#pragma once

#include <expected>
#include <string>
#include <vector>

namespace common {

class ProcessGroup {
 public:
  ProcessGroup();
  ~ProcessGroup();
  ProcessGroup(const ProcessGroup&) = delete;
  ProcessGroup& operator=(const ProcessGroup&) = delete;

  // spawn starts exe with args (argv[1:]). Standard output and error are
  // inherited so a replica's diagnostics land in the driver's console.
  std::expected<void, std::string> spawn(const std::string& exe, const std::vector<std::string>& args);

  // release_parent_pipes closes the write ends, which asks every child to leave
  // on its own. It is what the shutdown test drives.
  void release_parent_pipes();

  // terminate closes the pipes, kills anything still running and waits for it.
  void terminate();

  std::size_t size() const { return children_.size(); }

 private:
  struct Child;
  std::vector<Child*> children_;
  void* job_ = nullptr;  // HANDLE on Windows, unused elsewhere
};

// executable_path returns the path of the running binary.
std::expected<std::string, std::string> executable_path();

}  // namespace common
