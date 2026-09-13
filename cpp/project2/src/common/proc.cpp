#include "common/proc.hpp"

#include <format>

#ifdef _WIN32
#include <windows.h>
#else
#include <csignal>
#include <cstring>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace common {

#ifdef _WIN32

struct ProcessGroup::Child {
  HANDLE process = nullptr;
  HANDLE thread = nullptr;
  HANDLE parent_pipe = nullptr;  // write end; the child watches the read end
};

namespace {

std::wstring widen(const std::string& s) {
  if (s.empty()) return {};
  const int n = MultiByteToWideChar(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), nullptr, 0);
  std::wstring out(static_cast<std::size_t>(n), L'\0');
  MultiByteToWideChar(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), out.data(), n);
  return out;
}

std::string narrow(const std::wstring& s) {
  if (s.empty()) return {};
  const int n = WideCharToMultiByte(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), nullptr, 0, nullptr, nullptr);
  std::string out(static_cast<std::size_t>(n), '\0');
  WideCharToMultiByte(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), out.data(), n, nullptr, nullptr);
  return out;
}

// quote wraps an argument the way the C runtime's command line parser expects.
std::wstring quote(const std::wstring& arg) {
  if (!arg.empty() && arg.find_first_of(L" \t\"") == std::wstring::npos) return arg;
  std::wstring out = L"\"";
  std::size_t slashes = 0;
  for (wchar_t ch : arg) {
    if (ch == L'\\') {
      ++slashes;
      continue;
    }
    if (ch == L'"') {
      out.append(slashes * 2 + 1, L'\\');
      slashes = 0;
      out.push_back(L'"');
      continue;
    }
    out.append(slashes, L'\\');
    slashes = 0;
    out.push_back(ch);
  }
  out.append(slashes * 2, L'\\');
  out.push_back(L'"');
  return out;
}

}  // namespace

ProcessGroup::ProcessGroup() {
  HANDLE job = CreateJobObjectW(nullptr, nullptr);
  if (job != nullptr) {
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION info{};
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    SetInformationJobObject(job, JobObjectExtendedLimitInformation, &info, sizeof(info));
  }
  job_ = job;
}

ProcessGroup::~ProcessGroup() {
  terminate();
  if (job_ != nullptr) CloseHandle(static_cast<HANDLE>(job_));
  job_ = nullptr;
}

std::expected<void, std::string> ProcessGroup::spawn(const std::string& exe, const std::vector<std::string>& args) {
  std::wstring cmd = quote(widen(exe));
  for (const auto& a : args) {
    cmd += L' ';
    cmd += quote(widen(a));
  }

  SECURITY_ATTRIBUTES sa{};
  sa.nLength = sizeof(sa);
  sa.bInheritHandle = TRUE;
  HANDLE read_end = nullptr;
  HANDLE write_end = nullptr;
  if (CreatePipe(&read_end, &write_end, &sa, 0) == 0) return std::unexpected(std::string("cannot create a pipe"));
  // Only the read end travels to the child.
  SetHandleInformation(write_end, HANDLE_FLAG_INHERIT, 0);

  STARTUPINFOW si{};
  si.cb = sizeof(si);
  si.dwFlags = STARTF_USESTDHANDLES;
  si.hStdInput = read_end;
  si.hStdOutput = GetStdHandle(STD_OUTPUT_HANDLE);
  si.hStdError = GetStdHandle(STD_ERROR_HANDLE);
  PROCESS_INFORMATION pi{};

  std::wstring mutable_cmd = cmd;
  const BOOL ok = CreateProcessW(nullptr, mutable_cmd.data(), nullptr, nullptr, TRUE, CREATE_SUSPENDED, nullptr,
                                 nullptr, &si, &pi);
  CloseHandle(read_end);
  if (ok == 0) {
    CloseHandle(write_end);
    return std::unexpected(std::format("CreateProcess({}) failed with {}", narrow(cmd), GetLastError()));
  }
  if (job_ != nullptr) AssignProcessToJobObject(static_cast<HANDLE>(job_), pi.hProcess);
  ResumeThread(pi.hThread);

  auto* c = new Child{pi.hProcess, pi.hThread, write_end};
  children_.push_back(c);
  return {};
}

void ProcessGroup::release_parent_pipes() {
  for (auto* c : children_) {
    if (c->parent_pipe != nullptr) {
      CloseHandle(c->parent_pipe);
      c->parent_pipe = nullptr;
    }
  }
}

void ProcessGroup::terminate() {
  release_parent_pipes();
  for (auto* c : children_) {
    if (c->process != nullptr) {
      // Give the child the moment it needs to notice the closed pipe, then
      // insist. Only ever by handle, never by image name.
      if (WaitForSingleObject(c->process, 300) == WAIT_TIMEOUT) TerminateProcess(c->process, 1);
      WaitForSingleObject(c->process, 2000);
      CloseHandle(c->process);
    }
    if (c->thread != nullptr) CloseHandle(c->thread);
    delete c;
  }
  children_.clear();
}

std::expected<std::string, std::string> executable_path() {
  std::wstring buf(32768, L'\0');
  const DWORD n = GetModuleFileNameW(nullptr, buf.data(), static_cast<DWORD>(buf.size()));
  if (n == 0) return std::unexpected(std::string("GetModuleFileName failed"));
  buf.resize(n);
  return narrow(buf);
}

#else  // POSIX

struct ProcessGroup::Child {
  pid_t pid = -1;
  int parent_pipe = -1;
};

ProcessGroup::ProcessGroup() = default;

ProcessGroup::~ProcessGroup() { terminate(); }

std::expected<void, std::string> ProcessGroup::spawn(const std::string& exe, const std::vector<std::string>& args) {
  int fds[2];
  if (::pipe(fds) != 0) return std::unexpected(std::string("cannot create a pipe"));
  const pid_t pid = ::fork();
  if (pid < 0) {
    ::close(fds[0]);
    ::close(fds[1]);
    return std::unexpected(std::string("fork failed"));
  }
  if (pid == 0) {
    ::close(fds[1]);
    ::dup2(fds[0], 0);
    ::close(fds[0]);
    std::vector<char*> argv;
    argv.push_back(const_cast<char*>(exe.c_str()));
    for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
    argv.push_back(nullptr);
    ::execv(exe.c_str(), argv.data());
    ::_exit(127);
  }
  ::close(fds[0]);
  children_.push_back(new Child{pid, fds[1]});
  return {};
}

void ProcessGroup::release_parent_pipes() {
  for (auto* c : children_) {
    if (c->parent_pipe >= 0) {
      ::close(c->parent_pipe);
      c->parent_pipe = -1;
    }
  }
}

void ProcessGroup::terminate() {
  release_parent_pipes();
  for (auto* c : children_) {
    if (c->pid > 0) {
      ::kill(c->pid, SIGTERM);
      int status = 0;
      ::waitpid(c->pid, &status, 0);
    }
    delete c;
  }
  children_.clear();
}

std::expected<std::string, std::string> executable_path() {
  char buf[4096];
  const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
  if (n <= 0) return std::unexpected(std::string("cannot read /proc/self/exe"));
  buf[n] = '\0';
  return std::string(buf);
}

#endif

}  // namespace common
