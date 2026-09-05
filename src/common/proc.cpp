#include "common/proc.hpp"

#include <format>

#ifdef _WIN32
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char** environ;
#endif

namespace pb {
namespace {

#ifdef _WIN32

std::wstring widen(const std::string& s) {
    if (s.empty()) return {};
    const int n = ::MultiByteToWideChar(CP_UTF8, 0, s.data(), static_cast<int>(s.size()), nullptr, 0);
    std::wstring w(static_cast<std::size_t>(n), L'\0');
    ::MultiByteToWideChar(CP_UTF8, 0, s.data(), static_cast<int>(s.size()), w.data(), n);
    return w;
}

std::string narrow(const std::wstring& w) {
    if (w.empty()) return {};
    const int n = ::WideCharToMultiByte(CP_UTF8, 0, w.data(), static_cast<int>(w.size()), nullptr, 0,
                                        nullptr, nullptr);
    std::string s(static_cast<std::size_t>(n), '\0');
    ::WideCharToMultiByte(CP_UTF8, 0, w.data(), static_cast<int>(w.size()), s.data(), n, nullptr,
                          nullptr);
    return s;
}

// quote_arg applies the CommandLineToArgvW quoting rules so an argument
// containing spaces or quotes survives the round trip through a command line.
std::wstring quote_arg(const std::wstring& a) {
    if (!a.empty() && a.find_first_of(L" \t\"") == std::wstring::npos) return a;
    std::wstring out = L"\"";
    for (std::size_t i = 0; i < a.size(); ++i) {
        std::size_t slashes = 0;
        while (i < a.size() && a[i] == L'\\') {
            ++slashes;
            ++i;
        }
        if (i == a.size()) {
            out.append(slashes * 2, L'\\');
            break;
        }
        if (a[i] == L'"') {
            out.append(slashes * 2 + 1, L'\\');
        } else {
            out.append(slashes, L'\\');
        }
        out.push_back(a[i]);
    }
    out.push_back(L'"');
    return out;
}

#endif  // _WIN32

}  // namespace

#ifdef _WIN32

ProcessGroup::ProcessGroup() {
    HANDLE job = ::CreateJobObjectW(nullptr, nullptr);
    if (job != nullptr) {
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION info{};
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        ::SetInformationJobObject(job, JobObjectExtendedLimitInformation, &info, sizeof(info));
    }
    job_ = job;
}

ProcessGroup::~ProcessGroup() {
    kill_all();
    if (job_ != nullptr) ::CloseHandle(static_cast<HANDLE>(job_));
}

std::expected<void, std::string> ProcessGroup::spawn(const std::string& exe,
                                                     const std::vector<std::string>& args) {
    std::wstring cmdline = quote_arg(widen(exe));
    for (const auto& a : args) {
        cmdline.push_back(L' ');
        cmdline.append(quote_arg(widen(a)));
    }
    STARTUPINFOW si{};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi{};
    std::vector<wchar_t> buf(cmdline.begin(), cmdline.end());
    buf.push_back(L'\0');
    const BOOL ok = ::CreateProcessW(widen(exe).c_str(), buf.data(), nullptr, nullptr, TRUE,
                                     CREATE_SUSPENDED, nullptr, nullptr, &si, &pi);
    if (!ok) return std::unexpected(std::format("CreateProcess {}: error {}", exe, ::GetLastError()));
    if (job_ != nullptr) ::AssignProcessToJobObject(static_cast<HANDLE>(job_), pi.hProcess);
    ::ResumeThread(pi.hThread);
    ::CloseHandle(pi.hThread);
    handles_.push_back(pi.hProcess);
    return {};
}

void ProcessGroup::kill_all() {
    for (void* h : handles_) {
        auto handle = static_cast<HANDLE>(h);
        ::TerminateProcess(handle, 1);
        ::WaitForSingleObject(handle, 3000);
        ::CloseHandle(handle);
    }
    handles_.clear();
}

std::expected<std::string, std::string> executable_path() {
    std::wstring buf(32768, L'\0');
    const DWORD n = ::GetModuleFileNameW(nullptr, buf.data(), static_cast<DWORD>(buf.size()));
    if (n == 0) return std::unexpected(std::format("GetModuleFileName: error {}", ::GetLastError()));
    buf.resize(n);
    return narrow(buf);
}

#else  // POSIX

ProcessGroup::ProcessGroup() = default;

ProcessGroup::~ProcessGroup() { kill_all(); }

std::expected<void, std::string> ProcessGroup::spawn(const std::string& exe,
                                                     const std::vector<std::string>& args) {
    std::vector<std::string> owned;
    owned.push_back(exe);
    owned.insert(owned.end(), args.begin(), args.end());
    std::vector<char*> argv;
    argv.reserve(owned.size() + 1);
    for (auto& s : owned) argv.push_back(s.data());
    argv.push_back(nullptr);
    pid_t pid = 0;
    const int rc = ::posix_spawn(&pid, exe.c_str(), nullptr, nullptr, argv.data(), environ);
    if (rc != 0) return std::unexpected(std::format("posix_spawn {}: error {}", exe, rc));
    handles_.push_back(pid);
    return {};
}

void ProcessGroup::kill_all() {
    for (int pid : handles_) {
        ::kill(pid, SIGKILL);
        int st = 0;
        ::waitpid(pid, &st, 0);
    }
    handles_.clear();
}

std::expected<std::string, std::string> executable_path() {
    char buf[4096];
    const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n <= 0) return std::unexpected("readlink /proc/self/exe failed");
    return std::string(buf, static_cast<std::size_t>(n));
}

#endif

}  // namespace pb
