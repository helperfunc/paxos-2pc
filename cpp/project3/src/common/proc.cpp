#include "common/proc.hpp"

#include <mutex>

#ifdef _WIN32
#    include <windows.h>
#else
#    include <csignal>
#    include <spawn.h>
#    include <sys/wait.h>
#    include <unistd.h>
extern char** environ;
#endif

namespace common {
namespace {

#ifdef _WIN32
// quote_arg applies the CommandLineToArgvW quoting rules so a path with
// spaces survives the round trip through the command line.
std::wstring widen(const std::string& s)
{
    if (s.empty()) {
        return {};
    }
    const int n = MultiByteToWideChar(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), nullptr, 0);
    std::wstring out(static_cast<std::size_t>(n), L'\0');
    MultiByteToWideChar(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), out.data(), n);
    return out;
}

std::string narrow(const std::wstring& s)
{
    if (s.empty()) {
        return {};
    }
    const int n = WideCharToMultiByte(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), nullptr, 0, nullptr, nullptr);
    std::string out(static_cast<std::size_t>(n), '\0');
    WideCharToMultiByte(CP_UTF8, 0, s.c_str(), static_cast<int>(s.size()), out.data(), n, nullptr, nullptr);
    return out;
}

std::wstring quote_arg(const std::string& arg)
{
    const std::wstring w = widen(arg);
    if (!w.empty() && w.find_first_of(L" \t\"") == std::wstring::npos) {
        return w;
    }
    std::wstring out = L"\"";
    std::size_t backslashes = 0;
    for (wchar_t c : w) {
        if (c == L'\\') {
            ++backslashes;
            continue;
        }
        if (c == L'"') {
            out.append(backslashes * 2 + 1, L'\\');
        } else {
            out.append(backslashes, L'\\');
        }
        backslashes = 0;
        out.push_back(c);
    }
    out.append(backslashes * 2, L'\\');
    out.push_back(L'"');
    return out;
}
#endif

} // namespace

struct ProcessGroup::Impl {
    mutable std::mutex mu;
#ifdef _WIN32
    HANDLE job = nullptr;
    std::vector<HANDLE> procs;
#else
    std::vector<pid_t> procs;
#endif
};

ProcessGroup::ProcessGroup() : impl_(std::make_unique<Impl>())
{
#ifdef _WIN32
    impl_->job = CreateJobObjectW(nullptr, nullptr);
    if (impl_->job != nullptr) {
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION info{};
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        SetInformationJobObject(impl_->job, JobObjectExtendedLimitInformation, &info, sizeof(info));
    }
#endif
}

ProcessGroup::~ProcessGroup()
{
    kill_all();
#ifdef _WIN32
    if (impl_->job != nullptr) {
        CloseHandle(impl_->job);
        impl_->job = nullptr;
    }
#endif
}

std::size_t ProcessGroup::size() const
{
    std::lock_guard<std::mutex> lock(impl_->mu);
    return impl_->procs.size();
}

std::expected<void, std::string> ProcessGroup::spawn(const std::string& exe, const std::vector<std::string>& args)
{
#ifdef _WIN32
    std::wstring cmd = quote_arg(exe);
    for (const auto& a : args) {
        cmd.push_back(L' ');
        cmd += quote_arg(a);
    }
    STARTUPINFOW si{};
    si.cb = sizeof(si);
    PROCESS_INFORMATION pi{};
    std::wstring mutable_cmd = cmd;
    const BOOL ok = CreateProcessW(nullptr, mutable_cmd.data(), nullptr, nullptr, TRUE,
                                   CREATE_SUSPENDED, nullptr, nullptr, &si, &pi);
    if (!ok) {
        return std::unexpected("proc: CreateProcessW failed for " + exe + " (" + std::to_string(GetLastError()) + ")");
    }
    if (impl_->job != nullptr) {
        AssignProcessToJobObject(impl_->job, pi.hProcess);
    }
    ResumeThread(pi.hThread);
    CloseHandle(pi.hThread);
    {
        std::lock_guard<std::mutex> lock(impl_->mu);
        impl_->procs.push_back(pi.hProcess);
    }
    return {};
#else
    std::vector<char*> argv;
    std::string exe_copy = exe;
    argv.push_back(exe_copy.data());
    std::vector<std::string> copies = args;
    for (auto& a : copies) {
        argv.push_back(a.data());
    }
    argv.push_back(nullptr);
    pid_t pid = 0;
    if (posix_spawn(&pid, exe.c_str(), nullptr, nullptr, argv.data(), environ) != 0) {
        return std::unexpected("proc: posix_spawn failed for " + exe);
    }
    {
        std::lock_guard<std::mutex> lock(impl_->mu);
        impl_->procs.push_back(pid);
    }
    return {};
#endif
}

void ProcessGroup::kill_all()
{
#ifdef _WIN32
    std::vector<HANDLE> procs;
#else
    std::vector<pid_t> procs;
#endif
    {
        std::lock_guard<std::mutex> lock(impl_->mu);
        procs.swap(impl_->procs);
    }
#ifdef _WIN32
    for (HANDLE h : procs) {
        TerminateProcess(h, 1);
    }
    for (HANDLE h : procs) {
        WaitForSingleObject(h, 2000);
        CloseHandle(h);
    }
#else
    for (pid_t p : procs) {
        ::kill(p, SIGKILL);
    }
    for (pid_t p : procs) {
        int status = 0;
        ::waitpid(p, &status, 0);
    }
#endif
}

std::string executable_path()
{
#ifdef _WIN32
    std::wstring buf(32768, L'\0');
    const DWORD n = GetModuleFileNameW(nullptr, buf.data(), static_cast<DWORD>(buf.size()));
    buf.resize(n);
    return narrow(buf);
#else
    char buf[4096] = {};
    const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n <= 0) {
        return "shardbank_cpp";
    }
    return std::string(buf, static_cast<std::size_t>(n));
#endif
}

} // namespace common
