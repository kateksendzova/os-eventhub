#include "pipe_archive_link.hpp"

#include <chrono>
#include <vector>

#include "logger.hpp"

using namespace std;

static const DWORD ARCHIVE_TIMEOUT_MS = 10000;
static const DWORD ARCHIVE_EXIT_WAIT_MS = 5000;
static const size_t MAX_REPLY = 4096;

PipeArchiveLink::PipeArchiveLink()
    : to_archive_(NULL), from_archive_(NULL), pi_{}, dead_(true) {
}

PipeArchiveLink::~PipeArchiveLink() {
    close_handle(to_archive_);
    if (pi_.hProcess != NULL) {
        DWORD code = 0;
        if (WaitForSingleObject(pi_.hProcess, ARCHIVE_EXIT_WAIT_MS) != WAIT_OBJECT_0) {
            logger().log("-", "-", "ARCHIVE_EXIT", "ERR timeout terminate");
            TerminateProcess(pi_.hProcess, 1);
            WaitForSingleObject(pi_.hProcess, ARCHIVE_EXIT_WAIT_MS);
        }
        if (GetExitCodeProcess(pi_.hProcess, &code))
            logger().log("-", "-", "ARCHIVE_EXIT", "OK code=" + to_string(code));
    }
    if (reader_.joinable()) reader_.join();
    close_handle(pi_.hProcess);
    close_handle(pi_.hThread);
    close_handle(from_archive_);
}

void PipeArchiveLink::close_handle(HANDLE& h) {
    if (h != NULL && h != INVALID_HANDLE_VALUE) CloseHandle(h);
    h = NULL;
}

bool PipeArchiveLink::start() {
    SECURITY_ATTRIBUTES sa{};
    sa.nLength = sizeof(sa);
    sa.bInheritHandle = TRUE;

    HANDLE child_in = NULL;
    HANDLE child_out = NULL;

    if (!CreatePipe(&child_in, &to_archive_, &sa, 0)) {
        logger().log("-", "-", "ARCHIVE_START", "ERR CreatePipe " + to_string(GetLastError()));
        return false;
    }
    if (!CreatePipe(&from_archive_, &child_out, &sa, 0)) {
        logger().log("-", "-", "ARCHIVE_START", "ERR CreatePipe " + to_string(GetLastError()));
        close_handle(child_in);
        close_handle(to_archive_);
        return false;
    }
    if (!SetHandleInformation(to_archive_, HANDLE_FLAG_INHERIT, 0) ||
        !SetHandleInformation(from_archive_, HANDLE_FLAG_INHERIT, 0)) {
        logger().log("-", "-", "ARCHIVE_START", "ERR SetHandleInformation " + to_string(GetLastError()));
        close_handle(child_in);
        close_handle(child_out);
        close_handle(to_archive_);
        close_handle(from_archive_);
        return false;
    }

    HANDLE err = GetStdHandle(STD_ERROR_HANDLE);
    SetHandleInformation(err, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT);

    wchar_t path[MAX_PATH];
    DWORD n = GetModuleFileNameW(NULL, path, MAX_PATH);
    if (n == 0 || n == MAX_PATH) {
        logger().log("-", "-", "ARCHIVE_START", "ERR GetModuleFileName");
        close_handle(child_in);
        close_handle(child_out);
        close_handle(to_archive_);
        close_handle(from_archive_);
        return false;
    }
    wstring exe(path, n);
    exe = exe.substr(0, exe.find_last_of(L"\\/") + 1) + L"archive.exe";
    wstring cmd = L"\"" + exe + L"\"";
    vector<wchar_t> cmdline(cmd.begin(), cmd.end());
    cmdline.push_back(L'\0');

    STARTUPINFOW si{};
    si.cb = sizeof(si);
    si.dwFlags = STARTF_USESTDHANDLES;
    si.hStdInput = child_in;
    si.hStdOutput = child_out;
    si.hStdError = err;

    BOOL ok = CreateProcessW(exe.c_str(), cmdline.data(), NULL, NULL, TRUE,
        CREATE_NEW_PROCESS_GROUP, NULL, NULL, &si, &pi_);
    DWORD create_err = GetLastError();

    close_handle(child_in);
    close_handle(child_out);

    if (!ok) {
        logger().log("-", "-", "ARCHIVE_START", "ERR CreateProcess " + to_string(create_err));
        close_handle(to_archive_);
        close_handle(from_archive_);
        pi_ = PROCESS_INFORMATION{};
        return false;
    }

    dead_ = false;
    reader_ = thread(&PipeArchiveLink::reader_loop, this);
    logger().log("-", "-", "ARCHIVE_START", "OK pid=" + to_string(pi_.dwProcessId));
    return true;
}

void PipeArchiveLink::reader_loop() {
    string buf;
    char tmp[512];
    for (;;) {
        DWORD got = 0;
        if (!ReadFile(from_archive_, tmp, sizeof(tmp), &got, NULL)) {
            DWORD e = GetLastError();
            if (e == ERROR_BROKEN_PIPE)
                logger().log("-", "-", "ARCHIVE_DOWN", "EOF broken_pipe");
            else
                logger().log("-", "-", "ARCHIVE_DOWN", "ERR ReadFile " + to_string(e));
            break;
        }
        if (got == 0) {
            logger().log("-", "-", "ARCHIVE_DOWN", "EOF");
            break;
        }
        buf.append(tmp, got);
        size_t pos = buf.find('\n');
        while (pos != string::npos) {
            string line = buf.substr(0, pos);
            buf.erase(0, pos + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            {
                lock_guard<mutex> lk(m_);
                replies_.push_back(line);
            }
            cv_.notify_all();
            pos = buf.find('\n');
        }
        if (buf.size() > MAX_REPLY) {
            logger().log("-", "-", "ARCHIVE_DOWN", "ERR reply_too_long");
            break;
        }
    }
    {
        lock_guard<mutex> lk(m_);
        dead_ = true;
    }
    cv_.notify_all();
}

bool PipeArchiveLink::write_all(const string& data) {
    const char* p = data.data();
    DWORD left = static_cast<DWORD>(data.size());
    while (left > 0) {
        DWORD sent = 0;
        if (!WriteFile(to_archive_, p, left, &sent, NULL) || sent == 0) return false;
        p += sent;
        left -= sent;
    }
    return true;
}

bool PipeArchiveLink::exchange(const string& request, string& reply) {
    lock_guard<mutex> call(call_m_);
    {
        lock_guard<mutex> lk(m_);
        if (dead_) return false;
        replies_.clear();
    }
    if (!write_all(request + "\n")) {
        logger().log("-", "-", "ARCHIVE_WRITE", "ERR " + to_string(GetLastError()));
        lock_guard<mutex> lk(m_);
        dead_ = true;
        return false;
    }

    chrono::steady_clock::time_point deadline =
        chrono::steady_clock::now() + chrono::milliseconds(ARCHIVE_TIMEOUT_MS);
    unique_lock<mutex> lk(m_);
    while (!dead_ && replies_.empty()) {
        if (cv_.wait_until(lk, deadline) == cv_status::timeout) break;
    }
    if (!replies_.empty()) {
        reply = replies_.front();
        replies_.pop_front();
        return true;
    }
    if (!dead_) {
        dead_ = true;
        logger().log("-", "-", "ARCHIVE_TIMEOUT", "ERR no_reply_10s");
    }
    return false;
}

ArchiveStatus PipeArchiveLink::publish(const string& id, const string& topic, const string& value) {
    string reply;
    if (!exchange("PUB;" + id + ";" + topic + ";" + value, reply)) return ArchiveStatus::HelperError;
    if (reply == "ACK;" + id) return ArchiveStatus::Ok;
    if (reply == "ERR;DUPLICATE") return ArchiveStatus::Duplicate;
    logger().log("-", id, "ARCHIVE_PUB", "ERR unexpected " + reply);
    return ArchiveStatus::HelperError;
}

bool PipeArchiveLink::probe(const string& token, string& echoed) {
    string reply;
    if (!exchange("PROBE;" + token, reply)) return false;
    if (reply.compare(0, 4, "ACK;") != 0) return false;
    echoed = reply.substr(4);
    return echoed == token;
}