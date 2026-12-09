// logger.hpp — потоко- та міжпроцесно-безпечний логер у journal.csv.
// Власник: Учасник 4.
// Інтерфейс: logger().init(path, role); logger().log(client_id, ref, op, result).
#pragma once

#ifdef _WIN32
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #ifndef NOMINMAX
    #define NOMINMAX
  #endif
  #include <windows.h>
#else
  #include <unistd.h>
#endif

#include <chrono>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>

class Logger {
public:
    void init(const std::string& path, const std::string& role, bool echo_console = true) {
        std::lock_guard<std::mutex> lk(m_);
        path_ = path;
        role_ = role;
        echo_console_ = echo_console;
        initialized_ = true;

#ifdef _WIN32
        if (!ipc_mutex_) {
            ipc_mutex_ = CreateMutexA(nullptr, FALSE, "Local\\EventHubJournalMutex");
        }
#endif
        ensure_header_locked();
    }

    void set_console(bool enabled) {
        std::lock_guard<std::mutex> lk(m_);
        echo_console_ = enabled;
    }

    void log(const std::string& client_id, const std::string& ref,
             const std::string& op, const std::string& result) {
        const std::string line = make_timestamp() + "," +
                                 std::to_string(current_pid()) + "," +
                                 clean(role_) + "," +
                                 clean(client_id) + "," +
                                 clean(ref) + "," +
                                 clean(op) + "," +
                                 clean(result) + "\n";

        std::lock_guard<std::mutex> lk(m_);
        if (initialized_) {
            append_line_locked(line);
        }
        if (echo_console_) {
            std::cout << line;
            std::cout.flush();
        }
    }

    ~Logger() {
#ifdef _WIN32
        if (ipc_mutex_) {
            CloseHandle(ipc_mutex_);
            ipc_mutex_ = nullptr;
        }
#endif
    }

private:
    static constexpr const char* kHeader =
        "time,pid,role,client_id,request_id_or_event,operation,result\n";

    static unsigned long current_pid() {
#ifdef _WIN32
        return static_cast<unsigned long>(GetCurrentProcessId());
#else
        return static_cast<unsigned long>(getpid());
#endif
    }

    static std::string make_timestamp() {
        using namespace std::chrono;
        auto now = system_clock::now();
        std::time_t t = system_clock::to_time_t(now);
        long long ms = duration_cast<milliseconds>(now.time_since_epoch()).count() % 1000;
        if (ms < 0) ms += 1000;

        std::tm tmv{};
#ifdef _WIN32
        localtime_s(&tmv, &t);
#else
        localtime_r(&t, &tmv);
#endif
        std::ostringstream oss;
        oss << std::put_time(&tmv, "%Y-%m-%d %H:%M:%S")
            << '.' << std::setfill('0') << std::setw(3) << ms;
        return oss.str();
    }

    static std::string clean(std::string s) {
        for (char& c : s) {
            if (c == ',' || c == '\n' || c == '\r') c = ' ';
        }
        return s;
    }

    void ensure_header_locked() {
#ifdef _WIN32
        if (ipc_mutex_) WaitForSingleObject(ipc_mutex_, 2000);
        HANDLE h = CreateFileA(path_.c_str(), FILE_APPEND_DATA,
                               FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr,
                               OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h != INVALID_HANDLE_VALUE) {
            LARGE_INTEGER sz{};
            if (GetFileSizeEx(h, &sz) && sz.QuadPart == 0) {
                DWORD written = 0;
                WriteFile(h, kHeader, static_cast<DWORD>(std::char_traits<char>::length(kHeader)),
                          &written, nullptr);
            }
            CloseHandle(h);
        }
        if (ipc_mutex_) ReleaseMutex(ipc_mutex_);
#else
        std::ifstream in(path_, std::ios::ate | std::ios::binary);
        bool fresh = !in.good() || in.tellg() == std::streampos(0);
        in.close();
        if (fresh) {
            std::ofstream out(path_, std::ios::app);
            if (out) out << kHeader;
        }
#endif
    }

    void append_line_locked(const std::string& line) {
#ifdef _WIN32
        if (ipc_mutex_) WaitForSingleObject(ipc_mutex_, 2000);
        HANDLE h = CreateFileA(path_.c_str(), FILE_APPEND_DATA,
                               FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr,
                               OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h != INVALID_HANDLE_VALUE) {
            DWORD written = 0;
            WriteFile(h, line.data(), static_cast<DWORD>(line.size()), &written, nullptr);
            CloseHandle(h);
        }
        if (ipc_mutex_) ReleaseMutex(ipc_mutex_);
#else
        std::ofstream out(path_, std::ios::app);
        if (out) {
            out << line;
            out.flush();
        }
#endif
    }

    std::mutex m_;
    std::string path_ = "journal.csv";
    std::string role_ = "Broker";
    bool echo_console_ = true;
    bool initialized_ = false;
#ifdef _WIN32
    HANDLE ipc_mutex_ = nullptr;
#endif
};

inline Logger& logger() {
    static Logger l;
    return l;
}
