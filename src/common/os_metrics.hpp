// os_metrics.hpp — зняття системних метрик процесу (CPU user+kernel та RAM).
// Власник: Учасник 4. Основна ОС — Windows (GetProcessTimes, GetProcessMemoryInfo);
// гілка #else (Linux /proc) — для порівняння API у звіті.
#pragma once

#include <cstdint>

#ifdef _WIN32
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #ifndef NOMINMAX
    #define NOMINMAX
  #endif
  #include <windows.h>
  #include <psapi.h>
  #ifdef _MSC_VER
    #pragma comment(lib, "Psapi.lib")
  #endif
#else
  #include <ctime>
  #include <fstream>
  #include <sstream>
  #include <string>
  #include <unistd.h>
  #include <vector>
#endif

namespace metrics {

struct ProcessMetrics {
    double cpu_ms = 0.0;    // сумарний час CPU (user + kernel), мс
    uint64_t ram_kb = 0;    // резидентна пам'ять (WorkingSetSize / VmRSS), КБ
    bool ok = false;
};

#ifdef _WIN32
inline double filetime_to_ms(const FILETIME& ft) {
    ULARGE_INTEGER uli{};
    uli.LowPart = ft.dwLowDateTime;
    uli.HighPart = ft.dwHighDateTime;
    return static_cast<double>(uli.QuadPart) / 10000.0;  // 100 нс -> мс
}

inline ProcessMetrics get_process_metrics(unsigned long pid = 0) {
    ProcessMetrics m{};
    HANDLE h = nullptr;
    bool close_needed = false;

    if (pid == 0) {
        h = GetCurrentProcess();
    } else {
        h = OpenProcess(PROCESS_QUERY_INFORMATION | PROCESS_VM_READ, FALSE, pid);
        if (!h) {
            h = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, FALSE, pid);
        }
        if (!h) return m;
        close_needed = true;
    }

    FILETIME create_t{}, exit_t{}, kernel_t{}, user_t{};
    bool cpu_ok = GetProcessTimes(h, &create_t, &exit_t, &kernel_t, &user_t) != 0;

    PROCESS_MEMORY_COUNTERS pmc{};
    pmc.cb = sizeof(pmc);
    bool mem_ok = GetProcessMemoryInfo(h, &pmc, sizeof(pmc)) != 0;

    if (close_needed) CloseHandle(h);

    if (cpu_ok && mem_ok) {
        m.cpu_ms = filetime_to_ms(kernel_t) + filetime_to_ms(user_t);
        m.ram_kb = static_cast<uint64_t>(pmc.WorkingSetSize) / 1024ULL;
        m.ok = true;
    }
    return m;
}
#else
inline ProcessMetrics get_process_metrics(unsigned long pid = 0) {
    ProcessMetrics m{};
    bool cpu_ok = false;
    bool mem_ok = false;

    if (pid == 0) {
        timespec ts{};
        if (clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts) == 0) {
            m.cpu_ms = static_cast<double>(ts.tv_sec) * 1000.0 +
                       static_cast<double>(ts.tv_nsec) / 1e6;
            cpu_ok = true;
        }
    } else {
        std::ifstream st("/proc/" + std::to_string(pid) + "/stat");
        std::string line;
        if (st && std::getline(st, line)) {
            std::size_t rp = line.rfind(')');
            if (rp != std::string::npos && rp + 2 < line.size()) {
                std::istringstream iss(line.substr(rp + 2));
                std::vector<std::string> f;
                std::string tok;
                while (iss >> tok) f.push_back(tok);
                if (f.size() > 12) {
                    uint64_t utime = std::stoull(f[11]);
                    uint64_t stime = std::stoull(f[12]);
                    long ticks = sysconf(_SC_CLK_TCK);
                    if (ticks > 0) {
                        m.cpu_ms = (static_cast<double>(utime + stime) /
                                    static_cast<double>(ticks)) * 1000.0;
                        cpu_ok = true;
                    }
                }
            }
        }
    }

    std::string spath = (pid == 0)
        ? "/proc/self/status"
        : ("/proc/" + std::to_string(pid) + "/status");
    std::ifstream sf(spath);
    std::string sline;
    while (sf && std::getline(sf, sline)) {
        if (sline.rfind("VmRSS:", 0) == 0) {
            std::istringstream iss(sline.substr(6));
            uint64_t kb = 0;
            if (iss >> kb) {
                m.ram_kb = kb;
                mem_ok = true;
            }
            break;
        }
    }

    m.ok = cpu_ok && mem_ok;
    return m;
}
#endif

}  // namespace metrics
