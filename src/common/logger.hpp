// logger.hpp — ТИМЧАСОВИЙ потокобезпечний логер у journal.csv.
// Власник: Учасник 4. Інтерфейс: logger().init(path, role); logger().log(client_id, ref, op, result).
#pragma once

#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>

#include <chrono>
#include <ctime>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>

class Logger {
public:
    void init(const std::string& path, const std::string& role) {
        std::lock_guard<std::mutex> lk(m_);
        role_ = role;
        bool fresh;
        {
            std::ifstream in(path, std::ios::ate | std::ios::binary);
            fresh = !in.good() || in.tellg() == std::streampos(0);
        }
        f_.open(path, std::ios::app);
        if (fresh && f_) f_ << "time,pid,role,client_id,request_id_or_event,operation,result\n";
        f_.flush();
    }

    void log(const std::string& client_id, const std::string& ref,
             const std::string& op, const std::string& result) {
        using namespace std::chrono;
        auto now = system_clock::now();
        std::time_t t = system_clock::to_time_t(now);
        long long ms = duration_cast<milliseconds>(now.time_since_epoch()).count() % 1000;
        std::tm tmv{};
        localtime_s(&tmv, &t);
        char tbuf[32];
        std::strftime(tbuf, sizeof(tbuf), "%Y-%m-%d %H:%M:%S", &tmv);

        std::string line = std::string(tbuf) + "." + pad3(ms) + "," +
                           std::to_string(GetCurrentProcessId()) + "," + role_ + "," +
                           clean(client_id) + "," + clean(ref) + "," + clean(op) + "," +
                           clean(result);
        std::lock_guard<std::mutex> lk(m_);
        if (f_) {
            f_ << line << "\n";
            f_.flush();
        }
        std::cout << line << std::endl;
    }

private:
    static std::string pad3(long long v) {
        std::string s = std::to_string(v);
        while (s.size() < 3) s = "0" + s;
        return s;
    }
    static std::string clean(std::string s) {
        for (char& c : s)
            if (c == ',' || c == '\n' || c == '\r') c = ' ';
        return s;
    }

    std::mutex m_;
    std::ofstream f_;
    std::string role_ = "Broker";
};

inline Logger& logger() {
    static Logger l;
    return l;
}
