// protocol.hpp — ТИМЧАСОВА мінімальна версія спільного модуля протоколу.
// Власник: Учасник 2. Коли він віддасть свою версію — замінити цей файл,
// зберігши імена функцій (або поправити виклики в broker/main.cpp).
#pragma once

#include <winsock2.h>
#include <ws2tcpip.h>

#include <cstddef>
#include <string>
#include <vector>

namespace proto {

constexpr size_t MAX_REQ = 512;    // запит, включно з LF
constexpr size_t MAX_RESP = 4096;  // відповідь/подія, включно з LF

// Передає весь буфер (send може відправити лише частину).
inline bool send_all(SOCKET s, const char* buf, int len) {
    while (len > 0) {
        int n = send(s, buf, len, 0);
        if (n == SOCKET_ERROR || n == 0) return false;
        buf += n;
        len -= n;
    }
    return true;
}

enum class ReadResult { Line, Eof, Error, TooLong };

// Накопичує байти з TCP і віддає по одному рядку до '\n' (без LF/CR).
class LineReader {
public:
    explicit LineReader(SOCKET s, size_t max_len = MAX_REQ) : s_(s), max_(max_len) {}

    ReadResult read_line(std::string& out) {
        for (;;) {
            size_t pos = buf_.find('\n');
            if (pos != std::string::npos) {
                if (pos + 1 > max_) return ReadResult::TooLong;
                out.assign(buf_, 0, pos);
                buf_.erase(0, pos + 1);
                if (!out.empty() && out.back() == '\r') out.pop_back();
                return ReadResult::Line;
            }
            if (buf_.size() >= max_) return ReadResult::TooLong;
            char tmp[512];
            int n = recv(s_, tmp, sizeof(tmp), 0);
            if (n == 0) return ReadResult::Eof;
            if (n == SOCKET_ERROR) return ReadResult::Error;
            buf_.append(tmp, static_cast<size_t>(n));
        }
    }

private:
    SOCKET s_;
    size_t max_;
    std::string buf_;
};

// Розбиття по ';' (порожні поля зберігаються).
inline std::vector<std::string> split(const std::string& s, char d = ';') {
    std::vector<std::string> r;
    size_t start = 0;
    for (;;) {
        size_t p = s.find(d, start);
        if (p == std::string::npos) {
            r.push_back(s.substr(start));
            break;
        }
        r.push_back(s.substr(start, p - start));
        start = p + 1;
    }
    return r;
}

// RES;<rid>;OK[;data]\n
inline std::string res_ok(long rid, const std::string& data = "") {
    std::string m = "RES;" + std::to_string(rid) + ";OK";
    if (!data.empty()) m += ";" + data;
    m += "\n";
    return m;
}

// RES;<rid>;ERR;<code>\n
inline std::string res_err(long rid, const std::string& code) {
    return "RES;" + std::to_string(rid) + ";ERR;" + code + "\n";
}

// EVT;EVENT;<id>;<topic>;<value>\n
inline std::string evt_event(const std::string& id, const std::string& topic,
                             const std::string& value) {
    return "EVT;EVENT;" + id + ";" + topic + ";" + value + "\n";
}

}  // namespace proto
