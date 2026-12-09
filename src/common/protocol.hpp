// protocol.hpp — спільний модуль протоколу EventHub (ЛР №7, варіант 1).
// Власник: Учасник 2. Використовують Broker і Client (див. README, розділ «Протокол»).
//
// Кадр: UTF-8 рядок, поля через ';', кінець LF.
//   REQ;<request_id>;<client_id>;<OP>;<arg1>;...
//   RES;<request_id>;OK[;<data>...]
//   RES;<request_id>;ERR;<code>
//   EVT;EVENT;<event_id>;<topic>;<value>
//
// Імена, якими вже користується broker/main.cpp, збережено:
//   MAX_REQ, MAX_RESP, send_all, ReadResult, LineReader, split, res_ok, res_err, evt_event.
// Header-only: достатньо #include — CMake-ціль Broker змінювати не потрібно.
// Основна ОС — Windows (Winsock); гілка #else (POSIX) — для порівняння API у звіті.
#pragma once

#include <cstddef>
#include <string>
#include <vector>

#ifdef _WIN32
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #ifndef NOMINMAX
    #define NOMINMAX
  #endif
  #include <winsock2.h>  // обов'язково до windows.h
  #include <ws2tcpip.h>
  #include <cstring>
  #ifdef _MSC_VER
    #pragma comment(lib, "Ws2_32.lib")
  #endif
  using socket_t = SOCKET;
  constexpr socket_t BAD_SOCKET = INVALID_SOCKET;
#else
  #include <arpa/inet.h>
  #include <cerrno>
  #include <cstring>
  #include <netinet/in.h>
  #include <sys/socket.h>
  #include <unistd.h>
  using socket_t = int;
  constexpr socket_t BAD_SOCKET = -1;
#endif

namespace proto {

// ---------- Обмеження (включно з LF) ----------
constexpr std::size_t MAX_REQ = 512;    // запит клієнта
constexpr std::size_t MAX_RESP = 4096;  // відповідь / подія
constexpr int REPLY_TIMEOUT_MS = 10000; // скінченне очікування відповіді (PROBE — до 10 с)

// ---------- Коди помилок ----------
namespace err {
inline const char* const BAD_REQUEST  = "BAD_REQUEST";
inline const char* const UNKNOWN_OP   = "UNKNOWN_OP";
inline const char* const NOT_FOUND    = "NOT_FOUND";
inline const char* const CONFLICT     = "CONFLICT";
inline const char* const BAD_STATE    = "BAD_STATE";
inline const char* const DUPLICATE    = "DUPLICATE";
inline const char* const HELPER_ERROR = "HELPER_ERROR";
inline const char* const BUSY         = "BUSY";
}  // namespace err

enum class ReadResult {
    Line,     // повний рядок (без LF; CR перед LF вилучено)
    Eof,      // peer закрив з'єднання (recv == 0)
    Error,    // помилка recv (код — last_error())
    TooLong   // рядок довший за ліміт — відкинуто до наступного LF, читати можна далі
};

class LineReader {
public:
    explicit LineReader(socket_t s, std::size_t max_len = MAX_REQ) : s_(s), max_(max_len) {}
    inline ReadResult read_line(std::string& out);
    int last_error() const { return last_error_; }

private:
    socket_t s_;
    std::size_t max_;
    std::string buf_;          // байти, що ще не склали повний рядок
    bool discarding_ = false;  // пропускаємо задовгий рядок до LF
    int last_error_ = 0;
};

enum class Kind { REQ, RES, EVT };

struct Message {
    Kind kind = Kind::REQ;
    unsigned long request_id = 0;   // REQ, RES (RES;0 — відповідь на нерозібраний рядок)
    std::string client_id;          // REQ
    std::string op;                 // REQ: операція; EVT: тип події
    bool ok = false;                // RES
    std::string error;              // RES ERR: код
    std::vector<std::string> args;  // REQ: аргументи; RES OK: дані; EVT: дані
};

// ======================= Мережа =======================

inline bool net_init() {
#ifdef _WIN32
    WSADATA wsa{};
    return WSAStartup(MAKEWORD(2, 2), &wsa) == 0;  // код помилки повертається напряму
#else
    return true;
#endif
}

inline void net_cleanup() {
#ifdef _WIN32
    WSACleanup();
#endif
}

inline void close_socket(socket_t s) {
    if (s == BAD_SOCKET) return;
#ifdef _WIN32
    closesocket(s);  // SOCKET — не HANDLE, CloseHandle не можна
#else
    close(s);
#endif
}

inline void shutdown_socket(socket_t s) {
    if (s == BAD_SOCKET) return;
#ifdef _WIN32
    shutdown(s, SD_BOTH);
#else
    shutdown(s, SHUT_RDWR);
#endif
}

inline int last_net_error() {
#ifdef _WIN32
    return WSAGetLastError();
#else
    return errno;
#endif
}

inline std::string net_error_text(int code) {
#ifdef _WIN32
    return "WSA " + std::to_string(code);
#else
    return std::string(std::strerror(code)) + " (errno " + std::to_string(code) + ")";
#endif
}

inline socket_t connect_loopback(unsigned short port) {
#ifdef _WIN32
    socket_t s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
#else
    socket_t s = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
#endif
    if (s == BAD_SOCKET) return BAD_SOCKET;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);  // порт у мережевому порядку байтів
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        connect(s, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
        int e = last_net_error();
        close_socket(s);
#ifdef _WIN32
        WSASetLastError(e);
#else
        errno = e;
#endif
        return BAD_SOCKET;
    }
    return s;
}

// ======================= Передача =======================

inline bool send_all(socket_t s, const char* buf, std::size_t len) {
    while (len > 0) {
#ifdef _WIN32
        int chunk = static_cast<int>(len > 65536 ? 65536 : len);  // у Winsock len має тип int
        int n = send(s, buf, chunk, 0);
        if (n == SOCKET_ERROR || n == 0) return false;
#else
        ssize_t n = send(s, buf, len, MSG_NOSIGNAL);  // EPIPE замість SIGPIPE
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
#endif
        buf += n;  // send міг передати лише частину — досилаємо залишок
        len -= static_cast<std::size_t>(n);
    }
    return true;
}

inline bool send_all(socket_t s, const std::string& frame) {
    return send_all(s, frame.data(), frame.size());
}

// ======================= Приймання =======================

ReadResult LineReader::read_line(std::string& out) {
    for (;;) {
        std::size_t pos = buf_.find('\n');
        if (pos != std::string::npos) {
            if (discarding_) {  // знайшли кінець задовгого рядка
                buf_.erase(0, pos + 1);
                discarding_ = false;
                return ReadResult::TooLong;
            }
            if (pos + 1 > max_) {  // рядок разом із LF перевищує ліміт
                buf_.erase(0, pos + 1);
                return ReadResult::TooLong;
            }
            out.assign(buf_, 0, pos);
            buf_.erase(0, pos + 1);  // решта — початок наступного кадру
            if (!out.empty() && out.back() == '\r') out.pop_back();
            return ReadResult::Line;
        }
        // LF ще немає, а ліміт вичерпано: рядок задовгий, далі пропускаємо до LF
        if (discarding_) buf_.clear();
        else if (buf_.size() >= max_) { buf_.clear(); discarding_ = true; }

        char tmp[1024];
#ifdef _WIN32
        int n = recv(s_, tmp, static_cast<int>(sizeof(tmp)), 0);
        if (n == 0) return ReadResult::Eof;
        if (n == SOCKET_ERROR) { last_error_ = WSAGetLastError(); return ReadResult::Error; }
#else
        ssize_t n = recv(s_, tmp, sizeof(tmp), 0);
        if (n == 0) return ReadResult::Eof;
        if (n < 0) {
            if (errno == EINTR) continue;
            last_error_ = errno;
            return ReadResult::Error;
        }
#endif
        buf_.append(tmp, static_cast<std::size_t>(n));  // один recv != одне повідомлення
    }
}

// ======================= Розбір =======================

inline std::vector<std::string> split(const std::string& s, char d = ';') {
    std::vector<std::string> r;
    std::size_t start = 0;
    for (;;) {
        std::size_t p = s.find(d, start);
        if (p == std::string::npos) { r.push_back(s.substr(start)); break; }
        r.push_back(s.substr(start, p - start));
        start = p + 1;
    }
    return r;
}

inline bool valid_field(const std::string& f) {
    if (f.empty()) return false;
    for (char c : f)
        if (c == ';' || c == '\r' || c == '\n') return false;
    return true;
}

inline bool parse_rid(const std::string& s, unsigned long& out, bool allow_zero = false) {
    if (s.empty() || s.size() > 9) return false;
    unsigned long v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        v = v * 10 + static_cast<unsigned long>(c - '0');
    }
    if (v == 0 && !allow_zero) return false;
    out = v;
    return true;
}

static inline bool fail(std::string* why, const char* text) {
    if (why) *why = text;
    return false;
}

inline bool parse(const std::string& line, Message& m, std::string* why = nullptr) {
    m = Message{};
    if (line.empty()) return fail(why, "empty line");
    std::vector<std::string> f = split(line);
    for (const auto& x : f)
        if (x.empty()) return fail(why, "empty field");

    if (f[0] == "REQ") {
        if (f.size() < 4) return fail(why, "REQ: need id;client;op");
        m.kind = Kind::REQ;
        if (!parse_rid(f[1], m.request_id)) return fail(why, "bad request_id");
        m.client_id = f[2];
        m.op = f[3];
        m.args.assign(f.begin() + 4, f.end());
        return true;
    }
    if (f[0] == "RES") {
        if (f.size() < 3) return fail(why, "RES: need id;status");
        m.kind = Kind::RES;
        if (!parse_rid(f[1], m.request_id, true)) return fail(why, "bad request_id");
        if (f[2] == "OK") {
            m.ok = true;
            m.args.assign(f.begin() + 3, f.end());
            return true;
        }
        if (f[2] == "ERR" && f.size() == 4) {
            m.error = f[3];
            return true;
        }
        return fail(why, "status must be OK or ERR;<code>");
    }
    if (f[0] == "EVT") {
        if (f.size() < 2) return fail(why, "EVT: need type");
        m.kind = Kind::EVT;
        m.op = f[1];
        m.args.assign(f.begin() + 2, f.end());
        return true;
    }
    return fail(why, "unknown message kind");
}

// ======================= Формування =======================

inline std::string make_req(unsigned long rid, const std::string& client_id, const std::string& op,
                            const std::vector<std::string>& args = {}) {
    if (!valid_field(client_id) || !valid_field(op)) return "";
    std::string m = "REQ;" + std::to_string(rid) + ";" + client_id + ";" + op;
    for (const auto& a : args) {
        if (!valid_field(a)) return "";
        m += ";" + a;
    }
    m += "\n";
    return m.size() <= MAX_REQ ? m : "";
}

inline std::string res_ok(long rid, const std::string& data = "") {
    std::string m = "RES;" + std::to_string(rid) + ";OK";
    if (!data.empty()) m += ";" + data;
    return m + "\n";
}

inline std::string res_err(long rid, const std::string& code) {
    return "RES;" + std::to_string(rid) + ";ERR;" + code + "\n";
}

inline std::string evt_event(const std::string& id, const std::string& topic, const std::string& value) {
    return "EVT;EVENT;" + id + ";" + topic + ";" + value + "\n";
}

}  // namespace proto
