// Broker (EventHub, варіант 1) — Учасник 1.
// TCP loopback 127.0.0.1, потік читання + потік запису на кожного клієнта.
//
// Правила синхронізації:
//  * mtx_ захищає clients_, subs_, counts_, seen_, pending_, all_.
//  * Під mtx_ НЕ виконується жодного send/recv і НЕ викликається Archive.
//  * Усі повідомлення клієнту йдуть через його чергу; пише в сокет лише його writer-потік
//    (тому фрагменти різних повідомлень не перемішуються).
//  * Порядок блокувань завжди: mtx_ -> Conn::m (writer-потік бере лише Conn::m).
//  * Черга клієнта обмежена (MAX_OUT_QUEUE); переповнення або таймаут запису = повільний
//    клієнт: його відключають і пишуть у журнал.

#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

#include <atomic>
#include <cctype>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "../common/logger.hpp"
#include "../common/protocol.hpp"
#include "archive_link.hpp"
#include "pipe_archive_link.hpp"

#pragma comment(lib, "Ws2_32.lib")

static constexpr size_t MAX_OUT_QUEUE = 20;  // максимум повідомлень у черзі одного клієнта
static constexpr DWORD SEND_TIMEOUT_MS = 2000;

// ---------- допоміжні перевірки ----------
static bool valid_topic(const std::string& t) { return t == "TEMP" || t == "BUILD"; }

static bool valid_client_id(const std::string& s) {
    if (s == "A" || s == "B" || s == "C") return true;
    if (s.size() >= 2 && s.size() <= 3 && s[0] == 'L' && s[1] != '0') {
        int n = 0;
        for (size_t i = 1; i < s.size(); ++i) {
            if (!std::isdigit(static_cast<unsigned char>(s[i]))) return false;
            n = n * 10 + (s[i] - '0');
        }
        return n >= 1 && n <= 10;
    }
    return false;
}

static bool parse_rid(const std::string& s, long& out) {
    if (s.empty() || s.size() > 9) return false;
    long v = 0;
    for (char ch : s) {
        if (!std::isdigit(static_cast<unsigned char>(ch))) return false;
        v = v * 10 + (ch - '0');
    }
    if (v <= 0) return false;
    out = v;
    return true;
}

// ---------- з'єднання з клієнтом ----------
struct Conn {
    SOCKET sock = INVALID_SOCKET;
    std::string id;           // логічний ID після HELLO (торкається лише reader-потік)
    bool registered = false;  // чи зареєстровано в clients_ (лише reader-потік)

    std::mutex m;  // захищає поля нижче
    std::condition_variable cv;
    std::deque<std::string> out;
    bool finish = false;  // відправити те, що в черзі, і завершити (QUIT)
    bool dead = false;    // завершити негайно (розрив / повільний клієнт)
};
using ConnPtr = std::shared_ptr<Conn>;

class Broker {
public:
    explicit Broker(ArchiveLink& archive) : archive_(archive) {
        counts_["TEMP"] = 0;
        counts_["BUILD"] = 0;
    }

    void run(SOCKET listener, const std::atomic<bool>& stop) {
        while (!stop) {
            sockaddr_in peer{};
            int len = sizeof(peer);
            SOCKET s = accept(listener, reinterpret_cast<sockaddr*>(&peer), &len);
            if (s == INVALID_SOCKET) {
                if (stop) break;
                logger().log("-", "-", "ACCEPT", "ERR wsa=" + std::to_string(WSAGetLastError()));
                Sleep(50);
                continue;
            }
            auto c = std::make_shared<Conn>();
            c->sock = s;
            {
                std::lock_guard<std::mutex> lk(mtx_);
                all_.insert(c);
            }
            std::thread(&Broker::handle_client, this, c).detach();
        }
        // коректне завершення: розбудити всі потоки та дочекатися їх
        std::unique_lock<std::mutex> lk(mtx_);
        for (auto& c : all_) shutdown(c->sock, SD_BOTH);
        idle_cv_.wait(lk, [&] { return all_.empty(); });
    }

private:
    // ---------- черга/запис ----------
    bool enqueue(const ConnPtr& c, std::string msg) {
        std::lock_guard<std::mutex> lk(c->m);
        if (c->dead || c->finish) return false;
        if (c->out.size() >= MAX_OUT_QUEUE) {
            c->dead = true;
            shutdown(c->sock, SD_BOTH);  // розбудить reader
            c->cv.notify_all();
            logger().log(c->id, "-", "SLOW_CLIENT", "DISCONNECT queue_full");
            return false;
        }
        c->out.push_back(std::move(msg));
        c->cv.notify_one();
        return true;
    }

    void writer_loop(ConnPtr c) {
        for (;;) {
            std::string msg;
            {
                std::unique_lock<std::mutex> lk(c->m);
                c->cv.wait(lk, [&] { return c->dead || c->finish || !c->out.empty(); });
                if (c->dead) return;
                if (c->out.empty()) return;  // finish і черга порожня
                msg = std::move(c->out.front());
                c->out.pop_front();
            }
            if (!proto::send_all(c->sock, msg.data(), static_cast<int>(msg.size()))) {
                {
                    std::lock_guard<std::mutex> lk(c->m);
                    c->dead = true;
                }
                shutdown(c->sock, SD_BOTH);
                logger().log(c->id, "-", "WRITE", "ERR send_failed_or_timeout");
                return;
            }
        }
    }

    void reply_ok(const ConnPtr& c, long rid, const char* op, const std::string& data = "") {
        enqueue(c, proto::res_ok(rid, data));
        logger().log(c->id, std::to_string(rid), op, "OK");
    }
    void reply_err(const ConnPtr& c, long rid, const char* op, const std::string& code) {
        enqueue(c, proto::res_err(rid, code));
        logger().log(c->id, std::to_string(rid), op, "ERR " + code);
    }

    // ---------- життєвий цикл клієнта ----------
    void handle_client(ConnPtr c) {
        DWORD tmo = SEND_TIMEOUT_MS;
        setsockopt(c->sock, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tmo), sizeof(tmo));

        std::thread writer(&Broker::writer_loop, this, c);
        proto::LineReader reader(c->sock);
        bool graceful = false;  // QUIT або фатальна помилка протоколу з відповіддю
        std::string line;

        for (;;) {
            proto::ReadResult r = reader.read_line(line);
            if (r == proto::ReadResult::Eof || r == proto::ReadResult::Error) break;  // T5
            if (r == proto::ReadResult::TooLong) {
                reply_err(c, 0, "READ", "BAD_REQUEST");
                graceful = true;
                break;
            }
            if (!handle_request(c, line)) {
                graceful = true;
                break;
            }
        }

        cleanup(c);
        logger().log(c->id, "-", "DISCONNECT", graceful ? "closed (QUIT/protocol)" : "closed without QUIT");
        {
            std::lock_guard<std::mutex> lk(c->m);
            if (graceful) c->finish = true; else c->dead = true;
            c->cv.notify_all();
        }
        writer.join();
        closesocket(c->sock);
        {
            std::lock_guard<std::mutex> lk(mtx_);
            all_.erase(c);
        }
        idle_cv_.notify_all();
    }

    // Прибирає клієнта зі спільного стану (ID, усі підписки).
    void cleanup(const ConnPtr& c) {
        std::lock_guard<std::mutex> lk(mtx_);
        if (!c->registered) return;
        auto it = clients_.find(c->id);
        if (it != clients_.end() && it->second == c) clients_.erase(it);
        for (auto& kv : subs_) kv.second.erase(c->id);
        c->registered = false;
    }

    // false => закрити з'єднання (після відправки відповіді)
    bool handle_request(const ConnPtr& c, const std::string& line) {
        std::vector<std::string> f = proto::split(line);
        long rid = 0;
        if (f.size() < 4 || f[0] != "REQ" || !parse_rid(f[1], rid)) {
            reply_err(c, 0, "PARSE", "BAD_REQUEST");
            return true;  // сеанс живий, помилка лише в цьому рядку
        }
        const std::string& cid = f[2];
        const std::string& op = f[3];
        std::vector<std::string> args(f.begin() + 4, f.end());

        if (op == "HELLO") return do_hello(c, rid, cid, args);

        if (!c->registered) {
            reply_err(c, rid, op.c_str(), "BAD_STATE");
            return true;
        }
        if (cid != c->id) {
            reply_err(c, rid, op.c_str(), "BAD_REQUEST");
            return true;
        }

        if (op == "QUIT") {
            if (!args.empty()) { reply_err(c, rid, "QUIT", "BAD_REQUEST"); return true; }
            reply_ok(c, rid, "QUIT");
            return false;
        }
        if (op == "PROBE") return do_probe(c, rid, args);
        if (op == "SUB" || op == "UNSUB") return do_sub(c, rid, op, args);
        if (op == "PUB") return do_pub(c, rid, args);
        if (op == "STATS") return do_stats(c, rid, args);

        reply_err(c, rid, op.c_str(), "UNKNOWN_OP");
        return true;
    }

    bool do_hello(const ConnPtr& c, long rid, const std::string& cid, const std::vector<std::string>& args) {
        if (!args.empty() || !valid_client_id(cid)) { reply_err(c, rid, "HELLO", "BAD_REQUEST"); return true; }
        if (c->registered) { reply_err(c, rid, "HELLO", "BAD_STATE"); return true; }
        bool dup = false;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (clients_.count(cid)) {
                dup = true;
            } else {
                c->id = cid;
                c->registered = true;
                clients_[cid] = c;
            }
        }
        if (dup) {
            logger().log(cid, std::to_string(rid), "HELLO", "ERR DUPLICATE");
            enqueue(c, proto::res_err(rid, "DUPLICATE"));
            return true;
        }
        // у відповіді PID брокера (для T1 «показати PID»)
        reply_ok(c, rid, "HELLO", std::to_string(GetCurrentProcessId()));
        return true;
    }

    bool do_probe(const ConnPtr& c, long rid, const std::vector<std::string>& args) {
        if (args.size() != 1 || args[0].empty() || args[0].size() > 64) {
            reply_err(c, rid, "PROBE", "BAD_REQUEST");
            return true;
        }
        std::string echoed;
        bool ok = archive_.probe(args[0], echoed);  // блокує, але БЕЗ mtx_
        if (ok) reply_ok(c, rid, "PROBE", echoed);
        else reply_err(c, rid, "PROBE", "HELPER_ERROR");
        return true;
    }

    bool do_sub(const ConnPtr& c, long rid, const std::string& op, const std::vector<std::string>& args) {
        if (args.size() != 1 || !valid_topic(args[0])) {
            reply_err(c, rid, op.c_str(), "BAD_REQUEST");
            return true;
        }
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (op == "SUB") subs_[args[0]].insert(c->id);  // set => повторний SUB не дублює
            else subs_[args[0]].erase(c->id);               // UNSUB ідемпотентний
        }
        reply_ok(c, rid, op.c_str(), args[0]);
        return true;
    }

    bool do_pub(const ConnPtr& c, long rid, const std::vector<std::string>& args) {
        if (args.size() != 3 || args[0].empty() || args[0].size() > 32 || !valid_topic(args[1]) ||
            args[2].empty()) {
            reply_err(c, rid, "PUB", "BAD_REQUEST");
            return true;
        }
        const std::string& eid = args[0];
        const std::string& topic = args[1];
        const std::string& value = args[2];

        // 1) резервуємо event_id (захист від двох одночасних PUB з однаковим id)
        bool duplicate = false;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            if (seen_.count(eid) || pending_.count(eid)) duplicate = true;
            else pending_.insert(eid);
        }
        if (duplicate) {
            reply_err(c, rid, "PUB", "DUPLICATE");
            return true;
        }

        // 2) Archive: блокуюче очікування ACK — поза м'ютексом
        ArchiveStatus st = archive_.publish(eid, topic, value);

        // 3) фіксація стану + розсилка (лише кладемо в черги, без I/O)
        std::vector<std::pair<std::string, bool>> deliveries;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            pending_.erase(eid);
            if (st == ArchiveStatus::Ok) {
                seen_.insert(eid);
                counts_[topic]++;
                const std::string evt = proto::evt_event(eid, topic, value);
                for (const std::string& sid : subs_[topic]) {
                    auto it = clients_.find(sid);
                    if (it == clients_.end()) continue;
                    deliveries.emplace_back(sid, enqueue(it->second, evt));
                }
            } else if (st == ArchiveStatus::Duplicate) {
                seen_.insert(eid);
            }
        }
        for (auto& d : deliveries)
            logger().log(d.first, eid, "EVT_DELIVER", d.second ? "OK queued" : "FAIL not_delivered");

        if (st == ArchiveStatus::Ok) reply_ok(c, rid, "PUB", eid);
        else if (st == ArchiveStatus::Duplicate) reply_err(c, rid, "PUB", "DUPLICATE");
        else reply_err(c, rid, "PUB", "HELPER_ERROR");
        return true;
    }

    bool do_stats(const ConnPtr& c, long rid, const std::vector<std::string>& args) {
        if (!args.empty()) { reply_err(c, rid, "STATS", "BAD_REQUEST"); return true; }
        std::string data;
        {
            std::lock_guard<std::mutex> lk(mtx_);
            size_t subs = 0;
            for (auto& kv : subs_) subs += kv.second.size();
            data = "TEMP=" + std::to_string(counts_["TEMP"]) + ";BUILD=" + std::to_string(counts_["BUILD"]) +
                   ";SUBS=" + std::to_string(subs);
        }
        reply_ok(c, rid, "STATS", data);
        return true;
    }

    ArchiveLink& archive_;

    std::mutex mtx_;
    std::condition_variable idle_cv_;
    std::map<std::string, ConnPtr> clients_;             // активні client_id
    std::map<std::string, std::set<std::string>> subs_;  // тема -> множина client_id
    std::map<std::string, long> counts_;                 // тема -> прийняті події
    std::set<std::string> seen_;                         // прийняті event_id
    std::set<std::string> pending_;                      // event_id, що чекають ACK Archive
    std::set<ConnPtr> all_;                              // усі живі з'єднання
};

// ---------- запуск ----------
static std::atomic<bool> g_stop{false};
static SOCKET g_listener = INVALID_SOCKET;

static BOOL WINAPI ctrl_handler(DWORD) {
    g_stop = true;
    if (g_listener != INVALID_SOCKET) closesocket(g_listener);
    return TRUE;
}

int main(int argc, char** argv) {
    int port = 50707;
    for (int i = 1; i + 1 < argc; ++i)
        if (std::string(argv[i]) == "--port") port = std::atoi(argv[i + 1]);
    if (port < 1024 || port > 65535) {
        std::cerr << "Usage: broker --port <1024..65535>\n";
        return 2;
    }

    logger().init("journal.csv", "Broker");

    PipeArchiveLink archive;
    if (!archive.start()) {
        std::cerr << "Archive start failed\n";
        return 1;
    }

    WSADATA wsa{};
    int rc = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (rc != 0) {
        std::cerr << "WSAStartup failed: " << rc << "\n";
        return 1;
    }

    SOCKET ls = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (ls == INVALID_SOCKET) {
        std::cerr << "socket failed: " << WSAGetLastError() << "\n";
        WSACleanup();
        return 1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<u_short>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);  // ТІЛЬКИ loopback, не 0.0.0.0

    if (bind(ls, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR ||
        listen(ls, SOMAXCONN) == SOCKET_ERROR) {
        std::cerr << "bind/listen failed: " << WSAGetLastError() << "\n";
        closesocket(ls);
        WSACleanup();
        return 1;
    }
    g_listener = ls;
    SetConsoleCtrlHandler(ctrl_handler, TRUE);

    std::cout << "Broker PID " << GetCurrentProcessId() << " listening on 127.0.0.1:" << port << "\n";
    logger().log("-", "-", "START", "OK port=" + std::to_string(port));

    Broker broker(archive);
    broker.run(ls, g_stop);

    logger().log("-", "-", "STOP", "OK");
    WSACleanup();
    return 0;
}
