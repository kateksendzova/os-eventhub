// client/main.cpp — консольний клієнт EventHub (ЛР №7, варіант 1). Учасник 2.
//
// Запуск:  client --port 50707 --id A [--timeout 10000]
// Команди (вводяться через пробіл, перетворюються на REQ;id;client;OP;...):
//   SUB TEMP | UNSUB TEMP | PUB E1 TEMP 21 | STATS | PROBE tok1 | QUIT
// Ctrl+C / закриття вікна — розрив без QUIT (тест T5).
// Локальні команди (на сервер не надсилаються):
//   WAITEVT n [ms]  — дочекатися n нових подій EVT (або тайм-аут, типово 10 с)
//   HELP
//
// Потоки: головний — ввід користувача і надсилання REQ (єдиний писач у сокет);
//         reader  — читає ВСІ кадри: RES передає головному, EVT друкує одразу.
#include "../common/protocol.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
  #include <windows.h>
  static unsigned long my_pid() { return GetCurrentProcessId(); }
#else
  #include <unistd.h>
  static unsigned long my_pid() { return static_cast<unsigned long>(getpid()); }
#endif

namespace {

std::mutex g_out;  // щоб рядки з двох потоків не перемішувались
void say(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_out);
    std::cout << s << std::endl;
}

// Стан, спільний для головного потоку та потоку читання.
struct Shared {
    std::mutex m;
    std::condition_variable cv;
    bool connected = true;
    bool quitting = false;          // надіслано QUIT — закриття сервером очікуване
    unsigned long waiting_id = 0;   // ID запиту, на який чекаємо (0 — не чекаємо)
    bool have_res = false;
    proto::Message res;
    unsigned long events = 0;       // лічильник отриманих EVT
};

std::string join_args(const std::vector<std::string>& a, const char* sep = ";") {
    std::string s;
    for (std::size_t i = 0; i < a.size(); ++i) { if (i) s += sep; s += a[i]; }
    return s;
}

void print_event(const proto::Message& m) {
    if (m.op == "EVENT" && m.args.size() == 3)
        say("  >> [EVENT] " + m.args[0] + "  topic=" + m.args[1] + "  value=" + m.args[2]);
    else
        say("  >> [EVT " + m.op + "] " + join_args(m.args));
}

// ---------- Потік читання ----------
void reader_loop(socket_t s, Shared& sh) {
    proto::LineReader rd(s, proto::MAX_RESP);
    std::string line;
    for (;;) {
        proto::ReadResult st = rd.read_line(line);
        if (st == proto::ReadResult::TooLong) {
            say("[!] Від сервера надійшов задовгий кадр (> 4096 байтів) — відкинуто");
            continue;
        }
        if (st != proto::ReadResult::Line) {
            bool expected;
            {
                std::lock_guard<std::mutex> lk(sh.m);
                if (!sh.connected) return;         // ми самі закрили з'єднання
                sh.connected = false;
                expected = sh.quitting && st == proto::ReadResult::Eof;
            }
            sh.cv.notify_all();
            if (expected) return;                  // нормальне закриття після QUIT
            if (st == proto::ReadResult::Eof)
                say("[!] Сервер закрив з'єднання (EOF). Натисніть Enter для виходу.");
            else
                say("[!] Помилка читання: " + proto::net_error_text(rd.last_error()) +
                    ". Натисніть Enter для виходу.");
            return;
        }

        proto::Message msg;
        std::string why;
        if (!proto::parse(line, msg, &why)) {
            say("[!] Некоректний кадр від сервера (" + why + "): " + line);
            continue;
        }
        if (msg.kind == proto::Kind::EVT) {
            print_event(msg);
            { std::lock_guard<std::mutex> lk(sh.m); ++sh.events; }
            sh.cv.notify_all();
        } else if (msg.kind == proto::Kind::RES) {
            std::unique_lock<std::mutex> lk(sh.m);
            // RES;0 — брокер не зміг розібрати рядок; це відповідь на наш поточний запит
            if (sh.waiting_id != 0 &&
                (msg.request_id == sh.waiting_id || msg.request_id == 0)) {
                sh.res = msg;
                sh.have_res = true;
                lk.unlock();
                sh.cv.notify_all();
            } else {
                lk.unlock();
                say("[!] Відповідь без очікуваного запиту (id=" +
                    std::to_string(msg.request_id) + "): " + line);
            }
        } else {
            say("[!] Сервер надіслав REQ — ігнорується: " + line);
        }
    }
}

// ---------- Клієнт ----------
class Client {
public:
    Client(socket_t s, std::string id, int timeout_ms)
        : s_(s), id_(std::move(id)), timeout_ms_(timeout_ms) {}

    void start() { reader_ = std::thread(reader_loop, s_, std::ref(sh_)); }

    bool connected() {
        std::lock_guard<std::mutex> lk(sh_.m);
        return sh_.connected;
    }

    // Результат одного запиту.
    enum class Outcome { Ok, Err, Timeout, Disconnected, SendFailed, BadInput };

    // Надіслати REQ і чекати RES із тим самим ID (один незавершений запит на з'єднання).
    Outcome request(const std::string& op, const std::vector<std::string>& args,
                    proto::Message& out) {
        unsigned long id = next_id_++;
        std::string frame = proto::make_req(id, id_, op, args);  // з LF, <= 512 байтів
        if (frame.empty()) return Outcome::BadInput;

        {
            std::lock_guard<std::mutex> lk(sh_.m);
            if (!sh_.connected) return Outcome::Disconnected;
            sh_.waiting_id = id;
            sh_.have_res = false;
            if (op == "QUIT") sh_.quitting = true;
        }
        if (!proto::send_all(s_, frame)) {
            std::lock_guard<std::mutex> lk(sh_.m);
            sh_.waiting_id = 0;
            return Outcome::SendFailed;
        }

        std::unique_lock<std::mutex> lk(sh_.m);
        bool done = sh_.cv.wait_for(lk, std::chrono::milliseconds(timeout_ms_),
                                    [&] { return sh_.have_res || !sh_.connected; });
        sh_.waiting_id = 0;
        if (sh_.have_res) {
            out = sh_.res;
            sh_.have_res = false;
            return out.ok ? Outcome::Ok : Outcome::Err;
        }
        return done ? Outcome::Disconnected : Outcome::Timeout;
    }

    // WAITEVT: чекати n нових подій, спираючись на фактичні EVT, з обмеженим тайм-аутом.
    void wait_events(unsigned long n, int ms) {
        std::unique_lock<std::mutex> lk(sh_.m);
        unsigned long target = sh_.events + n;
        bool ok = sh_.cv.wait_for(lk, std::chrono::milliseconds(ms),
                                  [&] { return sh_.events >= target || !sh_.connected; });
        unsigned long got = sh_.events - (target - n);
        lk.unlock();
        if (ok && got >= n) say("[i] Отримано очікувані події: " + std::to_string(got));
        else say("[!] WAITEVT: отримано " + std::to_string(got) + " з " + std::to_string(n) +
                 (connected() ? " (тайм-аут)" : " (з'єднання розірване)"));
    }

    // Коректне завершення: розблокувати reader (shutdown), дочекатися, закрити сокет.
    void stop() {
        {
            std::lock_guard<std::mutex> lk(sh_.m);
            sh_.connected = false;
        }
        proto::shutdown_socket(s_);
        if (reader_.joinable()) reader_.join();
        proto::close_socket(s_);
        s_ = BAD_SOCKET;
    }

    const std::string& id() const { return id_; }

private:
    socket_t s_;
    std::string id_;
    int timeout_ms_;
    unsigned long next_id_ = 1;  // request_id унікальний у межах з'єднання
    Shared sh_;
    std::thread reader_;
};

void print_help() {
    say("Команди: SUB <topic> | UNSUB <topic> | PUB <event_id> <topic> <value> | STATS |\n"
        "         PROBE <token> | QUIT\n"
        "Локальні: WAITEVT <n> [ms] | HELP\n"
        "Теми: TEMP, BUILD. Поля не можуть містити ';'. Ctrl+C — розрив без QUIT.");
}

// Друк результату запиту; повертає false, якщо з'єднання далі використовувати не можна.
bool report(Client::Outcome o, const proto::Message& r, const std::string& op) {
    switch (o) {
    case Client::Outcome::Ok:
        say("  OK" + (r.args.empty() ? std::string() : " " + join_args(r.args)));
        return true;
    case Client::Outcome::Err:
        say("  ERR " + r.error);
        return true;
    case Client::Outcome::BadInput:
        say("  [!] Некоректний ввід (';' у полі або запит > 512 байтів). Не надіслано.");
        return true;
    case Client::Outcome::Timeout:
        // Не повторюємо автоматично: операція могла виконатися (особливо PUB).
        say("  [!] Тайм-аут очікування відповіді на " + op +
            ". Результат НЕВІДОМИЙ, повтор не виконується. З'єднання закривається.");
        return false;
    case Client::Outcome::SendFailed:
        say("  [!] Не вдалося надіслати запит (" +
            proto::net_error_text(proto::last_net_error()) + ")");
        return false;
    case Client::Outcome::Disconnected:
        say("  [!] З'єднання з сервером розірване; результат " + op + " невідомий.");
        return false;
    }
    return false;
}

std::string upper(std::string s) {
    for (char& c : s) if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
    return s;
}

int usage() {
    std::cerr << "Використання: client --port <port> --id <A|B|C|L1..L10> [--timeout ms]\n";
    return 1;
}

} // namespace

int main(int argc, char** argv) {
#ifdef _WIN32
    SetConsoleOutputCP(CP_UTF8);
    SetConsoleCP(CP_UTF8);
#endif
    unsigned short port = 50707;
    std::string id;
    int timeout_ms = proto::REPLY_TIMEOUT_MS;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) {
            long p = std::strtol(argv[++i], nullptr, 10);
            if (p < 1 || p > 65535) return usage();
            port = static_cast<unsigned short>(p);
        } else if (a == "--id" && i + 1 < argc) {
            id = argv[++i];
        } else if (a == "--timeout" && i + 1 < argc) {
            timeout_ms = std::atoi(argv[++i]);
            if (timeout_ms < 100 || timeout_ms > proto::REPLY_TIMEOUT_MS) return usage();
        } else {
            return usage();
        }
    }
    if (!proto::valid_field(id)) return usage();

    if (!proto::net_init()) { std::cerr << "WSAStartup failed\n"; return 2; }

    socket_t s = proto::connect_loopback(port);
    if (s == BAD_SOCKET) {
        std::cerr << "Не вдалося під'єднатися до 127.0.0.1:" << port << " — "
                  << proto::net_error_text(proto::last_net_error()) << "\n";
        proto::net_cleanup();
        return 2;
    }

    Client c(s, id, timeout_ms);
    c.start();

    // HELLO прив'язує client_id до з'єднання.
    proto::Message r;
    Client::Outcome o = c.request("HELLO", {}, r);
    if (o != Client::Outcome::Ok) {
        say("HELLO відхилено або без відповіді:");
        report(o, r, "HELLO");
        c.stop();
        proto::net_cleanup();
        return 3;
    }
    // HELLO повертає PID брокера — для T1 («показати PID усіх процесів»)
    say("[i] Під'єднано як " + id + " до 127.0.0.1:" + std::to_string(port) +
        ". PID клієнта: " + std::to_string(my_pid()) +
        (r.args.empty() ? std::string() : ", PID брокера: " + r.args[0]) +
        ". HELP — список команд.");

    bool quit_sent = false;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (!c.connected()) break;

        std::istringstream in(line);
        std::vector<std::string> words;
        for (std::string w; in >> w;) words.push_back(w);
        if (words.empty()) continue;

        std::string op = upper(words[0]);
        std::vector<std::string> args(words.begin() + 1, words.end());

        if (op == "HELP") { print_help(); continue; }
        if (op == "WAITEVT") {
            unsigned long n = 0;
            if (args.empty() || !proto::parse_rid(args[0], n)) { say("WAITEVT <n> [ms]"); continue; }
            int ms = args.size() > 1 ? std::atoi(args[1].c_str()) : proto::REPLY_TIMEOUT_MS;
            if (ms <= 0) ms = proto::REPLY_TIMEOUT_MS;
            c.wait_events(n, ms);
            continue;
        }

        o = c.request(op, args, r);
        bool alive = report(o, r, op);
        if (op == "QUIT" && o == Client::Outcome::Ok) { quit_sent = true; break; }
        if (!alive) break;
    }

    // Кінець вводу (Ctrl+D / Ctrl+Z або кінець скрипту) — завершуємо сеанс коректно.
    if (!quit_sent && c.connected()) {
        o = c.request("QUIT", {}, r);
        if (o == Client::Outcome::Ok) say("[i] Сеанс завершено (QUIT).");
    }
    c.stop();
    proto::net_cleanup();
    return 0;
}
