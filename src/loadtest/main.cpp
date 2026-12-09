// src/loadtest/main.cpp — навантажувальний клієнт для тесту T7 (EventHub).
// Власник: Учасник 4.
#include "protocol.hpp"  // обов'язково до windows.h (містить winsock2.h)
#include "logger.hpp"
#include "os_metrics.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

namespace {

class Barrier {
public:
    explicit Barrier(int count) : threshold_(count), count_(count), gen_(0) {}

    void arrive_and_wait() {
        std::unique_lock<std::mutex> lk(m_);
        int g = gen_;
        if (--count_ == 0) {
            ++gen_;
            count_ = threshold_;
            cv_.notify_all();
        } else {
            cv_.wait(lk, [this, g]() { return g != gen_; });
        }
    }

private:
    std::mutex m_;
    std::condition_variable cv_;
    int threshold_;
    int count_;
    int gen_;
};

bool set_timeouts(socket_t s, int ms) {
#ifdef _WIN32
    DWORD tv = static_cast<DWORD>(ms);
    return setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv)) == 0 &&
           setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv)) == 0;
#else
    timeval tv{};
    tv.tv_sec = ms / 1000;
    tv.tv_usec = (ms % 1000) * 1000;
    return setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv)) == 0 &&
           setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv)) == 0;
#endif
}

bool wait_res(proto::LineReader& reader, unsigned long rid, proto::Message& out) {
    for (;;) {
        std::string line;
        proto::ReadResult rr = reader.read_line(line);
        if (rr != proto::ReadResult::Line) return false;

        proto::Message m;
        if (!proto::parse(line, m)) continue;
        if (m.kind == proto::Kind::EVT) continue;  // асинхронні події пропускаємо
        if (m.kind == proto::Kind::RES && m.request_id == rid) {
            out = std::move(m);
            return true;
        }
    }
}

struct WorkerStats {
    int success = 0;
    int errors = 0;
    double rtt_sum_ms = 0.0;
};

struct SeriesResult {
    int n = 0;
    int success = 0;
    int errors = 0;
    double duration_s = 0.0;
    double avg_rtt_ms = 0.0;
    double throughput = 0.0;
    double cpu_ms = 0.0;
    uint64_t ram_kb = 0;
    bool has_metrics = false;
};

SeriesResult run_series(unsigned short port, int n_clients, int probes,
                        unsigned long server_pid_override) {
    Barrier start_barrier(n_clients + 1);
    Barrier end_barrier(n_clients + 1);
    Barrier quit_barrier(n_clients + 1);

    std::atomic<unsigned long> detected_pid{server_pid_override};
    std::vector<WorkerStats> stats(static_cast<std::size_t>(n_clients));
    std::vector<std::thread> threads;
    threads.reserve(static_cast<std::size_t>(n_clients));

    for (int i = 0; i < n_clients; ++i) {
        threads.emplace_back([&, i]() {
            const std::string cid = "L" + std::to_string(i + 1);
            socket_t sock = proto::connect_loopback(port);
            bool ready = (sock != BAD_SOCKET);
            proto::LineReader reader(sock, proto::MAX_RESP);

            if (ready) {
                set_timeouts(sock, proto::REPLY_TIMEOUT_MS);
                std::string hello = proto::make_req(1, cid, "HELLO");
                proto::Message res;
                if (proto::send_all(sock, hello) && wait_res(reader, 1, res) && res.ok) {
                    // Broker повертає RES;1;OK;<PID broker>
                    if (detected_pid.load() == 0 && !res.args.empty()) {
                        try {
                            unsigned long pid = std::stoul(res.args[0]);
                            unsigned long expected = 0;
                            detected_pid.compare_exchange_strong(expected, pid);
                        } catch (...) {}
                    }
                } else {
                    ready = false;
                }
            }

            // 1. Чекаємо, доки всі N клієнтів підключаться
            start_barrier.arrive_and_wait();

            if (!ready) {
                stats[static_cast<std::size_t>(i)].errors = probes;
            } else {
                for (int k = 1; k <= probes; ++k) {
                    unsigned long rid = static_cast<unsigned long>(k + 1);
                    std::string tok = cid + "_" + std::to_string(k);
                    std::string req = proto::make_req(rid, cid, "PROBE", {tok});

                    auto t0 = std::chrono::steady_clock::now();
                    proto::Message res;
                    bool ok = proto::send_all(sock, req) && wait_res(reader, rid, res);
                    auto t1 = std::chrono::steady_clock::now();

                    if (ok && res.ok && !res.args.empty() && res.args[0] == tok) {
                        double rtt = std::chrono::duration<double, std::milli>(t1 - t0).count();
                        stats[static_cast<std::size_t>(i)].success++;
                        stats[static_cast<std::size_t>(i)].rtt_sum_ms += rtt;
                    } else {
                        stats[static_cast<std::size_t>(i)].errors++;
                        logger().log(cid, std::to_string(rid), "PROBE",
                                     ok ? ("ERR:" + res.error) : "IO_OR_TIMEOUT");
                        if (!ok) {
                            stats[static_cast<std::size_t>(i)].errors += (probes - k);
                            break;
                        }
                    }
                }
            }

            // 2. Усі завершили серію -> головний потік знімає T, CPU та RAM ДО відключення
            end_barrier.arrive_and_wait();
            // 3. Тепер виконуємо коректний QUIT
            quit_barrier.arrive_and_wait();

            if (sock != BAD_SOCKET) {
                unsigned long qid = static_cast<unsigned long>(probes + 2);
                std::string quit = proto::make_req(qid, cid, "QUIT");
                proto::send_all(sock, quit);
                proto::Message res;
                wait_res(reader, qid, res);
                proto::shutdown_socket(sock);
                proto::close_socket(sock);
            }
        });
    }

    // Старт серії після підключення всіх клієнтів
    start_barrier.arrive_and_wait();
    unsigned long broker_pid = detected_pid.load();
    metrics::ProcessMetrics m_start{};
    if (broker_pid > 0) m_start = metrics::get_process_metrics(broker_pid);
    auto t_begin = std::chrono::steady_clock::now();

    // Завершення останнього клієнта (клієнти ще підключені!)
    end_barrier.arrive_and_wait();
    auto t_end = std::chrono::steady_clock::now();
    metrics::ProcessMetrics m_end{};
    if (broker_pid > 0) m_end = metrics::get_process_metrics(broker_pid);

    // Відпускаємо клієнтів на QUIT
    quit_barrier.arrive_and_wait();
    for (auto& th : threads) th.join();

    SeriesResult sr{};
    sr.n = n_clients;
    sr.duration_s = std::chrono::duration<double>(t_end - t_begin).count();

    double rtt_total = 0.0;
    for (const auto& w : stats) {
        sr.success += w.success;
        sr.errors += w.errors;
        rtt_total += w.rtt_sum_ms;
    }
    sr.avg_rtt_ms = (sr.success > 0) ? (rtt_total / static_cast<double>(sr.success)) : 0.0;
    sr.throughput = (sr.duration_s > 0.0) ? (static_cast<double>(sr.success) / sr.duration_s) : 0.0;

    if (broker_pid > 0 && m_start.ok && m_end.ok) {
        sr.cpu_ms = m_end.cpu_ms - m_start.cpu_ms;
        sr.ram_kb = m_end.ram_kb;
        sr.has_metrics = true;
    }

    logger().log("ALL", "T7_N" + std::to_string(n_clients), "LOADTEST",
                 "S=" + std::to_string(sr.success) + " E=" + std::to_string(sr.errors) +
                 " T=" + std::to_string(sr.duration_s));
    return sr;
}

std::vector<int> parse_csv_ints(const std::string& s) {
    std::vector<int> out;
    std::stringstream ss(s);
    std::string item;
    while (std::getline(ss, item, ',')) {
        if (!item.empty()) out.push_back(std::stoi(item));
    }
    return out;
}

}  // namespace

int main(int argc, char* argv[]) {
    unsigned short port = 50707;
    int probes = 50;
    unsigned long server_pid = 0;  // 0 = визначити автоматично з HELLO
    std::vector<int> n_list = {1, 5, 10};
    std::string out_csv = "t7_results.csv";

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) port = static_cast<unsigned short>(std::stoi(argv[++i]));
        else if (a == "--probes" && i + 1 < argc) probes = std::stoi(argv[++i]);
        else if (a == "--server-pid" && i + 1 < argc) server_pid = std::stoul(argv[++i]);
        else if (a == "--clients" && i + 1 < argc) n_list = parse_csv_ints(argv[++i]);
        else if (a == "--out" && i + 1 < argc) out_csv = argv[++i];
    }

    if (!proto::net_init()) {
        std::cerr << "net_init() failed\n";
        return 1;
    }

    logger().init("journal.csv", "LoadTest", /*echo_console=*/false);

    std::cout << std::left
              << std::setw(5)  << "N"
              << std::setw(12) << "S/E"
              << std::setw(10) << "T, s"
              << std::setw(14) << "RTT avg, ms"
              << std::setw(14) << "S/T, req/s"
              << std::setw(12) << "CPU, ms"
              << std::setw(12) << "RAM, KB" << "\n"
              << std::string(79, '-') << "\n";

    std::ofstream csv(out_csv);
    if (csv) {
        csv << "N,S,E,T_s,RTT_avg_ms,S_div_T_req_s,CPU_ms,RAM_KB\n";
    }

    for (int n : n_list) {
        SeriesResult r = run_series(port, n, probes, server_pid);
        std::string se = std::to_string(r.success) + "/" + std::to_string(r.errors);

        std::cout << std::left << std::fixed
                  << std::setw(5)  << r.n
                  << std::setw(12) << se
                  << std::setw(10) << std::setprecision(4) << r.duration_s
                  << std::setw(14) << std::setprecision(3) << r.avg_rtt_ms
                  << std::setw(14) << std::setprecision(1) << r.throughput;

        if (r.has_metrics) {
            std::cout << std::setw(12) << std::setprecision(2) << r.cpu_ms
                      << std::setw(12) << r.ram_kb << "\n";
        } else {
            std::cout << std::setw(12) << "N/A"
                      << std::setw(12) << "N/A" << "\n";
        }

        if (csv) {
            csv << r.n << ',' << r.success << ',' << r.errors << ','
                << std::fixed << std::setprecision(4) << r.duration_s << ','
                << std::setprecision(3) << r.avg_rtt_ms << ','
                << std::setprecision(2) << r.throughput << ',';
            if (r.has_metrics) {
                csv << std::setprecision(2) << r.cpu_ms << ',' << r.ram_kb << '\n';
            } else {
                csv << "NA,NA\n";
            }
        }
    }

    proto::net_cleanup();
    return 0;
}
