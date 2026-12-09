#pragma once

#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>

#include <condition_variable>
#include <deque>
#include <mutex>
#include <string>
#include <thread>

#include "archive_link.hpp"

class PipeArchiveLink : public ArchiveLink {
public:
    PipeArchiveLink();
    ~PipeArchiveLink() override;

    bool start();

    ArchiveStatus publish(const std::string& id, const std::string& topic,
        const std::string& value) override;
    bool probe(const std::string& token, std::string& echoed) override;

private:
    bool exchange(const std::string& request, std::string& reply);
    bool write_all(const std::string& data);
    void reader_loop();
    static void close_handle(HANDLE& h);

    HANDLE to_archive_;
    HANDLE from_archive_;
    PROCESS_INFORMATION pi_;

    std::mutex call_m_;
    std::mutex m_;
    std::condition_variable cv_;
    std::deque<std::string> replies_;
    bool dead_;
    std::thread reader_;
};