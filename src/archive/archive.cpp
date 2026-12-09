#include "archive.hpp"

#include <iostream>

static const size_t MAX_LINE = 4096;

Archive::Archive(const string& csv_path)
    : in_(GetStdHandle(STD_INPUT_HANDLE)), out_(GetStdHandle(STD_OUTPUT_HANDLE)) {
    csv_.open(csv_path, ios::trunc);
    if (csv_) {
        csv_ << "event_id,topic,value\n";
        csv_.flush();
    }
}

bool Archive::ready() const {
    return csv_.is_open() && in_ != NULL && in_ != INVALID_HANDLE_VALUE &&
        out_ != NULL && out_ != INVALID_HANDLE_VALUE;
}

int Archive::run() {
    string line;
    for (;;) {
        int r = read_line(line);
        if (r == 0) {
            cerr << "Archive: EOF, exit\n";
            return 0;
        }
        if (r < 0) return 1;
        if (!handle(line)) {
            cerr << "Archive: write failed, error " << GetLastError() << "\n";
            return 1;
        }
    }
}

int Archive::read_line(string& line) {
    for (;;) {
        size_t pos = buf_.find('\n');
        if (pos != string::npos) {
            line = buf_.substr(0, pos);
            buf_.erase(0, pos + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            return 1;
        }
        if (buf_.size() >= MAX_LINE) {
            cerr << "Archive: line too long\n";
            return -1;
        }
        char tmp[512];
        DWORD got = 0;
        if (!ReadFile(in_, tmp, sizeof(tmp), &got, NULL)) {
            DWORD err = GetLastError();
            if (err == ERROR_BROKEN_PIPE) return 0;
            cerr << "Archive: ReadFile error " << err << "\n";
            return -1;
        }
        if (got == 0) return 0;
        buf_.append(tmp, got);
    }
}

bool Archive::write_line(const string& text) {
    string msg = text + "\n";
    const char* p = msg.data();
    DWORD left = static_cast<DWORD>(msg.size());
    while (left > 0) {
        DWORD sent = 0;
        if (!WriteFile(out_, p, left, &sent, NULL) || sent == 0) return false;
        p += sent;
        left -= sent;
    }
    return true;
}

bool Archive::handle(const string& line) {
    vector<string> f = split(line, ';');

    if (f.size() == 2 && f[0] == "PROBE" && !f[1].empty()) {
        return write_line("ACK;" + f[1]);
    }

    if (f.size() == 4 && f[0] == "PUB" && !f[1].empty()) {
        if (ids_.count(f[1])) {
            cerr << "Archive: duplicate " << f[1] << "\n";
            return write_line("ERR;DUPLICATE");
        }
        csv_ << f[1] << "," << f[2] << "," << f[3] << "\n";
        csv_.flush();
        if (!csv_) {
            cerr << "Archive: cannot write events.csv\n";
            return write_line("ERR;IO_ERROR");
        }
        ids_.insert(f[1]);
        return write_line("ACK;" + f[1]);
    }

    return write_line("ERR;BAD_REQUEST");
}

vector<string> Archive::split(const string& s, char d) {
    vector<string> r;
    size_t start = 0;
    for (;;) {
        size_t p = s.find(d, start);
        if (p == string::npos) {
            r.push_back(s.substr(start));
            break;
        }
        r.push_back(s.substr(start, p - start));
        start = p + 1;
    }
    return r;
}