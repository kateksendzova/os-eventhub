#pragma once

#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>

#include <fstream>
#include <set>
#include <string>
#include <vector>

using namespace std;

class Archive {
public:
    explicit Archive(const string& csv_path);
    bool ready() const;
    int run();

private:
    int read_line(string& line);
    bool write_line(const string& text);
    bool handle(const string& line);
    static vector<string> split(const string& s, char d);

    HANDLE in_;
    HANDLE out_;
    ofstream csv_;
    set<string> ids_;
    string buf_;
};