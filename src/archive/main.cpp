#include "archive.hpp"

#include <iostream>

int main() {
    Archive archive("events.csv");
    if (!archive.ready()) {
        cerr << "Archive: cannot start\n";
        return 1;
    }
    cerr << "Archive PID " << GetCurrentProcessId() << " started\n";
    return archive.run();
}