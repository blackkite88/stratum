// broker/BrokerInfo.h
#pragma once

#include <string>
#include <chrono>
using namespace std;

struct BrokerInfo {
    int brokerId;
    string host;
    int port;
    bool isActive;
    chrono::steady_clock::time_point lastHeartbeat;
    
    BrokerInfo() : brokerId(-1), host("localhost"), port(9092), isActive(true) {
        lastHeartbeat = chrono::steady_clock::now();
    }
    
    BrokerInfo(int id, const string& h, int p) 
        : brokerId(id), host(h), port(p), isActive(true) {
        lastHeartbeat = chrono::steady_clock::now();
    }
    
    void updateHeartbeat() {
        lastHeartbeat = chrono::steady_clock::now();
        isActive = true;
    }
    
    bool isAlive() const {
        auto now = chrono::steady_clock::now();
        auto elapsed = chrono::duration_cast<chrono::seconds>(
            now - lastHeartbeat
        );
        return elapsed.count() < 30; // 30 second timeout
    }
    
    string toString() const {
        return "Broker[" + to_string(brokerId) + "](" + host + ":" + to_string(port) + ")";
    }
};