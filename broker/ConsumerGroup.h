// broker/ConsumerGroup.h
#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <chrono>
using namespace std;

#ifdef _WIN32
    #ifndef _WIN32_WINNT
        #define _WIN32_WINNT 0x0600
    #endif
    #include <windows.h>
    typedef CRITICAL_SECTION PlatformMutex;
#else
    #include <mutex>
    typedef mutex PlatformMutex;
#endif

struct ConsumerInfo {
    string consumerId;
    chrono::steady_clock::time_point lastHeartbeat;
    bool active;
    
    // Default constructor - FIX: Added this
    ConsumerInfo() : consumerId(""), 
                     lastHeartbeat(chrono::steady_clock::now()),
                     active(true) {}
    
    // Parameterized constructor
    ConsumerInfo(const string& id) 
        : consumerId(id), 
          lastHeartbeat(chrono::steady_clock::now()),
          active(true) {}
};

class ConsumerGroup {
public:
    string groupId;
    string topic;
    unordered_map<string, ConsumerInfo> consumers;
    unordered_map<int, string> partitionAssignments;
    PlatformMutex groupMutex;
    
    ConsumerGroup() : groupId(""), topic("") {
#ifdef _WIN32
        InitializeCriticalSection(&groupMutex);
#endif
    }
    
    ConsumerGroup(const string& id, const string& topicName) 
        : groupId(id), topic(topicName) {
#ifdef _WIN32
        InitializeCriticalSection(&groupMutex);
#endif
    }
    
    ~ConsumerGroup() {
#ifdef _WIN32
        DeleteCriticalSection(&groupMutex);
#endif
    }
    
    // Not copyable
    ConsumerGroup(const ConsumerGroup&) = delete;
    ConsumerGroup& operator=(const ConsumerGroup&) = delete;
    
    void addConsumer(const string& consumerId);
    void removeConsumer(const string& consumerId);
    void updateHeartbeat(const string& consumerId);
    int getConsumerCount() const;
    vector<string> getActiveConsumers();
    void clearAssignments();
};