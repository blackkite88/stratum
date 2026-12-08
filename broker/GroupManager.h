// broker/GroupManager.h
#pragma once

#include "ConsumerGroup.h"
#include <unordered_map>
#include <string>
#include <vector>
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

class GroupManager {
private:
    unordered_map<string, ConsumerGroup> groups;
    unordered_map<string, string> consumerToGroup;
    PlatformMutex groupsMutex;
    
    void rebalanceGroup(const string& groupId);
    
public:
    GroupManager();
    ~GroupManager();
    
    bool joinGroup(const string& groupId, 
                   const string& topic, 
                   const string& consumerId);
    
    bool leaveGroup(const string& groupId, const string& consumerId);
    
    bool heartbeat(const string& groupId, const string& consumerId);
    
    vector<int> getConsumerPartitions(const string& groupId, 
                                           const string& consumerId);
    
    bool assignPartitions(const string& groupId, int partitionCount);
    
    string getConsumerForPartition(const string& groupId, int partition);
    
    vector<string> getGroupConsumers(const string& groupId);
    
    bool isConsumerInGroup(const string& groupId, const string& consumerId);
    
    void cleanupDeadConsumers();
    
    bool groupExists(const string& groupId) const;
    
    string getGroupTopic(const string& groupId) const;
};