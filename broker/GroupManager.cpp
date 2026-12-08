// broker/GroupManager.cpp
#include "GroupManager.h"
#include <iostream>
#include <algorithm>
#include <chrono>
using namespace std;

class GroupLockGuard {
    PlatformMutex* mtx;
public:
    GroupLockGuard(PlatformMutex* m) : mtx(m) {
#ifdef _WIN32
        EnterCriticalSection(mtx);
#else
        mtx->lock();
#endif
    }
    ~GroupLockGuard() {
#ifdef _WIN32
        LeaveCriticalSection(mtx);
#else
        mtx->unlock();
#endif
    }
};

GroupManager::GroupManager() {
#ifdef _WIN32
    InitializeCriticalSection(&groupsMutex);
#endif
}

GroupManager::~GroupManager() {
#ifdef _WIN32
    DeleteCriticalSection(&groupsMutex);
#endif
}

void GroupManager::rebalanceGroup(const string& groupId) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return;
    }
    
    auto& group = groupIt->second;
    
    // Get active consumers
    vector<string> activeConsumers = group.getActiveConsumers();
    
    if (activeConsumers.empty()) {
        group.clearAssignments();
        return;
    }
    
    // Get all partitions that are currently assigned
    vector<int> allPartitions;
    for (auto& pair : group.partitionAssignments) {
        allPartitions.push_back(pair.first);
    }
    
    // Sort partitions
    sort(allPartitions.begin(), allPartitions.end());
    
    // Reassign partitions round-robin
    unordered_map<int, string> newAssignments;
    
    for (size_t i = 0; i < allPartitions.size(); i++) {
        int partition = allPartitions[i];
        string consumer = activeConsumers[i % activeConsumers.size()];
        newAssignments[partition] = consumer;
    }
    
    group.partitionAssignments = newAssignments;
    
    cout << "[REBALANCE] Group " << groupId << " rebalanced. "
              << activeConsumers.size() << " consumers, "
              << allPartitions.size() << " partitions" << endl;
}

bool GroupManager::joinGroup(const string& groupId, 
                             const string& topic, 
                             const string& consumerId) {
    GroupLockGuard lock(&groupsMutex);
    
    // Check if consumer is already in another group
    auto consumerIt = consumerToGroup.find(consumerId);
    if (consumerIt != consumerToGroup.end() && consumerIt->second != groupId) {
        // Remove from old group first
        leaveGroup(consumerIt->second, consumerId);
    }
    
    // Find or create group
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        // Use emplace to construct ConsumerGroup in place
        groups.emplace(piecewise_construct,
                       forward_as_tuple(groupId),
                       forward_as_tuple(groupId, topic));
        groupIt = groups.find(groupId);
    }
    
    // Add consumer to group
    groupIt->second.addConsumer(consumerId);
    consumerToGroup[consumerId] = groupId;
    
    // Trigger rebalance
    rebalanceGroup(groupId);
    
    cout << "[JOIN_GROUP] Consumer " << consumerId 
              << " joined group " << groupId 
              << " for topic " << topic << endl;
    
    return true;
}

bool GroupManager::leaveGroup(const string& groupId, const string& consumerId) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return false;
    }
    
    groupIt->second.removeConsumer(consumerId);
    consumerToGroup.erase(consumerId);
    
    // Trigger rebalance
    rebalanceGroup(groupId);
    
    cout << "[LEAVE_GROUP] Consumer " << consumerId 
              << " left group " << groupId << endl;
    
    return true;
}

bool GroupManager::heartbeat(const string& groupId, const string& consumerId) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return false;
    }
    
    groupIt->second.updateHeartbeat(consumerId);
    
    cout << "[HEARTBEAT] Consumer " << consumerId 
              << " in group " << groupId << endl;
    
    return true;
}

vector<int> GroupManager::getConsumerPartitions(const string& groupId, 
                                                     const string& consumerId) {
    GroupLockGuard lock(&groupsMutex);
    
    vector<int> partitions;
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return partitions;
    }
    
    auto& group = groupIt->second;
    
    for (const auto& pair : group.partitionAssignments) {
        if (pair.second == consumerId) {
            partitions.push_back(pair.first);
        }
    }
    
    return partitions;
}

bool GroupManager::assignPartitions(const string& groupId, int partitionCount) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return false;
    }
    
    auto& group = groupIt->second;
    
    // Clear existing assignments
    group.clearAssignments();
    
    // Get active consumers
    vector<string> activeConsumers = group.getActiveConsumers();
    
    if (activeConsumers.empty()) {
        return false;
    }
    
    // Assign partitions round-robin
    for (int p = 0; p < partitionCount; p++) {
        string consumer = activeConsumers[p % activeConsumers.size()];
        group.partitionAssignments[p] = consumer;
    }
    
    cout << "[ASSIGN_PARTITIONS] Group " << groupId 
              << " assigned " << partitionCount << " partitions to "
              << activeConsumers.size() << " consumers" << endl;
    
    return true;
}

string GroupManager::getConsumerForPartition(const string& groupId, int partition) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return "";
    }
    
    auto& group = groupIt->second;
    auto it = group.partitionAssignments.find(partition);
    
    if (it != group.partitionAssignments.end()) {
        return it->second;
    }
    
    return "";
}

vector<string> GroupManager::getGroupConsumers(const string& groupId) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return {};
    }
    
    return groupIt->second.getActiveConsumers();
}

bool GroupManager::isConsumerInGroup(const string& groupId, const string& consumerId) {
    GroupLockGuard lock(&groupsMutex);
    
    auto groupIt = groups.find(groupId);
    if (groupIt == groups.end()) {
        return false;
    }
    
    auto& group = groupIt->second;
    return group.consumers.find(consumerId) != group.consumers.end();
}

void GroupManager::cleanupDeadConsumers() {
    GroupLockGuard lock(&groupsMutex);
    
    auto now = chrono::steady_clock::now();
    
    for (auto& groupPair : groups) {
        auto& group = groupPair.second;
        vector<string> deadConsumers;
        
        for (auto& consumerPair : group.consumers) {
            auto elapsed = chrono::duration_cast<chrono::seconds>(
                now - consumerPair.second.lastHeartbeat
            );
            
            if (elapsed.count() >= 30) {
                deadConsumers.push_back(consumerPair.first);
            }
        }
        
        for (const auto& consumerId : deadConsumers) {
            cout << "[CLEANUP] Removing dead consumer " << consumerId 
                      << " from group " << groupPair.first << endl;
            group.removeConsumer(consumerId);
            consumerToGroup.erase(consumerId);
        }
        
        if (!deadConsumers.empty()) {
            rebalanceGroup(groupPair.first);
        }
    }
}

bool GroupManager::groupExists(const string& groupId) const {
    return groups.find(groupId) != groups.end();
}

string GroupManager::getGroupTopic(const string& groupId) const {
    auto it = groups.find(groupId);
    if (it != groups.end()) {
        return it->second.topic;
    }
    return "";
}