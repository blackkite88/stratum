// broker/MetadataService.h
#pragma once

#include <unordered_map>
#include <vector>
#include <string>
#include <mutex>
#include <chrono>
#include <iostream>
#include <fstream>
#include <sstream>
#include "BrokerInfo.h"
#include "Metadata.h"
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

class MetadataLockGuard {
    PlatformMutex* mtx;
public:
    MetadataLockGuard(PlatformMutex* m) : mtx(m) {
#ifdef _WIN32
        EnterCriticalSection(mtx);
#else
        mtx->lock();
#endif
    }
    ~MetadataLockGuard() {
#ifdef _WIN32
        LeaveCriticalSection(mtx);
#else
        mtx->unlock();
#endif
    }
};

struct ClusterMetadata {
    unordered_map<int, BrokerInfo> brokers;
    unordered_map<string, TopicMetadata> topics;
    chrono::steady_clock::time_point lastUpdate;
    int controllerBrokerId;
    
    ClusterMetadata() : controllerBrokerId(-1) {
        lastUpdate = chrono::steady_clock::now();
    }
};

class MetadataService {
private:
    ClusterMetadata clusterMetadata;
    PlatformMutex metadataMutex;
    string metadataFilePath;
    
    void saveToDisk();
    void loadFromDisk();
    void triggerLeaderElection(int failedBrokerId);
    
public:
    MetadataService(int brokerId = 1);
    ~MetadataService();
    
    // Broker management
    void registerBroker(const BrokerInfo& broker);
    void unregisterBroker(int brokerId);
    void updateBrokerHeartbeat(int brokerId);
    vector<int> getActiveBrokers();
    BrokerInfo getBrokerInfo(int brokerId);
    
    // Topic management
    bool createTopic(const string& topicName, 
                     int partitionCount, 
                     int replicationFactor = 1);
    bool deleteTopic(const string& topicName);
    bool topicExists(const string& topicName);
    TopicMetadata getTopicMetadata(const string& topicName);
    vector<string> listTopics();
    
    // Partition management
    bool addPartition(const string& topicName, 
                      int partitionId, 
                      int leaderBrokerId,
                      const vector<int>& replicas);
    bool updatePartitionLeader(const string& topicName, 
                               int partitionId, 
                               int newLeaderId);
    bool updateISR(const string& topicName, 
                   int partitionId, 
                   const vector<int>& isr);
    PartitionMetadataInfo getPartitionMetadata(const string& topicName, 
                                               int partitionId);
    vector<int> getPartitionReplicas(const string& topicName, 
                                          int partitionId);
    void updatePartitionCount(const string& topicName, 
                              int partitionId, 
                              long count);
    
    // Controller management
    void setController(int brokerId);
    int getController();
    bool isController(int brokerId);
    
    // Cluster health
    bool isClusterHealthy();
    vector<string> getUnhealthyBrokers();
    
    // Stats and monitoring
    int getTotalMessageCount();
    int getTotalPartitionCount();
    string getClusterSummary();
    string getFullMetadata();
    
    // Save/Load
    void persistMetadata();
    void recoverMetadata();
};