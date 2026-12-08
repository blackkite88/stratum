#ifndef TOPIC_MANAGER_H
#define TOPIC_MANAGER_H

#include <string>
#include <vector>
#include <unordered_map>
#include "Metadata.h"
#include "GroupManager.h"
#include "ReplicationManager.h"
#include "MetadataService.h"
using namespace std;

// Platform guard for mutex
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

class TopicManager {
private:
    PlatformMutex topicMutex;
    unordered_map<string, int> nextOffsets;
    unordered_map<string, TopicMetadata> topicsMetadata;
    GroupManager groupManager;
    ReplicationManager replicationManager;
    MetadataService metadataService;

    int getPartition(const string& topic, const string& key);
    int getNextOffset(const string& topic); // private helper

public:
    TopicManager(int brokerid = 1);
    void recover();
    ~TopicManager();
   
    bool createTopic(const string& topic, int partitionCount);

    long appendMessage(const string& topic,
                       const string& key,
                       const string& message,
                       int& partitionId,
                       int priority = 0); // Returns assigned offset, or -1 on error
    
    string getMessages(const string& topic, 
                           int partition, 
                           int afterOffset); // Returns records after the given offset for a specific partition

    bool commitOffset(const string& topic, 
                      const string& consumerId, 
                      int partition, 
                      long offset); // Persist per-partition consumer offset
    
    long getOffset(const string& topic, 
                   const string& consumerId, 
                   int partition); // Retrieve per-partition consumer offset

    bool joinGroup(const string& groupId, 
                   const string& topic, 
                   const string& consumerId);
    
    bool leaveGroup(const string& groupId, 
                    const string& consumerId);
    
    bool heartbeat(const string& groupId, 
                   const string& consumerId);
    
    vector<int> getConsumerPartitions(const string& groupId, 
                                           const string& consumerId);
    
    string getMessagesForConsumer(const string& groupId, 
                                       const string& consumerId);
    
    // Metadata methods
    string getTopicMetadata(const string& topicName);
    string getAllTopicsMetadata();
    string getClusterStatus();
    string getBrokerList();

    // Replication Methods
    void registerBroker(const BrokerInfo& broker);
    void unregisterBroker(int brokerId);
    int getPartitionLeader(const string& topic, int partition);
    void setPartitionLeader(const string& topic, int partition, int leaderBrokerId);
    void addFollower(const string& topic, int partition, int followerBrokerId);
    bool isPartitionLeader(const string& topic, int partition);
    vector<int> getPartitionReplicas(const string& topic, int partition);
    void replicateMessage(const string& topic, int partition, 
                         long offset, const string& message);
    bool receiveReplication(const string& topic, int partition, 
                           long offset, const string& message);
};

#endif // TOPIC_MANAGER_H