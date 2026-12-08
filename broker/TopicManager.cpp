// TopicManager.cpp
#include "TopicManager.h"
#include "MetadataService.h"
#include "Metadata.h"
#include <fstream>
#include <iostream>
#include <ctime>
#include <algorithm>
#include <sstream>
#include <vector>
#include <map>
#include <set>
#include <mutex>
#include <atomic>
#include <sys/stat.h>



#ifdef _WIN32
#include <direct.h>
#include <windows.h>
#define make_dir(dir) _mkdir(dir)
#else
#include <sys/types.h>
#include <dirent.h>
using namespace std;
#define make_dir(dir) mkdir(dir, 0777)
#endif

class LogLockGuard {
    PlatformMutex* mtx;
public:
    LogLockGuard(PlatformMutex* m) : mtx(m) {
#ifdef _WIN32
        EnterCriticalSection(mtx);
#else
        mtx->lock();
#endif
    }
    ~LogLockGuard() {
#ifdef _WIN32
        LeaveCriticalSection(mtx);
#else
        mtx->unlock();
#endif
    }
};

// ==================== Helper Function ====================

vector<string> getLogFiles(const string& dir) {
    vector<string> files;
    
#ifdef _WIN32
    string searchPath = dir + "*.log";
    WIN32_FIND_DATA findData;
    HANDLE hFind = FindFirstFile(searchPath.c_str(), &findData);
    if (hFind != INVALID_HANDLE_VALUE) {
        do {
            if (!(findData.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY)) {
                files.push_back(dir + findData.cFileName);
            }
        } while (FindNextFile(hFind, &findData));
        FindClose(hFind);
    }
#else
    DIR* dp = opendir(dir.c_str());
    if (dp != nullptr) {
        struct dirent* entry;
        while ((entry = readdir(dp)) != nullptr) {
            string filename(entry->d_name);
            if (filename.length() > 4 && filename.substr(filename.length() - 4) == ".log") {
                files.push_back(dir + filename);
            }
        }
        closedir(dp);
    }
#endif
    
    return files;
}

// ==================== Constructor / Destructor ====================

TopicManager::TopicManager(int brokerid) 
    : replicationManager(brokerid), metadataService(brokerid) {
#ifdef _WIN32
    InitializeCriticalSection(&topicMutex);
#endif
    make_dir("data");
    make_dir("data/offsets");
    make_dir("data/meta");
    make_dir("data/metadata");

    cout << "[TopicManager] Constructor: About to call recover()" << endl;
    recover();
    cout << "[TopicManager] Constructor: recover() completed" << endl;
    cout << "[TopicManager] Constructor: topicsMetadata size = " << topicsMetadata.size() << endl;
}

TopicManager::~TopicManager() {
#ifdef _WIN32
    DeleteCriticalSection(&topicMutex);
#endif
}

// ==================== Private Methods ====================

int TopicManager::getNextOffset(const string& topic) {
    auto it = nextOffsets.find(topic);
    if (it != nextOffsets.end()) {
        return it->second;
    }

    int count = 0;
    string path = "data/" + topic + ".log";
    ifstream file(path);
    if (file.is_open()) {
        string line;
        while (getline(file, line)) {
            count++;
        }
        file.close();
    }
    int nextVal = count + 1;
    nextOffsets[topic] = nextVal;
    return nextVal;
}

int TopicManager::getPartition(const string& topic, const string& key) {
    auto it = topicsMetadata.find(topic);
    if (it == topicsMetadata.end())
        return 0;

    int pCount = it->second.partitionCount;
    if (pCount <= 0)
        return 0;

    // fallback for empty key
    if (key.empty()) {
        static atomic<int> rr{0};
        return rr++ % pCount;
    }

    return hash<string>{}(key) % pCount;
}

// ==================== Topic Management ====================

bool TopicManager::createTopic(const string& topic, int partitionCount) {
    if (topic.empty() || partitionCount <= 0) {
        cerr << "[CREATE_TOPIC] Invalid parameters: topic=" << topic 
                  << ", partitions=" << partitionCount << endl;
        return false;
    }

    LogLockGuard lock(&topicMutex);

    // Check if topic already exists in memory
    if (topicsMetadata.find(topic) != topicsMetadata.end()) {
        cerr << "[CREATE_TOPIC] Topic already exists: " << topic << endl;
        return false;
    }

    // Check if topic already exists in metadata service
    if (metadataService.topicExists(topic)) {
        cerr << "[CREATE_TOPIC] Topic already exists in metadata: " << topic << endl;
        return false;
    }

    // Get active brokers for partition assignment
    vector<int> activeBrokers = metadataService.getActiveBrokers();
    if (activeBrokers.empty()) {
        int currentBrokerId = 1;
        cout << "[CREATE_TOPIC] No active brokers found. Registering Broker " 
                  << currentBrokerId << endl;
        metadataService.registerBroker(BrokerInfo(currentBrokerId, "localhost", 9092));
        activeBrokers.push_back(currentBrokerId);
    }

    // 1. Create TopicMetadata
    TopicMetadata meta;
    meta.topicName = topic;
    meta.partitionCount = partitionCount;

    // 2. Create partition files and metadata
    cout << "[CREATE_TOPIC] Creating " << partitionCount 
              << " partitions for topic: " << topic << endl;

    for (int i = 0; i < partitionCount; i++) {
        string path = "data/" + topic + "-" + to_string(i) + ".log";
        
        ofstream logFile(path);
        if (!logFile.is_open()) {
            cerr << "[CREATE_TOPIC] Failed to create partition file: " << path << endl;
            return false;
        }
        logFile.close();

        auto partition = make_shared<PartitionMetadata>();
        partition->partitionId = i;
        partition->filePath = path;
        partition->nextOffset = 1;

        meta.partitions.push_back(partition);
        
        cout << "[CREATE_TOPIC] Created partition " << i 
                  << " at " << path << endl;
    }

    // 3. Store in memory
    topicsMetadata[topic] = move(meta);

    // 4. Register with Metadata Service
    if (!metadataService.createTopic(topic, partitionCount, 1)) {
        cerr << "[CREATE_TOPIC] Metadata service failed to create topic: " << topic << endl;
        topicsMetadata.erase(topic);
        return false;
    }

    // 5. Update partition metadata in Metadata Service
    for (int i = 0; i < partitionCount; i++) {
        int leaderId = activeBrokers[i % activeBrokers.size()];
        vector<int> replicas = {leaderId};
        
        metadataService.addPartition(topic, i, leaderId, replicas);
        metadataService.updateISR(topic, i, replicas);
        
        cout << "[CREATE_TOPIC] Partition " << i 
                  << " assigned to leader Broker " << leaderId << endl;
    }

    // 6. Save metadata to disk
    string metaPath = "data/meta/" + topic + ".meta";
    ofstream metaFile(metaPath, ios::trunc);
    
    if (metaFile.is_open()) {
        metaFile << "topic=" << topic << "\n";
        metaFile << "partitionCount=" << partitionCount << "\n";
        metaFile << "replicationFactor=1\n";
        metaFile << "createdAt=" << time(nullptr) << "\n";
        metaFile << "brokers=";
        for (size_t i = 0; i < activeBrokers.size(); i++) {
            if (i > 0) metaFile << ",";
            metaFile << activeBrokers[i];
        }
        metaFile << "\n";
        metaFile.close();
        cout << "[CREATE_TOPIC] Saved metadata to: " << metaPath << endl;
    } else {
        cerr << "[CREATE_TOPIC] Warning: Failed to save metadata to: " << metaPath << endl;
    }

    // 7. Persist metadata service to disk
    metadataService.persistMetadata();

    cout << "[CREATE_TOPIC] ✅ Topic '" << topic 
              << "' created successfully with " << partitionCount 
              << " partitions" << endl;
    
    return true;
}

// ==================== Helper Functions for Log Indexing ====================

static void writeIndexEntry(const string& indexPath, long long offset, long long bytePosition) {
    ofstream indexFile(indexPath, ios::out | ios::binary | ios::app);
    if (indexFile.is_open()) {
        indexFile.write(reinterpret_cast<const char*>(&offset), sizeof(offset));
        indexFile.write(reinterpret_cast<const char*>(&bytePosition), sizeof(bytePosition));
        indexFile.close();
    }
}

static long long getBytePositionFromIndex(const string& indexPath, long targetOffset) {
    ifstream indexFile(indexPath, ios::in | ios::binary);
    if (!indexFile.is_open()) {
        return 0; // Fallback to start of log file if index is not found
    }
    
    indexFile.seekg(0, ios::end);
    streampos fileSize = indexFile.tellg();
    long long numEntries = fileSize / 16;
    if (numEntries <= 0) {
        indexFile.close();
        return 0;
    }
    
    long long low = 0;
    long long high = numEntries - 1;
    long long resultPosition = 0;
    bool found = false;
    
    while (low <= high) {
        long long mid = low + (high - low) / 2;
        indexFile.seekg(mid * 16, ios::beg);
        
        long long midOffset = 0;
        long long midPos = 0;
        indexFile.read(reinterpret_cast<char*>(&midOffset), sizeof(midOffset));
        indexFile.read(reinterpret_cast<char*>(&midPos), sizeof(midPos));
        
        if (midOffset > targetOffset) {
            resultPosition = midPos;
            found = true;
            high = mid - 1; // Try to find a smaller offset that is still > targetOffset
        } else {
            low = mid + 1;
        }
    }
    
    indexFile.close();
    if (found) {
        return resultPosition;
    }
    return -1; // targetOffset is greater than any offset in index
}

// ==================== Message Operations ====================

long TopicManager::appendMessage(const string& topic,
                                 const string& key,
                                 const string& message,
                                 int& partitionId,
                                 int priority) {
    LogLockGuard lock(&topicMutex);

    auto topicIt = topicsMetadata.find(topic);
    if (topicIt == topicsMetadata.end()) {
        return -1;
    }

    partitionId = getPartition(topic, key);

    auto partition = topicIt->second.partitions[partitionId];

    long offset = partition->nextOffset++;

    // Find physical byte position before appending
    ifstream checkSize(partition->filePath, ios::binary | ios::ate);
    long long bytePosition = 0;
    if (checkSize.is_open()) {
        bytePosition = checkSize.tellg();
        checkSize.close();
    }

    ofstream file(partition->filePath, ios::app);
    if (!file.is_open()) {
        return -1;
    }

    time_t ts = time(nullptr);
    file << offset << "|" << ts << "|" << priority << "|" << message << "\n";
    file.close();

    // Write companion index entry
    string indexPath = "data/" + topic + "-" + to_string(partitionId) + ".index";
    writeIndexEntry(indexPath, offset, bytePosition);

    // Replication: forward to followers if this broker is leader
    if (isPartitionLeader(topic, partitionId)) {
        replicateMessage(topic, partitionId, offset, message);
    }

    return offset;
}

string TopicManager::getMessages(const string& topic,
                                      int partitionId,
                                      int afterOffset) {
    if (topic.empty() ||
        topic.find("..") != string::npos ||
        topic.find('/') != string::npos ||
        topic.find('\\') != string::npos) {
        return "";
    }

    LogLockGuard lock(&topicMutex);

    auto topicIt = topicsMetadata.find(topic);
    if (topicIt == topicsMetadata.end())
        return "";

    auto& partitions = topicIt->second.partitions;

    if (partitionId < 0 || partitionId >= static_cast<int>(partitions.size())) {
        return "";
    }

    auto partition = partitions[partitionId];

    // Use binary search on the index to seek directly to target byte position
    string indexPath = "data/" + topic + "-" + to_string(partitionId) + ".index";
    long long startBytePosition = getBytePositionFromIndex(indexPath, afterOffset);
    if (startBytePosition == -1) {
        return ""; // No new messages
    }

    ifstream file(partition->filePath, ios::in | ios::binary);
    if (!file.is_open())
        return "";

    if (startBytePosition > 0) {
        file.seekg(startBytePosition, ios::beg);
    }

    struct PriorityRecord {
        long offset;
        long long timestamp;
        int priority;
        string rawLine;
    };

    vector<PriorityRecord> records;
    string line;

    while (getline(file, line)) {
        size_t firstPipe = line.find('|');
        if (firstPipe == string::npos)
            continue;

        try {
            long offset = stol(line.substr(0, firstPipe));
            if (offset > afterOffset) {
                size_t secondPipe = line.find('|', firstPipe + 1);
                if (secondPipe == string::npos) {
                    continue;
                }
                long long timestamp = stoll(line.substr(firstPipe + 1, secondPipe - firstPipe - 1));
                
                int priority = 0;
                size_t thirdPipe = line.find('|', secondPipe + 1);
                if (thirdPipe != string::npos) {
                    priority = stoi(line.substr(secondPipe + 1, thirdPipe - secondPipe - 1));
                }
                
                records.push_back({offset, timestamp, priority, line});
            }
        } catch (...) {
        }
    }
    file.close();

    sort(records.begin(), records.end(), [](const PriorityRecord& a, const PriorityRecord& b) {
        if (a.priority != b.priority) {
            return a.priority > b.priority;
        }
        return a.offset < b.offset;
    });

    string result;
    for (const auto& rec : records) {
        result += rec.rawLine + "\n";
    }

    return result;
}

// ==================== Offset Management ====================

bool TopicManager::commitOffset(const string& topic, 
                                const string& consumerId, 
                                int partition, 
                                long offset) {
    if (topic.empty() || consumerId.empty() || 
        topic.find("..") != string::npos || 
        consumerId.find("..") != string::npos) {
        return false;
    }

    LogLockGuard lock(&topicMutex);
    string path = "data/offsets/" + topic + "_" + consumerId + 
                       "_part" + to_string(partition) + ".offset";
    ofstream file(path, ios::trunc);
    if (!file.is_open()) {
        return false;
    }
    file << offset << "\n";
    return file.good();
}

long TopicManager::getOffset(const string& topic, 
                             const string& consumerId, 
                             int partition) {
    if (topic.empty() || consumerId.empty() || 
        topic.find("..") != string::npos || 
        consumerId.find("..") != string::npos) {
        return 0;
    }

    LogLockGuard lock(&topicMutex);
    string path = "data/offsets/" + topic + "_" + consumerId + 
                       "_part" + to_string(partition) + ".offset";
    ifstream file(path);
    if (!file.is_open()) {
        return 0;
    }
    long offset = 0;
    if (file >> offset) {
        file.close();
        return offset;
    }
    file.close();
    return 0;
}

// ==================== Consumer Group Methods ====================

bool TopicManager::joinGroup(const string& groupId, 
                             const string& topic, 
                             const string& consumerId) {
    auto it = topicsMetadata.find(topic);
    if (it == topicsMetadata.end()) {
        cerr << "Topic not found: " << topic << endl;
        return false;
    }
    
    bool result = groupManager.joinGroup(groupId, topic, consumerId);
    
    if (result) {
        int partitionCount = it->second.partitionCount;
        groupManager.assignPartitions(groupId, partitionCount);
    }
    
    return result;
}

bool TopicManager::leaveGroup(const string& groupId, const string& consumerId) {
    return groupManager.leaveGroup(groupId, consumerId);
}

bool TopicManager::heartbeat(const string& groupId, const string& consumerId) {
    return groupManager.heartbeat(groupId, consumerId);
}

vector<int> TopicManager::getConsumerPartitions(const string& groupId, 
                                                     const string& consumerId) {
    return groupManager.getConsumerPartitions(groupId, consumerId);
}

string TopicManager::getMessagesForConsumer(const string& groupId, 
                                                 const string& consumerId) {
    vector<int> partitions = getConsumerPartitions(groupId, consumerId);
    
    if (partitions.empty()) {
        return "{\"error\":\"No partitions assigned to consumer " + consumerId + "\"}";
    }
    
    string topic = groupManager.getGroupTopic(groupId);
    if (topic.empty()) {
        return "{\"error\":\"No topic found for group " + groupId + "\"}";
    }
    
    stringstream response;
    response << "{\"consumer\":\"" << consumerId 
             << "\",\"group\":\"" << groupId 
             << "\",\"topic\":\"" << topic
             << "\",\"messages\":[";
    
    bool first = true;
    bool hasMessages = false;
    
    for (int partition : partitions) {
        string consumerKey = groupId + ":" + consumerId;
        long offset = getOffset(topic, consumerKey, partition);
        
        string messages = getMessages(topic, partition, offset);
        
        if (!messages.empty() && messages.find("No messages") == string::npos) {
            if (!first) {
                response << ",";
            }
            response << "{\"partition\":" << partition 
                     << ",\"offset\":" << offset 
                     << ",\"messages\":" << messages << "}";
            first = false;
            hasMessages = true;
        }
    }
    
    response << "]}";
    
    if (!hasMessages) {
        return "{\"consumer\":\"" + consumerId + 
               "\",\"group\":\"" + groupId + 
               "\",\"topic\":\"" + topic +
               "\",\"messages\":[],\"message\":\"No new messages\"}";
    }
    
    return response.str();
}

// ==================== Replication Methods ====================

void TopicManager::registerBroker(const BrokerInfo& broker) {
    replicationManager.registerBroker(broker);
}

void TopicManager::unregisterBroker(int brokerId) {
    replicationManager.unregisterBroker(brokerId);
}

int TopicManager::getPartitionLeader(const string& topic, int partition) {
    return replicationManager.getPartitionLeader(topic, partition);
}

void TopicManager::setPartitionLeader(const string& topic, int partition, int leaderBrokerId) {
    replicationManager.setPartitionLeader(topic, partition, leaderBrokerId);
}

void TopicManager::addFollower(const string& topic, int partition, int followerBrokerId) {
    replicationManager.addFollower(topic, partition, followerBrokerId);
}

bool TopicManager::isPartitionLeader(const string& topic, int partition) {
    return replicationManager.isLeader(topic, partition);
}

vector<int> TopicManager::getPartitionReplicas(const string& topic, int partition) {
    return replicationManager.getFollowers(topic, partition);
}

void TopicManager::replicateMessage(const string& topic, int partition, 
                                   long offset, const string& message) {
    replicationManager.replicateToFollowers(topic, partition, offset, message);
}

bool TopicManager::receiveReplication(const string& topic, int partition, 
                                     long offset, const string& message) {
    LogLockGuard lock(&topicMutex);
    
    auto it = topicsMetadata.find(topic);
    if (it == topicsMetadata.end()) {
        return false;
    }
    
    auto& partitions = it->second.partitions;
    if (partition < 0 || partition >= static_cast<int>(partitions.size())) {
        return false;
    }
    
    auto partitionPtr = partitions[partition];
    
    ofstream file(partitionPtr->filePath, ios::app);
    if (!file.is_open()) {
        return false;
    }
    
    time_t ts = time(nullptr);
    file << offset << "|" << ts << "|" << message << "\n";
    file.close();
    
    cout << "[REPLICATION] Follower received message for " << topic 
              << "-" << partition << " offset " << offset << endl;
    
    return true;
}

// ==================== Metadata Methods ====================

string TopicManager::getTopicMetadata(const string& topicName) {
    LogLockGuard lock(&topicMutex);
    
    cout << "[METADATA] ========== START ==========" << endl;
    cout << "[METADATA] Looking for: '" << topicName << "'" << endl;
    cout << "[METADATA] topicsMetadata size: " << topicsMetadata.size() << endl;
    
    // Print ALL keys in topicsMetadata
    cout << "[METADATA] All topics in topicsMetadata:" << endl;
    for (const auto& pair : topicsMetadata) {
        cout << "  - '" << pair.first << "' (partitions: " << pair.second.partitionCount << ")" << endl;
    }
    
    auto it = topicsMetadata.find(topicName);
    if (it == topicsMetadata.end()) {
        cout << "[METADATA] ❌ Topic NOT found!" << endl;
        cout << "[METADATA] ========== END (ERROR) ==========" << endl;
        return "{\"status\":\"ERROR\",\"message\":\"Topic not found: " + topicName + "\"}";
    }
    
    cout << "[METADATA] ✅ Topic found!" << endl;
    
    const TopicMetadata& meta = it->second;
    
    string response = "{";
    response += "\"status\":\"OK\",";
    response += "\"topic\":\"" + meta.topicName + "\",";
    response += "\"partitionCount\":" + to_string(meta.partitionCount) + ",";
    response += "\"partitions\":[";
    
    for (size_t i = 0; i < meta.partitions.size(); i++) {
        if (i > 0) response += ",";
        response += "{";
        response += "\"id\":" + to_string(meta.partitions[i]->partitionId) + ",";
        response += "\"nextOffset\":" + to_string(meta.partitions[i]->nextOffset.load());
        response += "}";
    }
    
    response += "]}";
    
    cout << "[METADATA] Response: " << response << endl;
    cout << "[METADATA] ========== END (OK) ==========" << endl;
    return response;
}

string TopicManager::getAllTopicsMetadata() {
    LogLockGuard lock(&topicMutex);
    
    if (topicsMetadata.empty()) {
        return "{\"status\":\"OK\",\"topics\":[]}";
    }
    
    string response = "{\"status\":\"OK\",\"topics\":[";
    
    bool first = true;
    for (const auto& pair : topicsMetadata) {
        if (!first) response += ",";
        first = false;
        
        const TopicMetadata& meta = pair.second;
        response += "{";
        response += "\"topic\":\"" + meta.topicName + "\",";
        response += "\"partitionCount\":" + to_string(meta.partitionCount);
        response += "}";
    }
    
    response += "]}";
    return response;
}

string TopicManager::getClusterStatus() {
    return metadataService.getClusterSummary();
}

string TopicManager::getBrokerList() {
    auto activeBrokers = metadataService.getActiveBrokers();
    
    stringstream response;
    response << "ACTIVE BROKERS [" << activeBrokers.size() << "]\n";
    
    for (int brokerId : activeBrokers) {
        auto info = metadataService.getBrokerInfo(brokerId);
        response << "  " << info.toString() << "\n";
    }
    
    return response.str();
}

// ==================== Recovery ====================

void TopicManager::recover() {
    LogLockGuard lock(&topicMutex);
    
    cout << "[TopicManager::recover] Starting recovery..." << endl;
    
    // Scan the data directory to find all log files
    map<string, set<int>> topicPartitions;
    string dataDir = "data/";
    vector<string> logFiles = getLogFiles(dataDir);
    
    cout << "[TopicManager::recover] Found " << logFiles.size() << " log files" << endl;
    
    for (const auto& file : logFiles) {
        string filename = file.substr(dataDir.length());
        size_t dashPos = filename.find('-');
        if (dashPos == string::npos) continue;
        
        string topicName = filename.substr(0, dashPos);
        size_t dotPos = filename.find('.', dashPos);
        if (dotPos == string::npos) continue;
        
        string partitionStr = filename.substr(dashPos + 1, dotPos - dashPos - 1);
        try {
            int partitionId = stoi(partitionStr);
            topicPartitions[topicName].insert(partitionId);
            cout << "[TopicManager::recover] Found: " << topicName << "-" << partitionId << endl;
        } catch (...) {
            continue;
        }
    }
    
    cout << "[TopicManager::recover] Found " << topicPartitions.size() << " topics" << endl;
    
    // Recover each topic
    for (const auto& topicEntry : topicPartitions) {
        const string& topicName = topicEntry.first;
        const set<int>& partitionIds = topicEntry.second;
        
        cout << "[TopicManager::recover] Recovering topic: " << topicName 
                  << " with " << partitionIds.size() << " partitions" << endl;
        
        TopicMetadata meta;
        meta.topicName = topicName;
        meta.partitionCount = partitionIds.size();
        
        for (int partitionId : partitionIds) {
            auto part = make_shared<PartitionMetadata>();
            part->partitionId = partitionId;
            part->filePath = "data/" + topicName + "-" + to_string(partitionId) + ".log";
            
            long maxOffset = -1;
            ifstream file(part->filePath);
            if (file.is_open()) {
                string line;
                while (getline(file, line)) {
                    size_t pos = line.find('|');
                    if (pos != string::npos) {
                        try {
                            long offset = stol(line.substr(0, pos));
                            maxOffset = max(maxOffset, offset);
                        } catch (...) {}
                    }
                }
                file.close();
            }
            
            // Check index file health; rebuild if missing or corrupted
            string indexPath = "data/" + topicName + "-" + to_string(partitionId) + ".index";
            bool rebuildIndex = false;
            ifstream testIndex(indexPath, ios::in | ios::binary);
            if (!testIndex.is_open()) {
                rebuildIndex = true;
            } else {
                testIndex.seekg(0, ios::end);
                if (testIndex.tellg() % 16 != 0) {
                    rebuildIndex = true;
                }
                testIndex.close();
            }

            if (rebuildIndex) {
                cout << "[TopicManager::recover] Index missing or corrupt. Rebuilding: " << indexPath << endl;
                ifstream logFileForIdx(part->filePath, ios::in | ios::binary);
                ofstream indexFile(indexPath, ios::out | ios::binary | ios::trunc);
                if (logFileForIdx.is_open() && indexFile.is_open()) {
                    string logLine;
                    streampos currentLineStart = 0;
                    while (true) {
                        currentLineStart = logFileForIdx.tellg();
                        if (!getline(logFileForIdx, logLine)) {
                            break;
                        }
                        size_t pos = logLine.find('|');
                        if (pos != string::npos) {
                            try {
                                long offset = stol(logLine.substr(0, pos));
                                long long offVal = offset;
                                long long posVal = currentLineStart;
                                indexFile.write(reinterpret_cast<const char*>(&offVal), sizeof(offVal));
                                indexFile.write(reinterpret_cast<const char*>(&posVal), sizeof(posVal));
                            } catch (...) {}
                        }
                    }
                }
                if (logFileForIdx.is_open()) logFileForIdx.close();
                if (indexFile.is_open()) indexFile.close();
            }

            part->nextOffset = maxOffset + 1;
            meta.partitions.push_back(part);
            cout << "[TopicManager::recover] Partition " << partitionId 
                      << " nextOffset = " << part->nextOffset << endl;
        }
        
        topicsMetadata[topicName] = meta;
        cout << "[TopicManager::recover] Added topic to topicsMetadata: " << topicName << endl;
    }
    
    cout << "[TopicManager::recover] Recovery complete. topicsMetadata size = " << topicsMetadata.size() << endl;
    
    // Print all topics in topicsMetadata
    cout << "[TopicManager::recover] Topics in metadata:" << endl;
    for (const auto& pair : topicsMetadata) {
        cout << "  - " << pair.first << " (partitions: " << pair.second.partitionCount << ")" << endl;
    }
}