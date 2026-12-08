#include "Broker.h"
#include <iostream>
#include <sstream>
#include <vector>
#include <cstring>
#include <unordered_map>
#ifdef _WIN32
#include "mingw.thread.h"
#else
#include <thread>
using namespace std;
#endif


class StatsLockGuard {
    PlatformMutex* mtx;
public:
    StatsLockGuard(PlatformMutex* m) : mtx(m) {
#ifdef _WIN32
        EnterCriticalSection(mtx);
#else
        mtx->lock();
#endif
    }
    ~StatsLockGuard() {
#ifdef _WIN32
        LeaveCriticalSection(mtx);
#else
        mtx->unlock();
#endif
    }
};

Broker::Broker(int port)
    : port(port), server_fd(INVALID_SOCKET_VAL), running(false), messagesProduced(0), messagesConsumed(0) {
#ifdef _WIN32
    InitializeCriticalSection(&statsMutex);
#endif
}

Broker::~Broker() {
    stop();
#ifdef _WIN32
    DeleteCriticalSection(&statsMutex);
#endif
}

bool Broker::start() {
#ifdef _WIN32
    WSADATA wsaData;
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        cerr << "WSAStartup failed.\n";
        return false;
    }
#endif

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == INVALID_SOCKET_VAL) {
        cerr << "Failed to create socket.\n";
#ifdef _WIN32
        WSACleanup();
#endif
        return false;
    }

    int opt = 1;
#ifdef _WIN32
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));
#else
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif

    sockaddr_in address;
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr*)&address, sizeof(address)) == SOCKET_ERROR_VAL) {
        cerr << "Bind failed.\n";
        CLOSE_SOCKET(server_fd);
#ifdef _WIN32
        WSACleanup();
#endif
        return false;
    }

    if (listen(server_fd, 10) == SOCKET_ERROR_VAL) {
        cerr << "Listen failed.\n";
        CLOSE_SOCKET(server_fd);
#ifdef _WIN32
        WSACleanup();
#endif
        return false;
    }

    running = true;
    
    // ✅ CHANGE THIS LINE - Show "BROKER IS ON FIRE!" instead
    cout << "🔥🔥🔥 BROKER IS ON FIRE! 🔥🔥🔥" << endl;
    cout << "🔥 Listening on port " << port << " 🔥" << endl;
    cout.flush();

    while (running) {
        sockaddr_in clientAddr;
        socklen_t clientLen = sizeof(clientAddr);
        SOCKET_TYPE clientSocket = accept(server_fd, (struct sockaddr*)&clientAddr, &clientLen);
        
        if (clientSocket == INVALID_SOCKET_VAL) {
            if (!running) break;
            cerr << "Accept failed.\n";
            continue;
        }

        cout << "🔥🔥🔥 NEW CLIENT ACCEPTED! 🔥🔥🔥" << endl;
        cout.flush();

        // Use thread on all platforms
        thread clientThread([this, clientSocket]() {
            cout << "🔥 CLIENT THREAD STARTED!" << endl;
            cout.flush();
            this->handleClient(clientSocket);
        });
        clientThread.detach();
    }

    return true;
}

void Broker::stop() {
    if (running) {
        running = false;
        if (server_fd != INVALID_SOCKET_VAL) {
            CLOSE_SOCKET(server_fd);
            server_fd = INVALID_SOCKET_VAL;
        }
#ifdef _WIN32
        WSACleanup();
#endif
    }
}

void Broker::handleClient(SOCKET_TYPE clientSocket) {
    cout << "🔥🔥🔥 handleClient() EXECUTING! 🔥🔥🔥" << endl;
    cout.flush();
    
    char buffer[4096];
    while (true) {
        memset(buffer, 0, sizeof(buffer));
        int bytesReceived = recv(clientSocket, buffer, sizeof(buffer) - 1, 0);
        if (bytesReceived <= 0) {
            break;
        }
        
        string request(buffer);

        cout << "[BROKER] ========================================" << endl;
        cout << "[BROKER] RAW REQUEST: '" << request << "'" << endl;
        cout << "[BROKER] REQUEST LENGTH: " << request.length() << endl;
        cout << "[BROKER] REQUEST HEX: ";

        for (char c : request) {
            cout << hex << (int)(unsigned char)c << " ";
        }
        cout << dec << endl;
        cout << "[BROKER] ========================================" << endl;

        // Trim whitespace and newlines
        while (!request.empty() && (request.back() == '\r' || request.back() == '\n' || request.back() == ' ')) {
            request.pop_back();
        }

        if (request.empty()) {
            continue;
        }

        cout << "[DEBUG] Received: " << request << endl;

        stringstream ss(request);
        string action;
        ss >> action;

        cout << "[BROKER] PARSED ACTION: '" << action << "'" << endl;
        cout << "[BROKER] ACTION LENGTH: " << action.length() << endl;

        string response;

        if (action == "CREATE_TOPIC") {
            string topic;
            int partitions = 1;
            ss >> topic >> partitions;

            cout << "[DEBUG] CREATE_TOPIC: topic=" << topic << ", partitions=" << partitions << endl;

            if (!topic.empty() && topicManager.createTopic(topic, partitions)) {
                cout << "[CREATE_TOPIC] topic=" << topic << " partitions=" << partitions << endl;
                response = "OK\n";
            } else {
                response = "ERROR: Failed to create topic\n";
            }
        } 
        else if (action == "METADATA") {
            cout << "[BROKER] ✅✅✅ METADATA DETECTED! ✅✅✅" << endl;
            string topic;
            ss >> topic;
            cout << "Topic received in metadata: " << topic << endl;
            
            string metadataResponse;
            if (topic.empty()) {
                cout << "Topic is empty - getting all metadata" << endl;
                metadataResponse = topicManager.getAllTopicsMetadata();
            } else {
                cout << "Getting metadata for topic: " << topic << endl;
                metadataResponse = topicManager.getTopicMetadata(topic);
            }
            
            // Make sure response ends with newline
            response = metadataResponse;
            if (response.empty() || response.back() != '\n') {
                response += "\n";
            }
        }
        else if (action == "PRODUCE") {
            string topic;
            string key;
            ss >> topic >> key;

            string message;
            getline(ss, message);

            if (!message.empty() && message[0] == ' ') {
                message = message.substr(1);
            }

            cout << "[DEBUG] PRODUCE: topic=" << topic << ", key=" << key << ", message=" << message << endl;

            int partitionId;
            long offset = topicManager.appendMessage(topic, key, message, partitionId);

            if (offset != -1) {
                response = "{\"status\":\"OK\",\"partition\":" + to_string(partitionId) + ",\"offset\":" + to_string(offset) + "}\n";
                
                {
                    StatsLockGuard statsLock(&statsMutex);
                    messagesProduced++;
                }
            } else {
                response = "ERROR: Failed to produce message\n";
            }
        } 
        else if (action == "PRODUCE_PRIORITY") {
            string topic;
            string key;
            int priority = 0;
            ss >> topic >> key >> priority;

            string message;
            getline(ss, message);

            if (!message.empty() && message[0] == ' ') {
                message = message.substr(1);
            }

            cout << "[DEBUG] PRODUCE_PRIORITY: topic=" << topic << ", key=" << key << ", priority=" << priority << ", message=" << message << endl;

            int partitionId;
            long offset = topicManager.appendMessage(topic, key, message, partitionId, priority);

            if (offset != -1) {
                response = "{\"status\":\"OK\",\"partition\":" + to_string(partitionId) + ",\"offset\":" + to_string(offset) + "}\n";
                
                {
                    StatsLockGuard statsLock(&statsMutex);
                    messagesProduced++;
                }
            } else {
                response = "ERROR: Failed to produce priority message\n";
            }
        }
        else if (action == "CONSUME") {
            string topic;
            int partition;
            int offset;

            if (ss >> topic >> partition >> offset) {
                cout << "[CONSUME] topic=" << topic << " partition=" << partition << " offset=" << offset << endl;

                string messagesData = topicManager.getMessages(topic, partition, offset);
                response = messagesData + "\n";

                long count = 0;
                stringstream temp(messagesData);
                string line;
                while (getline(temp, line)) {
                    if (!line.empty()) count++;
                }

                {
                    StatsLockGuard statsLock(&statsMutex);
                    messagesConsumed += count;
                    cout << "[STATS] Produced=" << messagesProduced << " Consumed=" << messagesConsumed << endl;
                }
            } else {
                response = "ERROR: Invalid CONSUME command\n";
            }
        } 
        else if (action == "JOIN_GROUP") {
            string topic, groupId, consumerId;
            if (ss >> topic >> groupId >> consumerId) {
                cout << "[JOIN_GROUP] topic=" << topic << ", group=" << groupId << ", consumer=" << consumerId << endl;
                if (topicManager.joinGroup(groupId, topic, consumerId)) {
                    response = "{\"status\":\"OK\",\"message\":\"Joined group\"}\n";
                } else {
                    response = "{\"status\":\"ERROR\",\"message\":\"Failed to join group\"}\n";
                }
            } else {
                response = "ERROR: Invalid JOIN_GROUP command\n";
            }
        }
        else if (action == "LEAVE_GROUP") {
            string groupId, consumerId;
            if (ss >> groupId >> consumerId) {
                if (topicManager.leaveGroup(groupId, consumerId)) {
                    response = "{\"status\":\"OK\",\"message\":\"Left group\"}\n";
                } else {
                    response = "{\"status\":\"ERROR\",\"message\":\"Failed to leave group\"}\n";
                }
            } else {
                response = "ERROR: Invalid LEAVE_GROUP command\n";
            }
        }
        else if (action == "POLL") {
            string groupId, consumerId;
            if (ss >> groupId >> consumerId) {
                cout << "[POLL] group=" << groupId << ", consumer=" << consumerId << endl;
                response = topicManager.getMessagesForConsumer(groupId, consumerId) + "\n";
            } else {
                response = "ERROR: Invalid POLL command\n";
            }
        }
        else if (action == "ASSIGNMENTS") {
            string groupId, consumerId;
            if (ss >> groupId >> consumerId) {
                auto partitions = topicManager.getConsumerPartitions(groupId, consumerId);
                
                stringstream assignmentResp;
                assignmentResp << "{\"consumer\":\"" << consumerId 
                              << "\",\"group\":\"" << groupId 
                              << "\",\"partitions\":[";
                
                for (size_t i = 0; i < partitions.size(); i++) {
                    if (i > 0) assignmentResp << ",";
                    assignmentResp << partitions[i];
                }
                assignmentResp << "]}";
                
                response = assignmentResp.str() + "\n";
            } else {
                response = "ERROR: Invalid ASSIGNMENTS command\n";
            }
        }
        else if (action == "COMMIT") {
            string topic;
            string consumerId;
            int partition;
            long offset;
            if (ss >> topic >> consumerId >> partition >> offset) {
                if (topicManager.commitOffset(topic, consumerId, partition, offset)) {
                    response = "{\"status\":\"OK\"}\n";
                } else {
                    response = "{\"status\":\"ERROR\",\"message\":\"Failed to commit offset\"}\n";
                }
            } else {
                response = "ERROR: Invalid COMMIT command\n";
            }
        } 
        else if (action == "GET_OFFSET") {
            string topic;
            string consumerId;
            int partition;
            if (ss >> topic >> consumerId >> partition) {
                long offset = topicManager.getOffset(topic, consumerId, partition);
                response = "{\"offset\":" + to_string(offset) + "}\n";
            } else {
                response = "ERROR: Invalid GET_OFFSET command\n";
            }
        }
        else if (action == "CLUSTER_STATUS") {
            response = topicManager.getClusterStatus();
            if (response.empty() || response.back() != '\n') {
                response += "\n";
            }
        }
        else if (action == "BROKER_LIST") {
            response = topicManager.getBrokerList();
            if (response.empty() || response.back() != '\n') {
                response += "\n";
            }
        }
        else {
            response = "ERROR: Unknown command: " + action + "\n";
        }

        // Send response
        cout << "[DEBUG] Sending response: " << response;
        send(clientSocket, response.c_str(), response.length(), 0);
    }
    
    CLOSE_SOCKET(clientSocket);
}