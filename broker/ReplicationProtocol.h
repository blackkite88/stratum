// broker/ReplicationProtocol.h
#pragma once

#include <string>
#include <vector>
using namespace std;

// Replication message types
enum class ReplicationMessageType {
    REPLICATE_REQUEST,
    REPLICATE_RESPONSE,
    FETCH_REQUEST,
    FETCH_RESPONSE,
    LEADER_ELECTION,
    HEARTBEAT
};

// Request from leader to follower
struct ReplicateRequest {
    string topic;
    int partition;
    long offset;
    string message;
    int leaderBrokerId;
    
    string serialize() const {
        return "REPLICATE|" + topic + "|" + to_string(partition) + "|" + 
               to_string(offset) + "|" + to_string(leaderBrokerId) + "|" + message;
    }
    
    static ReplicateRequest deserialize(const string& data) {
        ReplicateRequest req;
        // Parse format: REPLICATE|topic|partition|offset|leaderId|message
        size_t pos = 0;
        size_t end = data.find('|', pos);
        // Skip "REPLICATE"
        pos = end + 1;
        
        end = data.find('|', pos);
        req.topic = data.substr(pos, end - pos);
        pos = end + 1;
        
        end = data.find('|', pos);
        req.partition = stoi(data.substr(pos, end - pos));
        pos = end + 1;
        
        end = data.find('|', pos);
        req.offset = stol(data.substr(pos, end - pos));
        pos = end + 1;
        
        end = data.find('|', pos);
        req.leaderBrokerId = stoi(data.substr(pos, end - pos));
        pos = end + 1;
        
        req.message = data.substr(pos);
        return req;
    }
};

// Response from follower
struct ReplicateResponse {
    bool success;
    long offset;
    string error;
    
    string serialize() const {
        return "REPLICATE_RESPONSE|" + to_string(success) + "|" + 
               to_string(offset) + "|" + error;
    }
};

// Heartbeat between brokers
struct BrokerHeartbeat {
    int brokerId;
    string host;
    int port;
    long timestamp;
    
    string serialize() const {
        return "HEARTBEAT|" + to_string(brokerId) + "|" + 
               host + "|" + to_string(port) + "|" + to_string(timestamp);
    }
};