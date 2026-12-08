// broker/ConsumerGroup.cpp
#include "ConsumerGroup.h"
#include <iostream>
#include <algorithm>
using namespace std;

void ConsumerGroup::addConsumer(const string& consumerId) {
    auto it = consumers.find(consumerId);
    if (it == consumers.end()) {
        consumers[consumerId] = ConsumerInfo(consumerId);
    } else {
        it->second.active = true;
        it->second.lastHeartbeat = chrono::steady_clock::now();
    }
}

void ConsumerGroup::removeConsumer(const string& consumerId) {
    consumers.erase(consumerId);
    // Remove partition assignments for this consumer
    for (auto it = partitionAssignments.begin(); it != partitionAssignments.end();) {
        if (it->second == consumerId) {
            it = partitionAssignments.erase(it);
        } else {
            ++it;
        }
    }
}

void ConsumerGroup::updateHeartbeat(const string& consumerId) {
    auto it = consumers.find(consumerId);
    if (it != consumers.end()) {
        it->second.lastHeartbeat = chrono::steady_clock::now();
        it->second.active = true;
    }
}

int ConsumerGroup::getConsumerCount() const {
    return consumers.size();
}

vector<string> ConsumerGroup::getActiveConsumers() {
    vector<string> active;
    auto now = chrono::steady_clock::now();
    
    for (auto& pair : consumers) {
        auto elapsed = chrono::duration_cast<chrono::seconds>(
            now - pair.second.lastHeartbeat
        );
        
        // Consider consumer dead if no heartbeat for 30 seconds
        if (elapsed.count() < 30) {
            active.push_back(pair.first);
        }
    }
    return active;
}

void ConsumerGroup::clearAssignments() {
    partitionAssignments.clear();
}