// tests/test_replication.cpp
#include "../broker/TopicManager.h"
#include <iostream>
#include <thread>
#include <chrono>
using namespace std;

void testReplication() {
    cout << "=== Testing Replication ===" << endl;
    
    // Simulate multiple brokers
    int brokerId = 1;
    TopicManager tm(brokerId);
    
    // Register brokers in cluster
    cout << "\n1. Setting up cluster..." << endl;
    
    BrokerInfo broker1(1, "localhost", 9092);
    BrokerInfo broker2(2, "localhost", 9093);
    BrokerInfo broker3(3, "localhost", 9094);
    
    tm.registerBroker(broker1);
    tm.registerBroker(broker2);
    tm.registerBroker(broker3);
    
    // Create topic with replication
    cout << "\n2. Creating topic 'orders' with 3 partitions..." << endl;
    tm.createTopic("orders", 3);
    
    // Set partition leaders (simulate election)
    cout << "\n3. Assigning partition leaders..." << endl;
    tm.setPartitionLeader("orders", 0, 1);  // Broker1 is leader
    tm.setPartitionLeader("orders", 1, 1);  // Broker1 is leader
    tm.setPartitionLeader("orders", 2, 1);  // Broker1 is leader
    
    // Add followers
    tm.addFollower("orders", 0, 2);
    tm.addFollower("orders", 0, 3);
    tm.addFollower("orders", 1, 2);
    tm.addFollower("orders", 1, 3);
    tm.addFollower("orders", 2, 2);
    tm.addFollower("orders", 2, 3);
    
    // Check leadership
    cout << "\n4. Checking leadership..." << endl;
    bool isLeader = tm.isPartitionLeader("orders", 0);
    cout << "Broker 1 is leader for partition 0: " << (isLeader ? "Yes" : "No") << endl;
    
    vector<int> replicas = tm.getPartitionReplicas("orders", 0);
    cout << "Partition 0 replicas: ";
    for (int id : replicas) cout << id << " ";
    cout << endl;
    
    // Produce messages (leader handles replication)
    cout << "\n5. Producing messages..." << endl;
    for (int i = 1; i <= 6; i++) {
        int partitionId;
        long offset = tm.appendMessage("orders", "", "Message " + to_string(i), partitionId);
        cout << "Message " << i << " -> partition " << partitionId 
                  << ", offset " << offset << endl;
    }
    
    // Read messages
    cout << "\n6. Reading messages from partitions..." << endl;
    for (int p = 0; p < 3; p++) {
        cout << "Partition " << p << ":" << endl;
        string msgs = tm.getMessages("orders", p, 0);
        cout << msgs << endl;
    }
    
    cout << "\n=== Replication Test Complete ===" << endl;
}

int main() {
    system("mkdir -p data");
    system("mkdir -p data/meta");
    system("mkdir -p data/offsets");
    
    testReplication();
    return 0;
}