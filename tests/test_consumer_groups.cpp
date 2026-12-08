// tests/test_consumer_groups.cpp
#include "../broker/TopicManager.h"
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
using namespace std;

void testConsumerGroups() {
    cout << "=== Testing Consumer Groups ===" << endl;
    
    TopicManager tm;
    
    // 1. Create topic with 3 partitions
    cout << "\n1. Creating topic 'orders' with 3 partitions..." << endl;
    bool created = tm.createTopic("orders", 3);
    if (created) {
        cout << "✅ Topic created successfully!" << endl;
    } else {
        cout << "❌ Failed to create topic" << endl;
        return;
    }
    
    // 2. Join consumers to group
    cout << "\n2. Joining consumers to group 'analytics'..." << endl;
    
    bool joinA = tm.joinGroup("analytics", "orders", "consumerA");
    bool joinB = tm.joinGroup("analytics", "orders", "consumerB");
    bool joinC = tm.joinGroup("analytics", "orders", "consumerC");
    
    cout << "consumerA joined: " << (joinA ? "✅" : "❌") << endl;
    cout << "consumerB joined: " << (joinB ? "✅" : "❌") << endl;
    cout << "consumerC joined: " << (joinC ? "✅" : "❌") << endl;
    
    // 3. Check assignments
    cout << "\n3. Checking partition assignments..." << endl;
    
    auto partitionsA = tm.getConsumerPartitions("analytics", "consumerA");
    auto partitionsB = tm.getConsumerPartitions("analytics", "consumerB");
    auto partitionsC = tm.getConsumerPartitions("analytics", "consumerC");
    
    cout << "consumerA -> partitions: ";
    for (int p : partitionsA) cout << p << " ";
    cout << endl;
    
    cout << "consumerB -> partitions: ";
    for (int p : partitionsB) cout << p << " ";
    cout << endl;
    
    cout << "consumerC -> partitions: ";
    for (int p : partitionsC) cout << p << " ";
    cout << endl;
    
    // 4. Produce messages
    cout << "\n4. Producing 6 messages..." << endl;
    for (int i = 1; i <= 6; i++) {
        int partitionId = -1;
        long offset = tm.appendMessage("orders", "", "Message " + to_string(i), partitionId);
        if (offset != -1) {
            cout << "Message " << i << " -> partition " << partitionId 
                      << ", offset " << offset << endl;
        } else {
            cout << "❌ Failed to produce message " << i << endl;
        }
    }
    
    // 5. Poll each consumer
    cout << "\n5. Polling consumers..." << endl;
    
    cout << "\nconsumerA received:" << endl;
    string messagesA = tm.getMessagesForConsumer("analytics", "consumerA");
    cout << messagesA << endl;
    
    cout << "\nconsumerB received:" << endl;
    string messagesB = tm.getMessagesForConsumer("analytics", "consumerB");
    cout << messagesB << endl;
    
    cout << "\nconsumerC received:" << endl;
    string messagesC = tm.getMessagesForConsumer("analytics", "consumerC");
    cout << messagesC << endl;
    
    // 6. Test rebalancing
    cout << "\n6. Testing rebalancing - adding consumerD..." << endl;
    bool joinD = tm.joinGroup("analytics", "orders", "consumerD");
    cout << "consumerD joined: " << (joinD ? "✅" : "❌") << endl;
    
    auto partitionsD = tm.getConsumerPartitions("analytics", "consumerD");
    cout << "consumerD -> partitions: ";
    for (int p : partitionsD) cout << p << " ";
    cout << endl;
    
    // Check reassignments
    partitionsA = tm.getConsumerPartitions("analytics", "consumerA");
    cout << "consumerA now -> partitions: ";
    for (int p : partitionsA) cout << p << " ";
    cout << endl;
    
    cout << "\n=== Test Complete ===" << endl;
}

int main() {
    // Create data directories
    system("mkdir -p data");
    system("mkdir -p data/meta");
    system("mkdir -p data/offsets");
    
    testConsumerGroups();
    return 0;
}