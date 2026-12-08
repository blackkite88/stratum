#include "Consumer.h"
#include <iostream>
#include <vector>
using namespace std;

int main() {
    cout << "Starting Consumer client...\n";
    Consumer consumer("localhost", 9092);

    string topic = "orders";
    string consumerId = "consumerA";

    // 1. Get committed offset
    long committedOffset = consumer.getCommittedOffset(topic, consumerId);
    cout << "[SDK] Last committed offset for " << consumerId << ": " << committedOffset << "\n";

    // 2. Poll messages starting after that offset
    cout << "Polling messages starting after offset " << committedOffset << "...\n\n";
    map<int, int> offsets;
offsets[0] = committedOffset;  // Use partition 0
vector<Record> messages = consumer.poll(topic, offsets);

    if (messages.empty()) {
        cout << "No new messages found.\n";
    } else {
        long lastOffset = committedOffset;
        for (const auto& record : messages) {
            cout << "Offset=" << record.offset << "\n";
            cout << "Timestamp=" << record.timestamp << "\n";
            cout << "Message=" << record.message << "\n\n";
            lastOffset = record.offset;
        }

        // 3. Commit the last offset we successfully processed
        cout << "Committing offset " << lastOffset << " for " << consumerId << "...\n";
        if (consumer.commitOffset(topic, consumerId, lastOffset)) {
            cout << "Offset committed successfully!\n";
        } else {
            cerr << "Failed to commit offset!\n";
        }
    }

    cout << "\nConsumer client finished.\n";
    return 0;
}
