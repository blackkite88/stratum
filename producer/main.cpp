#include "Producer.h"
#include <iostream>
#include <vector>
#include <string>
using namespace std;

int main() {
    cout << "Starting Producer client...\n";
    Producer producer("localhost", 9092);

    // 1. Create a topic
    cout << "\nCreating topic 'orders'...\n";
    if (producer.createTopic("orders", 3)) {
        cout << "Topic 'orders' created successfully!\n";
    } else {
        cerr << "Failed to create topic 'orders'\n";
    }

    // 2. Send single messages
    cout << "\nSending individual messages...\n";
    int offset1 = producer.send("orders", "user123", "order_1");
    if (offset1 != -1) {
        cout << "Successfully sent 'order_1'. Assigned Offset: " << offset1 << "\n";
    } else {
        cerr << "Failed to send 'order_1'\n";
    }

    int offset2 =
    producer.send(
        "orders",
        "user123",
        "order_2"
    );
    if (offset2 != -1) {
        cout << "Successfully sent 'order_2'. Assigned Offset: " << offset2 << "\n";
    } else {
        cerr << "Failed to send 'order_2'\n";
    }

    // 3. Send a batch of messages
    cout << "\nSending a batch of messages...\n";
    vector<string> batch = {
        "order_3_batch",
        "order_4_batch",
        "order_5_batch"
    };

    vector<int> offsets = producer.sendBatch("orders","user123", batch);
    for (size_t i = 0; i < batch.size(); ++i) {
        if (offsets[i] != -1) {
            cout << "Batch message [" << batch[i] << "] -> Assigned Offset: " << offsets[i] << "\n";
        } else {
            cerr << "Batch message [" << batch[i] << "] -> Failed to send\n";
        }
    }

    cout << "\nProducer client finished.\n";
    return 0;
}
