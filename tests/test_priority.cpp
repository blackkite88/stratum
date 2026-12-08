#include <iostream>
#include <cassert>
#include "../broker/TopicManager.h"
using namespace std;

int main() {
    cout << "=== Testing Priority-Based Message Queuing ===" << endl;

    TopicManager tm(1);
    
    // Create topic with 1 partition
    tm.createTopic("priority_topic", 1);

    int partitionId = 0;
    
    // Append messages with different priorities
    tm.appendMessage("priority_topic", "key1", "Low Priority Msg", partitionId, 0);
    tm.appendMessage("priority_topic", "key1", "High Priority Msg", partitionId, 3);
    tm.appendMessage("priority_topic", "key1", "Medium Priority Msg", partitionId, 1);
    tm.appendMessage("priority_topic", "key1", "Another High Priority Msg", partitionId, 3);

    // Retrieve messages
    string result = tm.getMessages("priority_topic", 0, -1);
    
    cout << "Retrieved messages after offset -1 (sorted by priority):" << endl;
    cout << result << endl;

    size_t posHigh1 = result.find("High Priority Msg");
    size_t posHigh2 = result.find("Another High Priority Msg");
    size_t posMedium = result.find("Medium Priority Msg");
    size_t posLow = result.find("Low Priority Msg");

    assert(posHigh1 != string::npos);
    assert(posHigh2 != string::npos);
    assert(posMedium != string::npos);
    assert(posLow != string::npos);

    assert(posHigh1 < posHigh2);
    assert(posHigh2 < posMedium);
    assert(posMedium < posLow);

    cout << "✅ Priority sorting assertions PASSED!" << endl;
    return 0;
}
