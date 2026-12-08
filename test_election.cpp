#include <iostream>
#include "broker/MetadataService.h"
#include "broker/BrokerInfo.h"
using namespace std;

int main() {
    MetadataService svc(1);
    
    // Register 3 brokers
    BrokerInfo b1; b1.brokerId = 1; b1.host = "localhost"; b1.port = 9092;
    BrokerInfo b2; b2.brokerId = 2; b2.host = "localhost"; b2.port = 9093;
    BrokerInfo b3; b3.brokerId = 3; b3.host = "localhost"; b3.port = 9094;
    
    svc.registerBroker(b1);
    svc.registerBroker(b2);
    svc.registerBroker(b3);
    
    // Create topic with broker 2 as leader
    svc.createTopic("payments", 2);
    svc.addPartition("payments", 0, 2, {2, 3});
    svc.addPartition("payments", 1, 2, {2, 3});
    
    cout << "Before: payments-0 leader = " 
              << svc.getPartitionMetadata("payments", 0).leaderBrokerId << endl;
    cout << "Before: payments-1 leader = " 
              << svc.getPartitionMetadata("payments", 1).leaderBrokerId << endl;
    
    cout << ">>> Simulating Broker 2 going DOWN <<<" << endl;
    svc.unregisterBroker(2);
    
    cout << "After: payments-0 leader = " 
              << svc.getPartitionMetadata("payments", 0).leaderBrokerId << endl;
    cout << "After: payments-1 leader = " 
              << svc.getPartitionMetadata("payments", 1).leaderBrokerId << endl;
    
    return 0;
}
