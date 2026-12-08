#include "Broker.h"
#include <iostream>
using namespace std;

int main() {
    Broker broker(9092);
    if (!broker.start()) {
        cerr << "Failed to start the broker.\n";
        return 1;
    }
    return 0;
}
