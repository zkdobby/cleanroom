#include <iostream>

#include "greet/greet.h"

int main(int argc, char** argv) {
  std::cout << greeting(argc > 1 ? argv[1] : "cleanroom") << "\n";
  return 0;
}
