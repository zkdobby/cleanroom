#include <iostream>

#include "greet/greet.h"

int main() {
  if (greeting("virtax") != "hello, virtax") {
    std::cerr << "greeting(\"virtax\") is \"" << greeting("virtax") << "\"\n";
    return 1;
  }
  std::cout << "ok\n";
  return 0;
}
