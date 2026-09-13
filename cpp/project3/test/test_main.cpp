#define DOCTEST_CONFIG_IMPLEMENT
#include "doctest.h"

#include <string_view>
int durable_child(const std::string& dir, const std::string& scenario);
int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--durable-child") {
        return durable_child(argv[2], argv[3]);
    }
    return doctest::Context(argc, argv).run();
}
