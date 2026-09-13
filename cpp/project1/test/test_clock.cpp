// The clock every measured interval uses.
//
// Everything this project times - the per-request latency in the client hub, the
// per-set wall clock the driver prints, and the SmallBank benchmark's wall clock
// and latency distribution - is measured with pb::Clock, which is
// std::chrono::steady_clock. On Windows that matters, because the clock a
// program usually gets is the system timer, whose period is 15.6 ms by default
// and 0.5-1 ms only while some process on the machine has raised the resolution:
// an interval shorter than one tick measures as exactly zero, and five replicas
// in one process answer a request in a few hundred microseconds.
//
// On MinGW steady_clock is backed by QueryPerformanceCounter, whose tick is well
// under a microsecond, so no extra machinery is needed. These two tests are what
// stop that from silently regressing - they are the C++ port's equivalent of the
// Go implementation's internal/hrtime tests, which had to reach for kernel32.dll
// because the Go runtime reads the coarser interrupt-time page instead.
//
// Timers, timeouts and deadlines are a separate question and are not covered
// here: at 20 ms and above the granularity of the event loop is not in doubt.
#include <chrono>
#include <thread>

#include "common/eventloop.hpp"
#include "doctest/doctest.h"

using namespace pb;

TEST_SUITE("clock") {

// The reason this matters: the clock must resolve an interval far shorter than
// the system timer period, so that one consensus round does not measure as zero.
TEST_CASE("the clock resolves an interval far below the system timer period") {
    // The smallest interval the clock can tell apart at all.
    const auto start = Clock::now();
    Clock::duration d{};
    while (d == Clock::duration::zero()) d = Clock::now() - start;

    const auto us = std::chrono::duration_cast<std::chrono::microseconds>(d);
    CHECK_MESSAGE(us.count() < 100, "the smallest measurable interval is ", us.count(),
                  " us; the clock is too coarse to time one consensus round");
    // Its own advertised resolution should agree.
    CHECK(static_cast<double>(Clock::period::num) / Clock::period::den < 1e-4);
}

// The tick-to-duration conversion is right, checked against an interval long
// enough for any clock to measure.
TEST_CASE("the clock is monotonic and correctly scaled") {
    const auto start = Clock::now();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const auto got = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - start);

    REQUIRE_MESSAGE(got.count() > 0, "the clock read ", got.count(), " ms after a 50 ms sleep");
    // A loaded machine oversleeps, so only the lower bound is tight; a wildly
    // high reading would mean the conversion factor is wrong, not that the
    // machine is busy.
    CHECK_MESSAGE(got.count() >= 45, "50 ms measured as ", got.count(), " ms");
    CHECK_MESSAGE(got.count() < 1000, "50 ms measured as ", got.count(),
                  " ms; the tick-to-duration conversion is wrong");
}

}  // TEST_SUITE
