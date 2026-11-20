// Copyright 2026 Couchbase, Inc.
// SPDX-License-Identifier: Apache-2.0

// WakeWord: a counter threads sleep on until it changes. Internal.
//
// On Linux it is a bare futex. std::atomic::wait spins through sched_yield
// before it sleeps and routes every notify through a table of waiter counts
// shared by all addresses; here a sleeper goes straight to the kernel and a
// Bump with nobody sleeping costs one load. Elsewhere it is std::atomic
// wait/notify.
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

#if defined(__linux__)
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <climits>
#include <ctime>
#else
#include <thread>
#endif

namespace magma::journal::detail {

class WakeWord {
public:
    uint32_t Load() const {
        return word.load(std::memory_order_acquire);
    }

    // Blocks while the word still reads `seen`. May return early; callers
    // re-check their condition and call again.
    void Wait(uint32_t seen) const {
#if defined(__linux__)
        // Sleeper count then word, against Bump's word then sleeper count:
        // both seq_cst, so one side always sees the other's store.
        sleepers.fetch_add(1, std::memory_order_seq_cst);
        syscall(SYS_futex,
                static_cast<const void*>(&word),
                FUTEX_WAIT_PRIVATE,
                seen,
                nullptr,
                nullptr,
                0);
        sleepers.fetch_sub(1, std::memory_order_relaxed);
#else
        word.wait(seen, std::memory_order_acquire);
#endif
    }

    // Wait, for at most `timeout`.
    void WaitFor(uint32_t seen, std::chrono::microseconds timeout) const {
#if defined(__linux__)
        const auto us = timeout.count();
        const timespec ts{static_cast<time_t>(us / 1'000'000),
                          static_cast<long>(us % 1'000'000) * 1000};
        sleepers.fetch_add(1, std::memory_order_seq_cst);
        syscall(SYS_futex,
                static_cast<const void*>(&word),
                FUTEX_WAIT_PRIVATE,
                seen,
                &ts,
                nullptr,
                0);
        sleepers.fetch_sub(1, std::memory_order_relaxed);
#else
        if (word.load(std::memory_order_acquire) == seen) {
            std::this_thread::sleep_for(timeout);
        }
#endif
    }

    // Advances the word and wakes every sleeper.
    void Bump() {
#if defined(__linux__)
        word.fetch_add(1, std::memory_order_seq_cst);
        if (sleepers.load(std::memory_order_seq_cst) != 0) {
            syscall(SYS_futex,
                    static_cast<void*>(&word),
                    FUTEX_WAKE_PRIVATE,
                    INT_MAX,
                    nullptr,
                    nullptr,
                    0);
        }
#else
        word.fetch_add(1, std::memory_order_release);
        word.notify_all();
#endif
    }

private:
    std::atomic<uint32_t> word{0};
#if defined(__linux__)
    mutable std::atomic<uint32_t> sleepers{0};
#endif
};

static_assert(sizeof(std::atomic<uint32_t>) == 4);

} // namespace magma::journal::detail
