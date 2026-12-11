/**
 * This file is part of the Coyote <https://github.com/fpgasystems/Coyote>
 *
 * MIT Licence
 * Copyright (c) 2021-2025, Systems Group, ETH Zurich
 * All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:

 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.

 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

#include <iostream>
#include <cstdlib>
#include <chrono>
#include <thread>
#include <memory>

// External library for easier parsing of CLI arguments by the executable
#include <boost/program_options.hpp>

// Coyote-specific includes
#include <coyote/cBench.hpp>
#include <coyote/cThread.hpp>
#include <constants.hpp>
#include <port_dispatcher.hpp>
#include <stall_watchdog.hpp>

constexpr bool const IS_CLIENT = true;

// Note, how the Coyote thread is passed by reference; to avoid creating a copy of
// the thread object which can lead to undefined behaviour and bugs.
double run_bench(
    coyote::cThread &coyote_thread, coyote::rdmaSg &sg,
    int *mem, uint transfers, uint n_runs, bool operation, BenchProgress *progress
) {
    // When writing, the server asserts the written payload is correct (which the client sets)
    // When reading, the client asserts the read payload is correct (which the server sets)
    for (int i = 0; i < sg.len / sizeof(int); i++) {
        mem[i] = operation ? i : 0;
    }

    // Before every benchmark, record the completion counter and sync with server
    // Sync is in a way equivalent to MPI_Barrier()
    // progress is only set when the stall watchdog is enabled (--watchdog); otherwise nothing is tracked
    if (progress) {
        progress->size = sg.len;
        progress->transfers = transfers;
        progress->n_runs = n_runs;
    }
    uint32_t run_idx = 0;

    uint32_t base = 0;
    auto prep_fn = [&]() {
        if (progress) {
            progress->startRun(coyote_thread, run_idx++, transfers);
            progress->phase = BenchPhase::SYNC;
        }
        base = coyote_thread.checkCompleted(coyote::CoyoteOper::LOCAL_WRITE);
        coyote_thread.connSync(IS_CLIENT);
    };
    
    /* Benchmark function; as eplained in the README
     * For RDMA_WRITEs, the client writes multiple times to the server and then the server writes the same content back
     * For RDMA READs, the client reads from the server multiple times
     * In boths cases, that means there will be n_transfers completed writes to local memory (LOCAL_WRITE)
     */
    coyote::CoyoteOper coyote_operation = operation ? coyote::CoyoteOper::REMOTE_RDMA_WRITE : coyote::CoyoteOper::REMOTE_RDMA_READ;
    auto bench_fn = [&]() {
        if (progress) { progress->phase = BenchPhase::INVOKE; }
        for (int i = 0; i < transfers; i++) {
            coyote_thread.invoke(coyote_operation, sg);
            if (progress) { progress->addInvoked(); }
        }

        if (progress) { progress->phase = BenchPhase::WAIT_LOCAL_WRITE; }
        while ((uint32_t) (coyote_thread.checkCompleted(coyote::CoyoteOper::LOCAL_WRITE) - base) != transfers) {}
    };

    // Execute benchmark
    coyote::cBench bench(n_runs, 0);
    bench.execute(bench_fn, prep_fn);

    // Functional correctness check
    if (!operation) {
        for (int i = 0; i < sg.len / sizeof(int); i++) {
            assert(mem[i] == i);
        }
    }
    
    // For writes, divide by 2, since that is sent two ways (from client to server and then from server to client)
    // Reads are one way, so no need to scale
    return bench.getAvg() / (1. + (double) operation);
}

/* Streaming mode: write continuously to the server for `seconds`, like perftest's ib_write_bw.
 * The server never writes back; a message counts as done once the server ACKed its last packet
 * (REMOTE_RDMA_WRITE completion). At most STREAM_MAX_OUTSTANDING_MSGS messages are posted ahead.
 * Returns the number of completed messages; elapsed_ns is the time from the first post until all are ACKed.
 */
uint64_t run_stream(coyote::cThread &coyote_thread, coyote::rdmaSg &sg, double seconds, double &elapsed_ns, BenchProgress *progress) {
    // The watchdog sees one run per size; no incoming data is expected (the server does not write back)
    if (progress) {
        progress->size = sg.len;
        progress->transfers = 0;
        progress->n_runs = 1;
        progress->startRun(coyote_thread, 0, 0);
        progress->phase = BenchPhase::INVOKE;
    }

    const uint32_t base = coyote_thread.checkCompleted(coyote::CoyoteOper::REMOTE_RDMA_WRITE);
    uint64_t posted = 0;

    auto start = std::chrono::steady_clock::now();
    auto deadline = start + std::chrono::duration_cast<std::chrono::steady_clock::duration>(std::chrono::duration<double>(seconds));
    while (std::chrono::steady_clock::now() < deadline) {
        // The completion counter is 32 bit; differences stay correct across a wrap
        uint32_t done = coyote_thread.checkCompleted(coyote::CoyoteOper::REMOTE_RDMA_WRITE) - base;
        if ((uint32_t) posted - done < STREAM_MAX_OUTSTANDING_MSGS) {
            coyote_thread.invoke(coyote::CoyoteOper::REMOTE_RDMA_WRITE, sg);
            posted++;
            if (progress) { progress->addInvoked(); }
        }
    }

    // Drain: wait for the ACKs of everything posted
    if (progress) { progress->phase = BenchPhase::WAIT_REMOTE_WRITE; }
    while ((uint32_t) (coyote_thread.checkCompleted(coyote::CoyoteOper::REMOTE_RDMA_WRITE) - base) != (uint32_t) posted) {}

    elapsed_ns = std::chrono::duration<double, std::nano>(std::chrono::steady_clock::now() - start).count();
    return posted;
}

int main(int argc, char *argv[])  {
    // CLI arguments
    bool operation;
    std::string server_ip;
    unsigned int min_size, max_size, n_runs;
    int cc_module;
    double stream_seconds;
    bool watchdog_enabled;

    boost::program_options::options_description runtime_options("Coyote Perf RDMA Options");
    runtime_options.add_options()
        ("ip_address,i", boost::program_options::value<std::string>(&server_ip), "Server's IP address")
        ("operation,o", boost::program_options::value<bool>(&operation)->default_value(false), "Benchmark operation: READ(0) or WRITE(1)")
        ("runs,r", boost::program_options::value<unsigned int>(&n_runs)->default_value(N_RUNS_DEFAULT), "Number of times to repeat the test")
        ("min_size,x", boost::program_options::value<unsigned int>(&min_size)->default_value(MIN_TRANSFER_SIZE_DEFAULT), "Starting (minimum) transfer size")
        ("max_size,X", boost::program_options::value<unsigned int>(&max_size)->default_value(MAX_TRANSFER_SIZE_DEFAULT), "Ending (maximum) transfer size")
        ("cc_module,c", boost::program_options::value<int>(&cc_module)->default_value(-1), "CC module to activate on this node before connecting (ID: 0 DCQCN, 1 IDENTITY, 16 EXT_IDENTITY, 17 EXT_ML_GENERAL, 255 build default); -1 leaves it unchanged")
        ("stream,s", boost::program_options::value<double>(&stream_seconds)->default_value(STREAM_SECONDS_DEFAULT), "Streaming mode: write continuously for this many seconds per size, no write-back by the server (must match the server); 0 disables it")
        ("watchdog,w", boost::program_options::bool_switch(&watchdog_enabled), "Stall watchdog: print the benchmark state and counters after " STALL_TIMEOUT_STR " s without progress");
    boost::program_options::variables_map command_line_arguments;
    boost::program_options::store(boost::program_options::parse_command_line(argc, argv, runtime_options), command_line_arguments);
    boost::program_options::notify(command_line_arguments);

    HEADER("CLI PARAMETERS:");
    std::cout << "Server's TCP address: " << server_ip << std::endl;
    std::cout << "Benchmark operation: " << (operation ? "WRITE" : "READ") << std::endl;
    std::cout << "Number of test runs: " << n_runs << std::endl;
    std::cout << "Starting transfer size: " << min_size << std::endl;
    std::cout << "Ending transfer size: " << max_size << std::endl;
    std::cout << "CC module: " << (cc_module < 0 ? std::string("unchanged") : std::to_string(cc_module)) << std::endl;
    std::cout << "Streaming: " << (stream_seconds > 0 ? std::to_string(stream_seconds) + " s per size" : std::string("off")) << std::endl;
    std::cout << "Stall watchdog: " << (watchdog_enabled ? "on" : "off") << std::endl << std::endl;

    if (cc_module > 255) {
        throw std::runtime_error("CC module must be an ID between 0 and 255, or -1");
    }
    if (stream_seconds < 0) {
        throw std::runtime_error("Streaming duration must not be negative");
    }
    if (stream_seconds > 0 && !operation) {
        throw std::runtime_error("Streaming mode only supports WRITE (-o 1)");
    }

    /* Coyote completely abstracts the complexity behind exchanging QPs and setting up an RDMA connection
     * Instead, given a cThread, the target RDMA buffer size and the remote server's TCP address,
     * One can use the function initRDMA, which will allocate the buffer and 
     * Exchange the necessary information with the server; the server calls the equivalent function but without the IP address
     *
     * The server can serve several clients in parallel (one Coyote thread and port per client), so the client first
     * asks the server's port dispatcher which port to use. The server's worker for that port may not be listening yet
     * right after start-up, so connection attempts are retried for a short while.
     */
    uint16_t port = requestPort(server_ip);
    std::cout << "Assigned port: " << port << std::endl << std::endl;

    coyote::cThread coyote_thread(DEFAULT_VFPGA_ID, getpid(), 0);

    // Select the CC module before the QP is set up: a module switch does not hand over rates of existing QPs
    if (cc_module >= 0) {
        coyote_thread.setCcModule((uint8_t) cc_module);
    }

    int *mem = nullptr;
    for (unsigned int attempt = 0; ; attempt++) {
        try {
            mem = (int *) coyote_thread.initRDMA(max_size, port, server_ip.c_str());
            break;
        } catch (const std::runtime_error &e) {
            bool not_listening_yet = std::string(e.what()).find("Could not connect") != std::string::npos;
            if (!not_listening_yet || attempt >= CONNECT_RETRIES) { throw; }
            std::this_thread::sleep_for(std::chrono::milliseconds(CONNECT_RETRY_DELAY_MS));
        }
    }
    if (!mem) { throw std::runtime_error("Could not allocate memory; exiting..."); }
    std::cout << "Connected (ctid " << coyote_thread.getCtid() << ")" << std::endl << std::endl;

    // Optional: prints the state of the benchmark if it stops making progress (--watchdog)
    // Declared after the Coyote thread, so it stops first
    std::unique_ptr<BenchProgress> progress;
    std::unique_ptr<StallWatchdog> watchdog;
    if (watchdog_enabled) {
        progress = std::make_unique<BenchProgress>();
        watchdog = std::make_unique<StallWatchdog>(coyote_thread, *progress, "client");
    }

    std::cout << "Waiting for all clients to connect..." << std::endl << std::endl;

    // Benchmark sweep of latency and throughput
    HEADER("RDMA BENCHMARK: CLIENT");
    unsigned int curr_size = min_size;
    while(curr_size <= max_size) {
        // Start of a size section: the server only answers once all of its clients have reached this point,
        // so all clients start the section together; within the section, the runs follow each other without further waiting
        if (progress) { progress->phase = BenchPhase::SYNC; }
        coyote_thread.connSync(IS_CLIENT);
        auto section_start = std::chrono::steady_clock::now();

        std::cout << "Size: " << std::setw(8) << curr_size << "; ";
        
        coyote::rdmaSg sg = { .len = curr_size };

        if (stream_seconds > 0) {
            double elapsed_ns;
            uint64_t n_msgs = run_stream(coyote_thread, sg, stream_seconds, elapsed_ns, progress.get());
            if (progress) { progress->phase = BenchPhase::SYNC; }
            coyote_thread.connSync(IS_CLIENT);  // Tells the server this client finished streaming
            double throughput = ((double) n_msgs * (double) curr_size) / (1024.0 * 1024.0 * elapsed_ns * 1e-9);
            std::cout << "Streamed " << n_msgs << " messages in " << elapsed_ns / 1e6 << " ms; Throughput: "
                      << std::setw(8) << throughput << " MB/s (" << throughput * 8.0 * 1.048576 / 1e3 << " Gbit/s)" << std::endl;
            curr_size *= 2;
            continue;
        }
    
        double throughput_time = run_bench(coyote_thread, sg, mem, N_THROUGHPUT_REPS, n_runs, operation, progress.get());
        auto throughput_end = std::chrono::steady_clock::now();
        if (progress) { progress->phase = BenchPhase::SYNC; }
        coyote_thread.connSync(IS_CLIENT);  // Tells the server this client finished its throughput runs
        auto latency_start = std::chrono::steady_clock::now();
        double throughput = ((double) N_THROUGHPUT_REPS * (double) curr_size) / (1024.0 * 1024.0 * throughput_time * 1e-9);
        std::cout << "Average throughput: " << std::setw(8) << throughput << " MB/s; ";
        
        double latency_time = run_bench(coyote_thread, sg, mem, N_LATENCY_REPS, n_runs, operation, progress.get());
        auto section_end = std::chrono::steady_clock::now();
        if (progress) { progress->phase = BenchPhase::SYNC; }
        coyote_thread.connSync(IS_CLIENT);  // Tells the server this client finished its latency runs
        std::cout << "Average latency: " << std::setw(8) << latency_time / 1e3 << " us; ";

        // Wall-clock time of the whole section, including the syncs between runs
        std::chrono::duration<double, std::milli> throughput_section = throughput_end - section_start;
        std::chrono::duration<double, std::milli> latency_section = section_end - latency_start;
        std::cout << "Section time: throughput " << std::setw(8) << throughput_section.count() << " ms, latency "
                  << std::setw(8) << latency_section.count() << " ms" << std::endl;

        curr_size *= 2;
    }

    // Final sync and exit
    if (progress) { progress->phase = BenchPhase::SYNC; }
    coyote_thread.connSync(IS_CLIENT);
    if (progress) { progress->phase = BenchPhase::DONE; }
    return EXIT_SUCCESS;
}
