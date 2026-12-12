#include "common.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <csignal>
#include <cerrno>
#include <cstring>
#include <cstdio>
#include <cstdlib>
#include <cctype>

#include <atomic>
#include <condition_variable>
#include <iostream>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

const int RES_TIMEOUT_MS = 10000;

int connect_broker(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd == -1) { perror("socket"); return -1; }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1) { close(fd); return -1; }
    if (connect(fd, (const sockaddr*)&addr, sizeof(addr)) == -1) {
        perror("connect");
        close(fd);
        return -1;
    }
    return fd;
}

std::string g_id;
int g_fd = -1;
std::mutex g_out_mutex;
std::mutex g_m;
std::condition_variable g_cv;
std::string g_last_res;
std::set<std::string> g_seen_events;
bool g_closed = false;
bool g_quitting = false;
Journal g_journal;

void out(const std::string& dir, const std::string& s) {
    std::lock_guard<std::mutex> lk(g_out_mutex);
    printf("[%s %s] %s %s\n", g_id.c_str(), wall_time().c_str() + 11, dir.c_str(), s.c_str());
    fflush(stdout);
}

void reader_thread() {
    LineReader reader(MAX_RES_LINE);
    std::string line;
    while (true) {
        int r = reader.read_line(g_fd, line);
        if (r != 1) {
            std::string why = (r == 0) ? "EOF" : (r == -2) ? "frame too long" : strerror(errno);
            {
                std::lock_guard<std::mutex> lk(g_m);
                if (!g_closed && !g_quitting) out("!!", "connection closed: " + why);
                g_closed = true;
            }
            g_cv.notify_all();
            return;
        }
        out("<<", line);
        std::vector<std::string> f = split(line, ';');
        if (f[0] == "EVT") {
            g_journal.write(g_id, f.size() > 2 ? f[2] : "-", "EVT " + (f.size() > 1 ? f[1] : ""),
                            f.size() > 4 ? f[3] + "=" + f[4] : line);
            std::lock_guard<std::mutex> lk(g_m);
            if (f.size() > 2) g_seen_events.insert(f[2]);
            g_cv.notify_all();
        } else if (f[0] == "RES") {
            std::lock_guard<std::mutex> lk(g_m);
            g_last_res = line;
            g_cv.notify_all();
        }
    }
}

bool request(long long& next_id, const std::string& op_and_args, std::string& res) {
    std::string rid = std::to_string(next_id++);
    std::string line = "REQ;" + rid + ";" + g_id + ";" + op_and_args;
    {
        std::lock_guard<std::mutex> lk(g_m);
        if (g_closed) { out("!!", "not connected"); return false; }
        g_last_res.clear();
    }
    out(">>", line);
    if (!send_line(g_fd, line, true)) {
        out("!!", std::string("send failed: ") + strerror(errno));
        return false;
    }
    std::unique_lock<std::mutex> lk(g_m);
    bool got = g_cv.wait_for(lk, std::chrono::milliseconds(RES_TIMEOUT_MS), [&] {
        return g_closed || g_last_res.rfind("RES;" + rid + ";", 0) == 0;
    });
    if (g_last_res.rfind("RES;" + rid + ";", 0) == 0) {
        res = g_last_res;
        g_journal.write(g_id, rid, op_and_args, res.substr(res.find(';', 4) + 1));
        return true;
    }

    std::string why = got ? "connection closed" : "timeout";
    out("!!", "#" + rid + " result UNKNOWN (" + why + ")");
    g_journal.write(g_id, rid, op_and_args, "UNKNOWN " + why);
    return false;
}

int run_interactive(int port, const std::string& run_dir) {
    g_fd = connect_broker(port);
    if (g_fd == -1) return 3;
    g_journal.open(run_dir + "/journal_client_" + g_id + ".csv", "client");
    out("**", "pid=" + std::to_string(getpid()) + " connected to 127.0.0.1:" + std::to_string(port));
    std::thread rt(reader_thread);

    long long next_id = 1;
    std::string res;
    if (!request(next_id, "HELLO", res) || res.find(";OK;") == std::string::npos) {
        out("!!", "HELLO rejected, exit");
        shutdown(g_fd, SHUT_RDWR);
        rt.join();
        close(g_fd);
        return 4;
    }

    bool quit_sent = false;
    std::string line;
    while (std::getline(std::cin, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.empty() || line[0] == '#') continue;
        std::istringstream ss(line);
        std::vector<std::string> w;
        std::string word;
        while (ss >> word) w.push_back(word);
        if (w.empty()) continue;

        if (w[0] == "!sleep" && w.size() == 2) {
            usleep((useconds_t)atoi(w[1].c_str()) * 1000);
            continue;
        }
        if (w[0] == "!wait-event" && w.size() >= 2) {
            int ms = (w.size() >= 3) ? atoi(w[2].c_str()) : 5000;
            std::unique_lock<std::mutex> lk(g_m);
            bool ok = g_cv.wait_for(lk, std::chrono::milliseconds(ms),
                                    [&] { return g_seen_events.count(w[1]) > 0 || g_closed; });
            ok = ok && g_seen_events.count(w[1]) > 0;
            lk.unlock();
            out("**", "wait-event " + w[1] + ": " + (ok ? "received" : "TIMEOUT"));
            continue;
        }
        if (w[0] == "!drop") {
            out("**", "dropping connection WITHOUT QUIT");
            g_journal.write(g_id, "-", "DROP", "no QUIT");
            {
                std::lock_guard<std::mutex> lk(g_m);
                g_closed = true;
            }
            shutdown(g_fd, SHUT_RDWR);
            rt.join();
            close(g_fd);
            return 0;
        }
        if (w[0] == "!raw") {
            std::string raw = line.substr(line.find("!raw") + 5);
            out(">>", raw + "   (raw)");
            send_line(g_fd, raw, true);
            usleep(300 * 1000);
            continue;
        }

        std::string op = w[0];
        for (char& c : op) c = (char)toupper((unsigned char)c);
        std::string req = op;
        bool bad = false;
        for (size_t i = 1; i < w.size(); i++) {
            if (w[i].find(';') != std::string::npos) bad = true;
            req += ";" + w[i];
        }
        if (bad) { out("!!", "fields must not contain ';'"); continue; }
        if (op == "QUIT") { std::lock_guard<std::mutex> lk(g_m); g_quitting = true; }
        request(next_id, req, res);
        if (op == "QUIT") { quit_sent = true; break; }
        bool closed;
        { std::lock_guard<std::mutex> lk(g_m); closed = g_closed; }
        if (closed) break;
    }
    if (!quit_sent) {
        bool closed;
        { std::lock_guard<std::mutex> lk(g_m); closed = g_closed; }
        if (!closed) {
            { std::lock_guard<std::mutex> lk(g_m); g_quitting = true; }
            request(next_id, "QUIT", res);
        }
    }
    shutdown(g_fd, SHUT_RDWR);
    rt.join();
    close(g_fd);
    out("**", "exit");
    g_journal.close();
    return 0;
}

struct LoadResult {
    int ok = 0, errors = 0;
    long long rtt_sum_us = 0;
    long long finish_us = 0;
};

std::mutex g_lm;
std::condition_variable g_lcv;
int g_ready = 0;
bool g_go = false, g_may_quit = false;

bool sync_req(int fd, LineReader& rd, const std::string& line, const std::string& rid, std::string& res) {
    if (!send_line(fd, line, true)) return false;
    int r = rd.read_line(fd, res, RES_TIMEOUT_MS);
    return r == 1 && res.rfind("RES;" + rid + ";OK", 0) == 0;
}

void load_worker(int port, int idx, int count, LoadResult* out_res) {
    std::string id = "L" + std::to_string(idx);
    int fd = connect_broker(port);
    LineReader rd(MAX_RES_LINE);
    std::string res;
    bool hello = fd != -1 && sync_req(fd, rd, "REQ;1;" + id + ";HELLO", "1", res);
    {
        std::unique_lock<std::mutex> lk(g_lm);
        g_ready++;
        g_lcv.notify_all();
        g_lcv.wait(lk, [] { return g_go; });
    }
    for (int i = 0; i < count; i++) {
        if (!hello) { out_res->errors++; continue; }
        std::string rid = std::to_string(i + 2);
        std::string tok = id + "-" + std::to_string(i + 1);
        long long t0 = mono_us();
        bool ok = sync_req(fd, rd, "REQ;" + rid + ";" + id + ";PROBE;" + tok, rid, res) &&
                  res == "RES;" + rid + ";OK;PROBE;" + tok;
        long long t1 = mono_us();
        if (ok) { out_res->ok++; out_res->rtt_sum_us += t1 - t0; }
        else out_res->errors++;
    }
    {
        std::unique_lock<std::mutex> lk(g_lm);
        out_res->finish_us = mono_us();
        g_lcv.wait(lk, [] { return g_may_quit; });
    }
    if (fd != -1) {
        if (hello) sync_req(fd, rd, "REQ;" + std::to_string(count + 2) + ";" + id + ";QUIT",
                            std::to_string(count + 2), res);
        close(fd);
    }
}

bool diag(int fd, LineReader& rd, int rid, long long& cpu, long long& rss) {
    std::string res;
    std::string r = std::to_string(rid);
    if (!sync_req(fd, rd, "REQ;" + r + ";-;DIAG", r, res)) return false;
    for (const std::string& f : split(res, ';')) {
        if (f.rfind("cpu_ms=", 0) == 0) cpu = atoll(f.c_str() + 7);
        if (f.rfind("rss_kb=", 0) == 0) rss = atoll(f.c_str() + 7);
    }
    return true;
}

int run_load(int port, int n, int count, const std::string& csv) {
    if (n < 1 || n > 10 || count < 1) { fprintf(stderr, "--load 1..10\n"); return 2; }
    int mon = connect_broker(port);
    if (mon == -1) return 3;
    LineReader mrd(MAX_RES_LINE);

    std::vector<LoadResult> results(n);
    std::vector<std::thread> th;
    for (int i = 0; i < n; i++) th.emplace_back(load_worker, port, i + 1, count, &results[i]);
    {
        std::unique_lock<std::mutex> lk(g_lm);
        g_lcv.wait(lk, [&] { return g_ready == n; });
    }
    long long cpu0 = 0, cpu1 = 0, rss = 0, rss0 = 0;
    diag(mon, mrd, 1, cpu0, rss0);
    long long t0 = mono_us();
    {
        std::lock_guard<std::mutex> lk(g_lm);
        g_go = true;
    }
    g_lcv.notify_all();

    while (true) {
        bool all = true;
        {
            std::lock_guard<std::mutex> lk(g_lm);
            for (auto& r : results) if (r.finish_us == 0) all = false;
        }
        if (all) break;
        usleep(1000);
    }
    long long t_end = 0;
    for (auto& r : results) if (r.finish_us > t_end) t_end = r.finish_us;
    diag(mon, mrd, 2, cpu1, rss);
    {
        std::lock_guard<std::mutex> lk(g_lm);
        g_may_quit = true;
    }
    g_lcv.notify_all();
    for (auto& t : th) t.join();
    close(mon);

    int S = 0, E = 0;
    long long rtt = 0;
    for (auto& r : results) { S += r.ok; E += r.errors; rtt += r.rtt_sum_us; }
    double T = (t_end - t0) / 1e6;
    double rtt_ms = S ? (rtt / 1000.0) / S : 0;
    double thr = T > 0 ? S / T : 0;
    printf("N=%d S/E=%d/%d T=%.4f s RTT_avg=%.3f ms S/T=%.1f req/s CPU=%lld ms RAM=%lld KB\n",
           n, S, E, T, rtt_ms, thr, cpu1 - cpu0, rss);
    if (!csv.empty()) {
        bool exists = (access(csv.c_str(), F_OK) == 0);
        FILE* f = fopen(csv.c_str(), "a");
        if (f) {
            if (!exists) fprintf(f, "N,S,E,T_s,RTT_ms,thr_rps,cpu_ms,rss_kb\n");
            fprintf(f, "%d,%d,%d,%.4f,%.3f,%.1f,%lld,%lld\n", n, S, E, T, rtt_ms, thr, cpu1 - cpu0, rss);
            fclose(f);
        }
    }
    return E == 0 ? 0 : 1;
}

int main(int argc, char* argv[]) {
    signal(SIGPIPE, SIG_IGN);
    int port = DEFAULT_PORT, load = 0, count = 50;
    std::string run_dir = ".", csv;
    for (int i = 1; i < argc; i++) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) port = atoi(argv[++i]);
        else if (a == "--id" && i + 1 < argc) g_id = argv[++i];
        else if (a == "--dir" && i + 1 < argc) run_dir = argv[++i];
        else if (a == "--load" && i + 1 < argc) load = atoi(argv[++i]);
        else if (a == "--count" && i + 1 < argc) count = atoi(argv[++i]);
        else if (a == "--csv" && i + 1 < argc) csv = argv[++i];
        else {
            fprintf(stderr, "usage: client [--port P] --id A [--dir D]\n"
                            "       client [--port P] --load N [--count 50] [--csv file]\n");
            return 2;
        }
    }
    if (load > 0) return run_load(port, load, count, csv);
    if (g_id.empty()) { fprintf(stderr, "--id is required\n"); return 2; }
    return run_interactive(port, run_dir);
}
