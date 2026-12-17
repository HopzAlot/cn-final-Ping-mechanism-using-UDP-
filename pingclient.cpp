#include <iostream>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cerrno>
#include <ctime>
#include <string>
#include <set>
#include <sstream>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

using namespace std;

#define BUF 1024
#define PROBE_TIMEOUT_MS 1000

int sockfd;
string name_;
int next_seq = 1;
set<int> timed_out;   // probes already given up on: a later ECHO for these is "late"

double now_ms() {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
}

void set_timeout_ms(int ms) {
    if (ms < 1) ms = 1;
    struct timeval tv;
    tv.tv_sec = ms / 1000;
    tv.tv_usec = (ms % 1000) * 1000;
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
}

void send_msg(const string &m) {
    send(sockfd, m.c_str(), m.size(), 0);
}

// parse "ECHO name seq time"; returns false if not an echo
bool parse_echo(const char *buf, int &seq, double &sent) {
    char nm[256];
    return sscanf(buf, "ECHO %255s %d %lf", nm, &seq, &sent) == 3;
}

// handle ECHOs for probes that already timed out (stale datagrams in the buffer)
int drain_late() {
    int late = 0;
    char buf[BUF];
    while (1) {
        int n = recv(sockfd, buf, BUF - 1, MSG_DONTWAIT);
        if (n <= 0) break;
        buf[n] = '\0';
        int seq; double sent;
        if (parse_echo(buf, seq, sent) && timed_out.count(seq)) {
            timed_out.erase(seq);
            cout << "late reply seq=" << seq << " (discarded)" << endl;
            late++;
        }
    }
    return late;
}

void do_ping(int n) {
    int late = drain_late();
    int sent_cnt = 0, recv_cnt = 0;
    double min_rtt = 0, max_rtt = 0, sum_rtt = 0;
    char buf[BUF];

    for (int i = 0; i < n; i++) {
        int seq = next_seq++;
        double t0 = now_ms();
        char msg[BUF];
        snprintf(msg, sizeof(msg), "PING %s %d %.3f", name_.c_str(), seq, t0);
        send_msg(msg);
        sent_cnt++;

        bool got = false;
        while (1) {
            double left = PROBE_TIMEOUT_MS - (now_ms() - t0);
            if (left <= 0) break;
            set_timeout_ms((int)left + 1);
            int r = recv(sockfd, buf, BUF - 1, 0);
            if (r < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                if (errno == EINTR) continue;
                perror("recv"); break;
            }
            buf[r] = '\0';
            int rseq; double sent_time;
            if (!parse_echo(buf, rseq, sent_time)) continue;

            if (rseq == seq) {
                double rtt = now_ms() - sent_time;
                printf("reply seq=%d time=%.1f ms\n", seq, rtt);
                if (recv_cnt == 0 || rtt < min_rtt) min_rtt = rtt;
                if (recv_cnt == 0 || rtt > max_rtt) max_rtt = rtt;
                sum_rtt += rtt;
                recv_cnt++;
                got = true;
                break;
            } else if (timed_out.count(rseq)) {
                timed_out.erase(rseq);
                printf("late reply seq=%d (discarded)\n", rseq);
                late++;
            }
        }
        if (!got) {
            printf("timeout seq=%d\n", seq);
            timed_out.insert(seq);
        }
    }

    printf("\n--- ping summary for %s ---\n", name_.c_str());
    printf("sent=%d received=%d loss=%.1f%% late=%d\n", sent_cnt, recv_cnt,
           sent_cnt ? 100.0 * (sent_cnt - recv_cnt) / sent_cnt : 0.0, late);
    if (recv_cnt)
        printf("rtt min/avg/max = %.1f/%.1f/%.1f ms\n", min_rtt, sum_rtt / recv_cnt, max_rtt);
    else
        printf("rtt min/avg/max = n/a\n");
}

void do_list() {
    drain_late();
    send_msg("LIST " + name_);
    char buf[BUF];
    double t0 = now_ms();
    while (1) {
        double left = 2000 - (now_ms() - t0);
        if (left <= 0) { cout << "no reply to LIST" << endl; return; }
        set_timeout_ms((int)left + 1);
        int r = recv(sockfd, buf, BUF - 1, 0);
        if (r < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) { cout << "no reply to LIST" << endl; return; }
            if (errno == EINTR) continue;
            perror("recv"); return;
        }
        buf[r] = '\0';
        if (strncmp(buf, "CLIENTS", 7) == 0) { cout << buf << endl; return; }
        int seq; double s;
        if (parse_echo(buf, seq, s) && timed_out.count(seq)) {
            timed_out.erase(seq);
            printf("late reply seq=%d (discarded)\n", seq);
        }
    }
}

int main(int argc, char *argv[]) {
    if (argc < 4) {
        cerr << "Usage: " << argv[0] << " <server_ip> <port> <name>" << endl;
        return 1;
    }
    name_ = argv[3];

    sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd < 0) { perror("socket"); return 1; }

    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof(saddr));
    saddr.sin_family = AF_INET;
    saddr.sin_port = htons(atoi(argv[2]));
    if (inet_pton(AF_INET, argv[1], &saddr.sin_addr) != 1) {
        cerr << "Invalid IP address: " << argv[1] << endl;
        return 1;
    }
    // connected UDP: only datagrams from the server are delivered
    if (connect(sockfd, (struct sockaddr *)&saddr, sizeof(saddr)) < 0) {
        perror("connect"); return 1;
    }

    send_msg("HELLO " + name_);
    set_timeout_ms(2000);
    char buf[BUF];
    int r = recv(sockfd, buf, BUF - 1, 0);
    if (r < 0) { cout << "No WELCOME from server" << endl; }
    else { buf[r] = '\0'; cout << buf << endl; }

    string line;
    while (1) {
        cout << "> " << flush;
        if (!getline(cin, line)) line = "quit";
        istringstream iss(line);
        string cmd;
        iss >> cmd;
        if (cmd == "ping") {
            int n = 0;
            if (!(iss >> n) || n <= 0) { cout << "usage: ping <n>" << endl; continue; }
            do_ping(n);
        } else if (cmd == "list") {
            do_list();
        } else if (cmd == "quit") {
            send_msg("BYE " + name_);
            break;
        } else if (!cmd.empty()) {
            cout << "commands: ping <n>, list, quit" << endl;
        }
    }
    close(sockfd);
    return 0;
}
