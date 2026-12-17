#include <iostream>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cerrno>
#include <ctime>
#include <string>
#include <vector>
#include <sstream>
#include <pthread.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

using namespace std;

#define BUF 1024
#define DISPLAY_EVERY 5   // seconds

struct Client {
    string name;
    struct sockaddr_in addr;
    int received;
    int dropped;
    time_t last;
};

vector<Client> table_;
pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;
int sockfd;

// everything a reply thread needs (its own copy)
struct Reply {
    char msg[BUF];
    int len;
    struct sockaddr_in addr;
    int delay_ms;
    string name;
    string seq;
};

string addr_str(const struct sockaddr_in &a) {
    char ip[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &a.sin_addr, ip, sizeof(ip));
    return string(ip) + ":" + to_string(ntohs(a.sin_port));
}

bool same_addr(const struct sockaddr_in &a, const struct sockaddr_in &b) {
    return a.sin_addr.s_addr == b.sin_addr.s_addr && a.sin_port == b.sin_port;
}

// caller must hold table_lock
int find_client(const struct sockaddr_in &a) {
    for (size_t i = 0; i < table_.size(); i++)
        if (same_addr(table_[i].addr, a)) return i;
    return -1;
}

void print_table() {
    pthread_mutex_lock(&table_lock);
    time_t now = time(NULL);
    cout << "\n---------------- Client table (" << table_.size() << ") ----------------" << endl;
    printf("%-10s %-22s %6s %8s %10s\n", "Name", "Address", "Msgs", "Dropped", "Last msg");
    for (size_t i = 0; i < table_.size(); i++)
        printf("%-10s %-22s %6d %8d %8lds ago\n", table_[i].name.c_str(),
               addr_str(table_[i].addr).c_str(), table_[i].received,
               table_[i].dropped, (long)(now - table_[i].last));
    cout << "-----------------------------------------------------------\n" << endl;
    pthread_mutex_unlock(&table_lock);
}

// one thread per delayed echo; main thread is never blocked
void *reply_thread(void *arg) {
    Reply *r = (Reply *)arg;
    usleep(r->delay_ms * 1000);
    sendto(sockfd, r->msg, r->len, 0, (struct sockaddr *)&r->addr, sizeof(r->addr));
    printf("Echo %s %s (%d ms)\n", r->name.c_str(), r->seq.c_str(), r->delay_ms);
    fflush(stdout);
    delete r;
    return NULL;
}

int main(int argc, char *argv[]) {
    if (argc < 4) {
        cerr << "Usage: " << argv[0] << " <port> <drop_percent> <max_delay_ms> [inactive_seconds]" << endl;
        return 1;
    }
    int port = atoi(argv[1]);
    int drop_percent = atoi(argv[2]);
    int max_delay = atoi(argv[3]);
    int inactive = (argc > 4) ? atoi(argv[4]) : 15;

    srand(time(NULL));

    sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    if (sockfd < 0) { perror("socket"); return 1; }

    int opt = 1;
    setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    // receive timeout so we can print the table / expire clients while idle
    struct timeval tv;
    tv.tv_sec = 0;
    tv.tv_usec = 200000;
    setsockopt(sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    struct sockaddr_in saddr;
    memset(&saddr, 0, sizeof(saddr));
    saddr.sin_family = AF_INET;
    saddr.sin_port = htons(port);
    saddr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(sockfd, (struct sockaddr *)&saddr, sizeof(saddr)) < 0) {
        perror("bind"); return 1;
    }

    cout << "UDP ping server on port " << port << " | drop " << drop_percent
         << "% | max delay " << max_delay << " ms | inactive " << inactive << " s" << endl;

    time_t last_display = time(NULL);
    char buf[BUF];

    while (1) {
        struct sockaddr_in caddr;
        socklen_t clen = sizeof(caddr);
        int n = recvfrom(sockfd, buf, BUF - 1, 0, (struct sockaddr *)&caddr, &clen);

        if (n < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                perror("recvfrom"); break;
            }
        } else {
            buf[n] = '\0';
            while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r'))
                buf[--n] = '\0';

            istringstream iss(buf);
            string cmd, name, seq;
            iss >> cmd >> name >> seq;

            pthread_mutex_lock(&table_lock);
            int idx = find_client(caddr);
            if (idx < 0) {
                Client c;
                c.name = name.empty() ? "?" : name;
                c.addr = caddr;
                c.received = 0;
                c.dropped = 0;
                c.last = time(NULL);
                table_.push_back(c);
                idx = table_.size() - 1;
                printf("JOIN %s %s\n", c.name.c_str(), addr_str(caddr).c_str());
                fflush(stdout);
            }
            if (cmd == "HELLO" && !name.empty())
                table_[idx].name = name;   // fix up name if first datagram wasn't HELLO
            table_[idx].received++;
            table_[idx].last = time(NULL);
            string cname = table_[idx].name;

            if (cmd == "HELLO") {
                pthread_mutex_unlock(&table_lock);
                string r = "WELCOME " + cname;
                sendto(sockfd, r.c_str(), r.size(), 0, (struct sockaddr *)&caddr, clen);
            } else if (cmd == "PING") {
                bool drop = (rand() % 100) < drop_percent;
                if (drop) table_[idx].dropped++;
                pthread_mutex_unlock(&table_lock);

                if (drop) {
                    printf("Drop %s %s\n", cname.c_str(), seq.c_str());
                    fflush(stdout);
                } else {
                    Reply *r = new Reply;
                    // echo back unchanged after the word ECHO
                    string rest(n > 5 ? buf + 5 : "");
                    string echo = "ECHO " + rest;
                    r->len = echo.size() < BUF ? echo.size() : BUF - 1;
                    memcpy(r->msg, echo.c_str(), r->len);
                    r->addr = caddr;
                    r->delay_ms = (max_delay > 0) ? rand() % (max_delay + 1) : 0;
                    r->name = cname;
                    r->seq = seq;

                    pthread_t t;
                    if (pthread_create(&t, NULL, reply_thread, r) != 0) {
                        perror("pthread_create");
                        delete r;
                    } else {
                        pthread_detach(t);
                    }
                }
            } else if (cmd == "LIST") {
                string r = "CLIENTS";
                for (size_t i = 0; i < table_.size(); i++)
                    r += "\n" + table_[i].name + " " + addr_str(table_[i].addr);
                pthread_mutex_unlock(&table_lock);
                sendto(sockfd, r.c_str(), r.size(), 0, (struct sockaddr *)&caddr, clen);
            } else if (cmd == "BYE") {
                printf("LEFT %s (bye)\n", cname.c_str());
                fflush(stdout);
                table_.erase(table_.begin() + idx);
                pthread_mutex_unlock(&table_lock);
            } else {
                pthread_mutex_unlock(&table_lock);
                const char *r = "ERROR unknown command";
                sendto(sockfd, r, strlen(r), 0, (struct sockaddr *)&caddr, clen);
            }
        }

        // remove inactive clients
        pthread_mutex_lock(&table_lock);
        time_t now = time(NULL);
        for (size_t i = 0; i < table_.size();) {
            if (now - table_[i].last >= inactive) {
                printf("LEFT %s (inactive)\n", table_[i].name.c_str());
                fflush(stdout);
                table_.erase(table_.begin() + i);
            } else i++;
        }
        pthread_mutex_unlock(&table_lock);

        if (time(NULL) - last_display >= DISPLAY_EVERY) {
            print_table();
            last_display = time(NULL);
        }
    }
    close(sockfd);
    return 0;
}
