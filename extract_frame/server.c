#include "../traffic-monitor/protocol.h"
#include <signal.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <errno.h>
#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#define ROADS_FILE "roads.txt"
#define INCIDENT_LOG "incidents.log"
#define MAX_ROADS 64
#define MAX_STREET 64

#define DEFAULT_SPEED_LIMIT 50
#define INCIDENT_SPEED_LIMIT 30
#define JAM_SPEED_LIMIT 20
#define SLOW_SPEED_TRESHOLD 15
#define JAM_CAR_COUNT 2
#define RESTRICT_DURATION_SEC 120

#define INFO_FILE "info.txt"
#define INFO_INTERVAL_SEC 30
#define MAX_INFO_ITEMS 16

#define MAX_IP 16
#define MAX_EVENTS 64 

#define SUB_WEATHER (1 << 0)
#define SUB_SPORTS (1 << 1)
#define SUB_FUEL (1 << 2)

#define DEFAULT_IP "0.0.0.0"
#define DEFAULT_PORT 2026
#define MAX_CLIENTS 1024

typedef struct Client{
    int fd;
    char ip[MAX_IP];
    uint16_t port;
    uint8_t recv_buff[MAX_FRAME];
    size_t recv_len;
    uint8_t subs;

    uint8_t send_buf[MAX_FRAME * 4];
    size_t send_len;
    int epoll_out_on;
    int closing;
    int dead;

    int road_idx;
    int speed;
    int is_slow;

    struct Client *prev;
    struct Client *next;
}Client;

typedef struct {
    uint8_t category_mask;
    char text[MAX_PAYLOAD - 32];
}InfoItem;

typedef struct{
    char name[MAX_STREET];
    int base_limit;
    int current_limit;
    time_t restrict_until;
    int slow_cars;
}Road;

static Road roads[MAX_ROADS];
static size_t roads_count = 0;
static FILE *incidents_fp = NULL;

static InfoItem info_items[MAX_INFO_ITEMS];
static size_t info_count = 0;
static volatile sig_atomic_t reload_info = 0;

static volatile sig_atomic_t running = 1;
static Client *clients_head = NULL;
static size_t clients_count = 0;

static void load_info_file(const char *filename){
    FILE *fp = fopen(filename, "r");
    if(fp == NULL){
        perror("fopen info.txt");
        return;
    }

    info_count = 0;
    char line[MAX_PAYLOAD];

    while(fgets(line, sizeof(line), fp) != NULL && info_count < MAX_INFO_ITEMS){
        line[strcspn(line, "\n")] = '\0';
        if(line[0] == '\0' || line[0] == '#')
            continue;

        char *sep = strchr(line, '|');
        if(sep == NULL)
            continue;
        *sep = '\0';

        char *cat = line;
        char *msg = sep + 1;
        uint8_t mask = 0;

        if(strcmp(cat, "WEATHER") == 0) 
            mask = SUB_WEATHER;
        else if(strcmp(cat, "FUEL") == 0)
            mask = SUB_FUEL;
        else if(strcmp(cat, "SPORTS") == 0)
            mask = SUB_SPORTS;
        else
            continue;

        info_items[info_count].category_mask = mask;
        snprintf(info_items[info_count].text, sizeof(info_items[info_count].text), "%.16s|%.950s", cat, msg);
        info_count ++;
    }
    fclose(fp);
}

static void list_add_client(Client *c){
    c->prev = NULL;
    c->next = clients_head;
    if(clients_head != NULL)
        clients_head->prev = c;
    clients_head = c;
    clients_count++;
}

static void list_remove_client(Client *c){
    if(c->prev != NULL)
        c->prev->next = c->next;
    else
        clients_head = c->next;

    if(c->next != NULL)
        c->next->prev = c->prev;
    
    if(clients_count > 0)
        clients_count --;
}

static void handle_signal(int sig){
    if(sig == SIGHUP)
        reload_info = 1;
    else
        running = 0;
}

static int setup_signal(void){
    if(signal(SIGPIPE, SIG_IGN) == SIG_ERR){
        perror("signal SIGPIPE");
        return -1;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    if (sigaction(SIGINT, &sa, NULL) < 0) {
        perror("sigaction SIGINT");
        return -1;
    }
    if (sigaction(SIGTERM, &sa, NULL) < 0) {
        perror("sigaction SIGTERM");
        return -1;
    }
    if(sigaction(SIGHUP, &sa, NULL) < 0){
        perror("sigaction SIGHUP");
        return -1;
    }
    return 0;
}

static int set_nonblocking(int fd){
    int flags = fcntl(fd, F_GETFL, 0);
    if(flags < 0){
        perror("fcntl F_GETFL");
        return -1;
    }

    if(fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0){
        perror("fcntl F_SETFL");
        return -1;
    }

    return 0;
}

static void mark_client_dead(int epfd, Client *c){
    if(c == NULL || c->dead)
        return;

    printf("Client with IP: %s and Port: %u is disconnecting\n", c->ip, c->port);
    c->dead = 1;
    epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    c->fd = -1;
}

static void cleanup_dead_clients(void){
    Client *current = clients_head;
    while(current != NULL){
        Client *next = current->next;
        if(current->dead){
            list_remove_client(current);
            free(current);
        }
        current = next;
    }
}
static int set_epoll_out(int epfd, Client* c, int enable){
    if(c->epoll_out_on == enable)
        return 0;

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    if(enable == 1)
        ev.events = EPOLLIN | EPOLLOUT;
        else
            ev.events = EPOLLIN; 
    ev.data.ptr = c;

    if(epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &ev) < 0){
        perror("epoll_ctl MOD");
        return -1;
    }
    c->epoll_out_on = enable;
    return 0;
}

static int flush_send(int epfd, Client *c){
    size_t sent = 0;

    while(sent < c->send_len){
        ssize_t w = write(c->fd, c->send_buf + sent, c->send_len - sent);
        if(w < 0){
            if(errno == EINTR)
                continue;
            if(errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            return -1;
        }
        if(w == 0)
            return -1;
        sent += (size_t)w;
    }

    if(sent > 0){
        size_t remaing = c->send_len - sent;
        if(remaing > 0)
            memmove(c->send_buf, c->send_buf + sent, remaing);
        c->send_len = remaing;
    }

    if(c->send_len > 0){
        if(set_epoll_out(epfd, c, 1) < 0)
            return -1;
    } else{
        if(set_epoll_out(epfd, c, 0) < 0)
            return -1;
    }

    return 0;
}

static void accept_new_client(int epfd, int listen_fd){
    while(1){
        struct sockaddr_in cli_addr;
        socklen_t cli_len = sizeof(cli_addr);

        int cfd = accept(listen_fd, (struct sockaddr *)&cli_addr, &cli_len);
        if(cfd < 0){
            if(errno == EINTR)
                continue;
            if(errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            perror("accept");
            return;
        }

        if(clients_count >= MAX_CLIENTS){
            close(cfd);
            continue;
        }

        if(set_nonblocking(cfd) < 0){
            close(cfd);
            continue;
        }

        Client* c = calloc(1, sizeof(Client));
        if(c == NULL){
            perror("calloc");
            close(cfd);
            return;
        }

        c->fd = cfd;
        c->port = ntohs(cli_addr.sin_port);
        inet_ntop(AF_INET, &cli_addr.sin_addr, c->ip, sizeof(c->ip));

        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN;
        ev.data.ptr = c;
        
        if(epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &ev) < 0){
            perror("epoll_ctl add client");
            close(cfd);
            free(c);
            continue;
        }

        list_add_client(c);
        printf("Client with Ip: %s and Port: %u is connected!\n", c->ip, c->port);
    }
}

static int queue_frame(int epfd, Client *c, uint8_t type, const char *payload){
    size_t space = sizeof(c->send_buf) - c->send_len;
    ssize_t n = pack_frame(c->send_buf + c->send_len, space, type, payload);

    if(n < 0)
        return -1;
    c->send_len += (size_t)n;
    return flush_send(epfd, c);
}

static int enqueue_frame(Client* c, uint8_t type, const char* payload){
    ssize_t space = sizeof(c->send_buf) - c->send_len;
    ssize_t n = pack_frame(c->send_buf + c->send_len, space, type, payload);
    if(n < 0)
        return -1;
    c->send_len += (size_t)n;
    return 0;
}

static void send_info_to_client(int epfd, Client *c, uint8_t mask){
    int queued = 0;
    for(size_t i = 0; i < info_count; ++i){
        if(mask & info_items[i].category_mask){
            if(enqueue_frame(c, MSG_INFO, info_items[i].text) < 0){
                mark_client_dead(epfd, c);
                return ;
            }
            queued = 1;
        }
    }
    if(queued && flush_send(epfd, c) < 0){
        mark_client_dead(epfd, c);
    }
}

static void broadcast_info_to_subs(int epfd){

    Client *curr = clients_head;
    while(curr != NULL){
        Client *next = curr->next;
        if(!curr->dead && !curr->closing && curr->subs != 0){
            send_info_to_client(epfd, curr, curr->subs);
        }
        curr = next; 
    }
}


static void broadcast_frame(int epfd, Client* c, uint8_t type, const char *payload){
    Client* current = clients_head;
    
    while(current != NULL){
        Client* next = current->next;
        if(current != c && current->closing == 0 && !current->dead){
            if(queue_frame(epfd, current, type, payload) < 0)
                mark_client_dead(epfd, current);
        }
        current = next;
    }
}

static int parse_categories(const char *str, uint8_t *out_mask){
    if(str == NULL || str[0] == '\0')
        return -1;

    size_t len = strlen(str);
    if(str[0] == ',' || str[len - 1] == ',' || strstr(str, ",,") != NULL)
        return -1;

    char copy[MAX_PAYLOAD + 1];
    memcpy(copy, str, len + 1);

    uint8_t mask = 0;
    char *saveptr = NULL;
    char *tok = strtok_r(copy, ",", &saveptr);

    while(tok != NULL){
        if(strcmp(tok, "WEATHER") == 0)
            mask |= SUB_WEATHER;
        else if(strcmp(tok, "SPORTS") == 0)
            mask |= SUB_SPORTS;
        else if(strcmp(tok, "FUEL") == 0)
            mask |= SUB_FUEL;
        else
            return -1;

        tok = strtok_r(NULL, ",", &saveptr);
    }

    *out_mask = mask;
    return 0;
}

static int dispatch_command(int epfd, Client* c, const Frame *frame){
    char ack_buf[MAX_PAYLOAD + 1];

    switch(frame->type){
        case MSG_SPEED:{
            char copy[MAX_PAYLOAD + 1];
            memcpy(copy, frame->payload, frame->length + 1);

            char *sep = strchr(copy, '|');
            if(sep == NULL)
                return queue_frame(epfd, c, MSG_ERR, "ERR_FORMAT!The correct format is <street>|<speed>.");
            *sep = '\0';

            const char *street = copy;
            const char *speed = sep + 1;

            if(street[0] == '\0' || speed[0] == '\0' || strchr(speed, '|') != NULL)
                return queue_frame(epfd, c, MSG_ERR, "ERR_FORMAT!Street or speed is missing. The correct format is <street>|<speed>.");

            char *endptr = NULL;
            errno = 0;
            long speed_nr = strtol(speed, &endptr, 10);
            if(errno != 0 || *endptr != '\0' || speed_nr < 0 || speed_nr > 300)
                return queue_frame(epfd, c, MSG_ERR, "ERR_INVALID_PARM.The speed should be between 0 and 300.");
        
            printf("[CMD] %s:%u SPEED: street=%s, speed=%ld km/h\n", c->ip, c->port, street, speed_nr);
            snprintf(ack_buf, sizeof(ack_buf), "CMD = SPEED|STREET=%.900s|SPEED=%ld", street, speed_nr);

            return queue_frame(epfd, c, MSG_ACK, ack_buf);
        }

        case MSG_INCIDENT:{
            char copy[MAX_PAYLOAD + 1];
            memcpy(copy, frame->payload, frame->length + 1);

            char *sep = strchr(copy, '|');
            if(sep == NULL)
                return queue_frame(epfd, c, MSG_ERR, "ERR_FORMAT!The correct format is <street>|<descriptition>.");

            *sep = '\0';
            const char *street = copy;
            const char *description = sep + 1;

            if(street[0] == '\0' || description[0] == '\0')
                return queue_frame(epfd, c, MSG_ERR, "ERR_FORMAT! The street or the describtion can not be empty.The correct format is <street>|<descriptition>.");

            printf("[CMD] %s:%u INCIDENT: street=%s description=%s\n", c->ip, c->port, street, description);

            char alert_buf[MAX_PAYLOAD + 1];
            snprintf(alert_buf, sizeof(alert_buf), "On street %.450s : %.450s", street, description);
            broadcast_frame(epfd, c, MSG_ALERT, alert_buf);

            snprintf(ack_buf, sizeof(ack_buf), "CMD = INCIDENT|STREET = %.450s|DESC=%.450s", street, description);
            return queue_frame(epfd, c, MSG_ACK, ack_buf);
        }

        case MSG_SUB: {
            uint8_t mask = 0;
            if(parse_categories(frame->payload, &mask) < 0)
                return queue_frame(epfd, c, MSG_ERR, "ERR_INVALID_PARAM. Valid categories: WEATHER, SPORTS, FUEL");

            c->subs |=mask;

            printf("[CMD] %s:%u SUB: %s bitmask=0x%02X\n", c->ip, c->port, frame->payload, c->subs);
            snprintf(ack_buf, sizeof(ack_buf), "CMD = SUB | CATS=%.900s|MASK=0x%02X", frame->payload, c->subs);

            if(queue_frame(epfd, c, MSG_ACK, ack_buf))
                return -1;
            send_info_to_client(epfd, c, c->subs);
            return 0;
        }

        case MSG_UNSUB: {
            uint8_t mask = 0;
            if(parse_categories(frame->payload, &mask) < 0)
                return queue_frame(epfd, c, MSG_ERR, "ERR_INVALID_PAR. Valid categories: WEATHER, SPORTS, FUEL");

            c->subs &= ~mask;

            printf("[CMD] %s:%u UNSUB: %s bitmask=0x%02X\n", c->ip, c->port, frame->payload, c->subs);
            snprintf(ack_buf, sizeof(ack_buf), "CMD=UNSUB|CATS=%.900s|MASK=0x%02X", frame->payload, c->subs);

            return queue_frame(epfd, c, MSG_ACK, ack_buf);
        }
        case MSG_QUIT: {
            if(frame->length != 0)
                return queue_frame(epfd, c, MSG_ERR, "ERR_FORMAT|QUIT does not accept parameters.");
            
            printf("[CMD] %s:%u QUIT\n", c->ip, c->port);
            c->closing = 1;

            if(queue_frame(epfd, c, MSG_ACK, "CMD=QUIT. BYE") < 0)
                return -1;
            
            if(c->send_len == 0)
                return 1;
            return 0;
        }

        default: {
            printf("[!] %s:%u Unkown command\n", c->ip, c->port);
            return queue_frame(epfd, c, MSG_ERR, "ERR_UNKNOWN_CMD|The code is not correct.");
        }
    }
}
static int handle_client_read(int epfd, Client* c){
    size_t space= sizeof(c->recv_buff) - c->recv_len;

    if(space == 0)
        return -1;

    ssize_t n = read(c->fd, c->recv_buff + c->recv_len, space);
    if(n == 0)
        return -1;
    if(n < 0){
        if(errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)
            return 0;
        perror("read");
        return -1;
    }

    c->recv_len += (size_t)n;

    while(1){
        Frame frame;
        int res = try_extract_frame(c->recv_buff, &c->recv_len, &frame);

        if(res == 0)
            break;
        if(res < 0){
            queue_frame(epfd, c, MSG_ERR, "ERR_TOO_LARGE");
            return -1;
        }

        if(dispatch_command(epfd, c, &frame) != 0)
            return -1;

        if(c->closing)
            return 0;
    }
   
    return 0;
}

int main(int argc, char *argv[]){
    const char *bind_ip ;
    if(argc >= 2)
        bind_ip = argv[1];
    else
        bind_ip = DEFAULT_IP;

    int port;
    if(argc >= 3)
        port = atoi(argv[2]);
    else
        port = DEFAULT_PORT;

    if(port <= 0 || port > 65535){
        fprintf(stderr, "Use: %s [bind_ip] [port]\n", argv[0]);
        return EXIT_FAILURE;
    }

    if(setup_signal() < 0)
        return EXIT_FAILURE;

    int listen_sd = socket(AF_INET, SOCK_STREAM, 0);
    if(listen_sd < 0){
        perror("socket");
        return EXIT_FAILURE;
    }

    int on = 1;
    setsockopt(listen_sd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));

    struct sockaddr_in srv;
    memset(&srv, 0, sizeof(srv));
    srv.sin_family = AF_INET;
    srv.sin_port = htons((uint16_t)port);

    if (inet_pton(AF_INET, bind_ip, &srv.sin_addr) <= 0){
        fprintf(stderr, "Invalid IP adress: %s\n", bind_ip);
        close(listen_sd);
        return EXIT_FAILURE;
    }

    if (bind(listen_sd, (struct sockaddr *)&srv, sizeof(srv)) < 0) {
        perror("bind");
        close(listen_sd);
        return EXIT_FAILURE;
    }

    if (listen(listen_sd, SOMAXCONN) < 0) {
        perror("listen");
        close(listen_sd);
        return EXIT_FAILURE;
    }

    if (set_nonblocking(listen_sd) < 0) {
        close(listen_sd);
        return EXIT_FAILURE;
    }

    int epfd = epoll_create1(0);
    if(epfd < 0){
        perror("epoll_create1");
        close(listen_sd);
        return EXIT_FAILURE;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.ptr = NULL;

    if(epoll_ctl(epfd, EPOLL_CTL_ADD, listen_sd, &ev) < 0){
        perror("epoll_ctl listen_sd");
        close(listen_sd);
        close(epfd);
        return EXIT_FAILURE;
    }

    printf("Server started on %s:%u. CTRL+C to stop it.\n",bind_ip, port);

    struct epoll_event events[MAX_EVENTS];

    load_info_file(INFO_FILE);
    time_t last_info_send = time(NULL);


    while(running){
        if(reload_info ){
            reload_info = 0;
            load_info_file(INFO_FILE);
            printf("Reloaded %s\n", INFO_FILE);
        }

        int nfds = epoll_wait(epfd, events, MAX_EVENTS, 1000);
        if(nfds < 0){
            if(errno == EINTR)
                continue;
            perror("epoll_wait");
            break;
        }

        for(int i = 0; i < nfds; ++i){
            if(events[i].data.ptr == NULL){
                accept_new_client(epfd, listen_sd);
                continue;
            }

            Client* c = (Client*)events[i].data.ptr;
            if(c->dead)
                continue;

            if(events[i].events & EPOLLERR){
                mark_client_dead(epfd, c);
                continue;
            }

            if(events[i].events & EPOLLIN){ 
                if(handle_client_read(epfd, c)){
                    mark_client_dead(epfd, c);
                    continue;
                }
            }

            if(!c->dead && (events[i].events & EPOLLOUT)){
                if(flush_send(epfd, c) < 0){
                    mark_client_dead(epfd, c);
                    continue;
                }
                if(c->closing && c->send_len == 0){
                    mark_client_dead(epfd, c);
                    continue;
                }
            }

            if(!c->dead && (events[i].events & EPOLLHUP)){
                mark_client_dead(epfd, c);
                continue;
            }
        }

        time_t now = time(NULL);
        if(now - last_info_send >= INFO_INTERVAL_SEC){
            broadcast_info_to_subs(epfd);
            last_info_send = now;
        }

        cleanup_dead_clients();
    }

    for(Client *curr = clients_head; curr != NULL; curr = curr->next){
        mark_client_dead(epfd, curr);
    }
    cleanup_dead_clients();
    
    close(listen_sd);
    close(epfd);
    printf("Server is closed\n");
    return 0;
}