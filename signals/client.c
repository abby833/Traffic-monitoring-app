#include "../traffic-monitor/protocol.h"
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/poll.h>
#include <time.h>

#define MAX_STREET 64
#define DEFAULT_IP "127.0.0.1"
#define DEFAULT_PORT 2026
#define DEFAULT_INTERVAL 60

typedef struct {
    int sock_fd;
    char street[MAX_STREET];
    int speed;
    int actualizare_interval;
    time_t last_speed_sent;
    int waiting_quit;
    uint8_t recv_buf[MAX_FRAME];
    size_t recv_len;
} VehicleClient;

static volatile sig_atomic_t running = 1;

static void handle_signal(int sig){
    (void)sig;
    running = 0;
}

static int setup_signals(void){
    
    if(signal(SIGPIPE, SIG_IGN) == SIG_ERR){
        perror("signal SIGPIPE");
        return -1;
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;

    if(sigaction(SIGINT, &sa, NULL) < 0 || sigaction(SIGTERM, &sa, NULL) < 0){
        perror("sigaction");
        return -1;
    }
    return 0;
}

static int connect_to_server(const char* ip, int port){
    int sd = socket(AF_INET, SOCK_STREAM, 0);
    if(sd < 0){
        perror("socket");
        return -1;
    }

    struct sockaddr_in srv;
    memset(&srv, 0, sizeof(srv));
    srv.sin_family = AF_INET;
    srv.sin_port = htons((uint16_t)port);

    if(inet_pton(AF_INET, ip, &srv.sin_addr) <= 0){
        fprintf(stderr, "Invalid IP address: %s\n", ip);
        close(sd);
        return -1;
    }

    if(connect(sd, (struct sockaddr*)&srv, sizeof(srv)) < 0){
        perror("connect");
        close(sd);
        return -1;
    }

    return sd;
}

static void print_help(void){
    printf(
        "Available commands:\n"
        "speed STREET|SPEED e.g. speed Bld. Independentei|65\n"
        "incident STREET|DESCRIPTION e.g. incident Bld. Carol|A three-car accident\n"
        "sub CATEGORIES e.g. sub WEATHER,FUEL\n"
        "unsub CATEGORIES e.g unsub FUEL\n"
        "quit\n"
        "help\n"
    );
}

static void print_server_frame(const Frame* f){
    char* tag = "UNKNOWN";
    switch(f->type){
        case MSG_ACK: tag = "ACK"; break;
        case MSG_ALERT: tag = "ALERT"; break;
        case MSG_ERR: tag = "ERR"; break;
        case MSG_LIMIT: tag = "LIMIT"; break; 
        case MSG_INFO: tag = "INFO"; break;
        default: break;
    }
    printf("[Server %s] %s\n", tag, f->payload);
    fflush(stdout);
}

static int handle_server_read(VehicleClient *vc){
    if( sizeof(vc->recv_buf) <= vc->recv_len){
        fprintf(stderr, "Buffer full\n");
        return -1;
    }

    size_t space = sizeof(vc->recv_buf) - vc->recv_len;
    ssize_t n = read(vc->sock_fd, vc->recv_buf + vc->recv_len, space);
    if(n == 0){
        printf("Connection closed by the server\n");
        return -1;
    }
    if(n < 0){
        if(errno == EINTR)
            return 0;
        perror("read");
        return -1;
    }

    vc->recv_len += (size_t)n;

    Frame frame;
    int res;
    while((res = try_extract_frame(vc->recv_buf, &vc->recv_len, &frame)) == 1){
        print_server_frame(&frame);
        if(vc->waiting_quit && frame.type == MSG_ACK)
            return 1;
    }

    if(res < 0){
        printf("An invalid frame was send from the server\n");
        return -1;
    }
    return 0;
}

static void update_local_state(VehicleClient *vc, const char *arg){
    const char *sep = strchr(arg, '|');
    if(sep == NULL || sep == arg)
        return ;

    char *endptr = NULL;
    errno = 0;
    long speed_nr = strtol(sep + 1, &endptr, 10);

    if(errno == 0 && *endptr == '\0' && endptr != sep + 1 && speed_nr >= 0 && speed_nr <= 300){
        size_t slen = (size_t)(sep - arg);
        if(slen >= sizeof(vc->street))
            slen = sizeof(vc->street) - 1;
        memcpy(vc->street, arg, slen);
        vc->street[slen] = '\0';
        vc->speed = speed_nr;
        vc->last_speed_sent = time(NULL);
    }
}

static int handle_user_line(VehicleClient *vc, char *line){
    line[strcspn(line, "\n")] = '\0';
    if(line[0] == '\0')
        return 0;

    if(strcmp(line, "help") == 0){
        print_help();
        return 0;
    }

    if(strcmp(line, "quit") == 0){
        vc->waiting_quit = 1;
        if (sendframe(vc->sock_fd, MSG_QUIT, NULL) < 0)
            return -1;
        return 0;
    }

    char *arg = strchr(line, ' ');
    if(arg != NULL){
        *arg = '\0';
        arg ++;
        while(*arg == ' ')
            arg ++;
    }else
        arg = "";

    if(strcmp(line, "speed") == 0){
        update_local_state(vc, arg);
        if(sendframe(vc->sock_fd, MSG_SPEED, arg) < 0)
            return -1;
        return 0;
    }
    if(strcmp(line, "incident") == 0){
        if(sendframe(vc->sock_fd, MSG_INCIDENT, arg) < 0)
            return -1;
        return 0;
    }
    if(strcmp(line, "sub") == 0){
        if(sendframe(vc->sock_fd, MSG_SUB, arg) < 0)
            return -1;
        return 0;
    }
    if(strcmp(line, "unsub") == 0){
        if(sendframe(vc->sock_fd, MSG_UNSUB, arg) < 0)
            return -1;
        return 0;
    }

    printf("Unknown command. Enter 'help' for help\n");
    return 0;
}

static int send_auto_speed(VehicleClient *vc){
    char payload[MAX_STREET + 32];
    snprintf(payload, sizeof(payload), "%s|%d", vc->street, vc->speed);

    printf("%s update of speed was send!\n", payload);
    fflush(stdout);

    if(sendframe(vc->sock_fd, MSG_SPEED, payload) < 0)
        return -1;

    vc->last_speed_sent = time(NULL);
    return 0;
}

int main(int argc, char *argv[]){
    char *server_ip;
    if(argc >= 2)
        server_ip = argv[1];
    else
        server_ip = DEFAULT_IP;

    int port;
    if(argc >= 3)
        port = atoi(argv[2]);
    else 
        port = DEFAULT_PORT;
    
    int interval;
    if(argc >= 4)
        interval = atoi(argv[3]);
    else
        interval = DEFAULT_INTERVAL;

    if(port <= 0 || port > 65535 || interval <= 0){
        fprintf(stderr, "Use: %s [server_ip] [port] [interval]\n", argv[0]);
        return EXIT_FAILURE;
    }

    if(setup_signals() < 0)
        return EXIT_FAILURE;

    VehicleClient vc;
    memset(&vc, 0, sizeof(vc));
    vc.actualizare_interval = interval;
    vc.sock_fd = connect_to_server(server_ip, port);
    if(vc.sock_fd < 0)
        return EXIT_FAILURE;
    vc.last_speed_sent = time(NULL);

    struct pollfd fds[2];
    fds[0].fd = vc.sock_fd;
    fds[0].events = POLLIN;
    fds[1].fd = STDIN_FILENO;
    fds[1].events = POLLIN;

    while(running){
        int timeout_ms = 1000;
        if(!vc.waiting_quit && vc.street[0] != '\0'){
            time_t elapsed = time(NULL) - vc.last_speed_sent;
            if(elapsed >= vc.actualizare_interval)
                timeout_ms = 0;
            else
                timeout_ms = (int)(vc.actualizare_interval - elapsed) * 1000;
        }

        int ret = poll(fds, 2, timeout_ms);
        if(ret < 0){
            if(errno == EINTR)
                continue;
            perror("poll");
            break;
        }

        if(fds[0].revents & POLLIN){
            int st = handle_server_read(&vc);
            if(st != 0)
                break;
        }

        if(fds[0].revents & (POLLERR | POLLHUP | POLLNVAL)){
            printf("Connection was closed\n");
            break;
        }

        if(fds[1].fd != -1 && (fds[1].revents & (POLLIN | POLLHUP))){
            char line[MAX_PAYLOAD + 64];
            if(fgets(line, sizeof(line), stdin) == NULL){
                fds[1].fd = -1;
                if(!vc.waiting_quit){
                    vc.waiting_quit = 1;
                    if(sendframe(vc.sock_fd, MSG_QUIT, NULL) < 0){
                        break;
                    }
                }
            }
            else{
                    if(handle_user_line(&vc, line) < 0){
                        fprintf(stderr, "Failed to send command.\n");
                        break;
                    }
                }
        }

        if(!vc.waiting_quit && vc.street[0] != '\0' && ( (time(NULL) - vc.last_speed_sent) >= vc.actualizare_interval)){
            if(send_auto_speed(&vc) < 0)
                break;
        }
    }

    close(vc.sock_fd);
    return EXIT_SUCCESS;
}