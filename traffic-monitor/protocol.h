#ifndef PROTOCOL_H
#define PROTOCOL_H

#include <stdint.h>
#include <stddef.h>
#include <unistd.h>
#include <errno.h>
#include <string.h>
#include <arpa/inet.h>

#define HEADER_SIZE 5
#define MAX_PAYLOAD 1024
#define MAX_FRAME (HEADER_SIZE + MAX_PAYLOAD)


enum MsgType{
    MSG_SPEED = 0x01,
    MSG_INCIDENT = 0x02,
    MSG_SUB = 0x03,
    MSG_UNSUB = 0x04,
    MSG_QUIT = 0x05,

    MSG_ACK = 0x10,
    MSG_ERR = 0x11,
    MSG_LIMIT = 0x12,
    MSG_ALERT = 0x13,
    MSG_INFO = 0x14
};

typedef struct{
    uint8_t type;
    uint32_t length;
    char payload[MAX_PAYLOAD + 1];
}Frame;

ssize_t pack_frame(uint8_t *buf, size_t len, uint8_t type, const char *payload);
ssize_t write_all(int fd, const uint8_t *buf, size_t len);
int sendframe(int fd, uint8_t type, const char *payload);
int try_extract_frame(uint8_t *recv_buf, size_t *recv_len, Frame *out_frame);
#endif