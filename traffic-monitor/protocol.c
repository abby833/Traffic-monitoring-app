#include "protocol.h"


ssize_t write_all(int fd, const uint8_t *buf, size_t len){
    size_t sent = 0;
    while(sent < len){
        ssize_t w = write(fd, buf + sent, len - sent);
        if(w < 0){
            if(errno == EINTR)
                continue;
            if(errno == EAGAIN || errno == EWOULDBLOCK)
                continue;
            return -1;
        }
        if(w == 0)
            return -1;
        sent += (size_t)w;
    }
    return (ssize_t)sent;
}

ssize_t pack_frame(uint8_t *buf, size_t len, uint8_t type, const char *payload){
    size_t len_payload = 0;
    if(payload != NULL)
        len_payload = strlen(payload);

    if(HEADER_SIZE + len_payload > len || len_payload > MAX_PAYLOAD)
        return -1;    

    uint32_t net_len = htonl((uint32_t)len_payload);

    memcpy(buf, &net_len, sizeof(uint32_t));
    buf[4] = type;

    if(len_payload > 0)
        memcpy(buf + HEADER_SIZE, payload, len_payload);

    return (ssize_t)(HEADER_SIZE + len_payload);
}

int sendframe(int fd, uint8_t type, const char *payload){
    uint8_t buff_local[MAX_FRAME];
  
    ssize_t n = pack_frame(buff_local, sizeof(buff_local), type, payload);
    if(n < 0)
        return -1;
        
    if( write_all(fd, buff_local, (size_t)n) == n)
        return 0;
    return -1;
}

int try_extract_frame(uint8_t *recv_buf, size_t *recv_len, Frame *out_frame){
    if(*recv_len < HEADER_SIZE)
        return 0;

    uint32_t net_len;
    memcpy(&net_len, recv_buf, sizeof(uint32_t));
    uint32_t payload_len = ntohl(net_len);

    if(payload_len > MAX_PAYLOAD)
        return -1;

    size_t total_frame = (size_t)payload_len + HEADER_SIZE;
    if(*recv_len < total_frame)
        return 0;

    out_frame->type = recv_buf[4];
    out_frame->length = payload_len;

    if(payload_len > 0)
        memcpy(out_frame->payload, recv_buf + HEADER_SIZE, payload_len);
    out_frame->payload[payload_len] = '\0';

    size_t remaining = *recv_len - total_frame;
    if(remaining > 0)
        memmove(recv_buf, recv_buf + total_frame, remaining);
    *recv_len = remaining;

    return 1;
}
