#define _POSIX_C_SOURCE 200809L

#include "proxy.h"

#include <errno.h>
#include <netdb.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/time.h>

#define IO_TIMEOUT_SECONDS 15
#define CONNECT_TIMEOUT_SECONDS 5
// 51 байт шаблона + 23 байта для статуса (максимального) + \0
#define ERROR_RESPONSE_BUFFER_SIZE 128

int send_all(int fd, const char *data, size_t size) {
    while (size > 0) {
        ssize_t n = send(fd, data, size, MSG_NOSIGNAL); //SIGPIPE
        if (n < 0 && errno == EINTR) //прерван сигналом
            continue;
        if (n <= 0)
            return -1;
        data += n;
        size -= (size_t)n;
    }
    return 0;
}

bool set_socket_timeouts(int fd) {
    const struct timeval timeout = {.tv_sec = IO_TIMEOUT_SECONDS};
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) < 0) {
        printf("err: SO_RCVTIMEO\n");
        return false;
    }
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0) {
        printf("err: SO_SNDTIMEO\n");
        return false;
    }
    return true;
}

int send_http_error(int fd, const char *status) {
    char response[ERROR_RESPONSE_BUFFER_SIZE];
    int len = snprintf(response, sizeof(response),
                       "HTTP/1.0 %s\r\nContent-Length: 0\r\n"
                       "Connection: close\r\n\r\n", status);
    if (len < 0 || (size_t)len >= sizeof(response))
        return -1;
    return send_all(fd, response, (size_t)len);
}

static int download_start_failed(struct cache_entry *entry) {
    printf("err: start download\n");
    set_cache_state(entry, FAILED);
    return -1;
}

static bool connect_with_timeout(int fd, const struct addrinfo *addr) {
    const struct timeval timeout = {.tv_sec = CONNECT_TIMEOUT_SECONDS};
    if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) < 0) {
        printf("err: SO_SNDTIMEO\n");
        return false;
    }
    return connect(fd, addr->ai_addr, addr->ai_addrlen) == 0;
}

static int connect_to_server(const char *host, unsigned port) {
    struct addrinfo hints = {0};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;

    char service[6];
    snprintf(service, sizeof(service), "%u", port);
    struct addrinfo *addresses;
    int error = getaddrinfo(host, service, &hints, &addresses);
    if (error != 0) {
        fprintf(stderr, "err: getaddrinfo %s: %s\n", host, gai_strerror(error));
        return -1;
    }

    int server = -1;
    for (struct addrinfo *addr = addresses; addr != NULL; addr = addr->ai_next) {
        server = socket(addr->ai_family, addr->ai_socktype, addr->ai_protocol);
        if (server < 0)
            continue;
        if (connect_with_timeout(server, addr) && set_socket_timeouts(server))
            break;
        close(server);
        server = -1;
    }

    freeaddrinfo(addresses);
    if (server < 0)
        fprintf(stderr, "err: connect to %s:%u\n", host, port);
    return server;
}

static void load_response(struct cache_entry *entry) {
    char request[REQUEST_BUFFER_SIZE];
    int len = snprintf(request, sizeof(request),
                       "GET %s HTTP/1.0\r\n"
                       "Host: %s:%u\r\n"
                       "Connection: close\r\n"
                       "\r\n", entry->path, entry->host, entry->port);

    if (len < 0 || (size_t)len >= sizeof(request)) {
        fprintf(stderr, "err: cannot format origin request\n");
        set_cache_state(entry, FAILED);
        return;
    }

    int server_fd = connect_to_server(entry->host, entry->port);
    if (server_fd < 0) {
        set_cache_state(entry, FAILED);
        return;
    }

    if (send_all(server_fd, request, (size_t)len) < 0) {
        fprintf(stderr, "err: send to %s:%u\n", entry->host, entry->port);
        set_cache_state(entry, FAILED);
        close(server_fd);
        return;
    }

    ssize_t received;
    bool got_data = false;

    char buf[REQUEST_BUFFER_SIZE];
    while (true) {
        received = recv(server_fd, buf, sizeof(buf), 0);
        if (received < 0 && errno == EINTR) {
            continue;
        }

        if (received < 0) {
            fprintf(stderr, "err: recv from %s:%u: %s\n",
                    entry->host, entry->port, strerror(errno));
            break;
        }
        if (received == 0)
            break;

        if (!append_cache_data(entry, buf, (size_t)received))
            break;
        got_data = true;
    }

    enum cache_state result = FAILED;
    if (received == 0 && got_data) {
        result = READY;
    }
    close(server_fd);
    set_cache_state(entry, result);
}

static void *download_response(void *arg) {
    struct cache_entry *entry = arg;
    load_response(entry);
    release_cache_entry(entry);
    worker_done();
    return NULL;
}

int start_download(struct cache_entry *entry) {
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0)
        return download_start_failed(entry);

    if (pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED) != 0) {
        pthread_attr_destroy(&attr);
        return download_start_failed(entry);
    }

    retain_cache_entry(entry);

    pthread_t thread;
    if (start_worker(&thread, &attr, download_response, entry) != 0) {
        pthread_attr_destroy(&attr);
        release_cache_entry(entry);
        return download_start_failed(entry);
    }

    pthread_attr_destroy(&attr);
    return 0;
}
