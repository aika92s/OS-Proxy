#include "proxy.h"

#include <errno.h>
#include <netdb.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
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
        if (n < 0 && errno == EINTR) { //прерван сигналом
            continue;
        }
        if (n <= 0) {
            return -1;
        }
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
    if (len < 0 || (size_t)len >= sizeof(response)) {
        return -1;
    }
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
    hints.ai_family = AF_UNSPEC; //любой адрес (IPv4 или IPv6)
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
        if (server < 0) {
            continue;
        }
        if (connect_with_timeout(server, addr) && set_socket_timeouts(server)) {
            break;
        }
        close(server);
        server = -1;
    }

    freeaddrinfo(addresses);
    if (server < 0) {
        fprintf(stderr, "err: connect to %s:%u\n", host, port);
    }
    return server;
}

static int parse_response_status(const char *line, size_t length) {
    if (length < 12 ||
        (memcmp(line, "HTTP/1.0 ", 9) != 0 &&
         memcmp(line, "HTTP/1.1 ", 9) != 0)) { //сервер может отправить ответ http/1.1
        return -1;
    }

    int status = 0;
    for (size_t i = 9; i < 12; i++) {
        if (line[i] < '0' || line[i] > '9') {
            return -1;
        }
        status = status * 10 + line[i] - '0';
    }
    if (status < 200 || status > 599) {
        return -1;
    }
    return status;
}

//парсим длину в строчке Content-Length: (длина)\r\n
static bool parse_content_length(const char *value, const char *end, size_t *length) {
    while (value < end && (*value == ' ' || *value == '\t')) {
        value++;
    }

    if (value == end || *value < '0' || *value > '9') {
        return false;
    }

    size_t parsed = 0;

    while (value < end && *value >= '0' && *value <= '9') {
        size_t digit = (size_t)(*value - '0');

        if (parsed > (SIZE_MAX - digit) / 10) {
            return false;
        }

        parsed = parsed * 10 + digit;
        value++;
    }

    while (value < end && (*value == ' ' || *value == '\t')) {
        value++;
    }

    if (value != end) {
        return false;
    }

    *length = parsed;
    return true;
}

static bool response_is_complete(const char *data, size_t size) {
    if (size == 0) {
        return false;
    }

    //находим первую строчку, например HTTP/1.0 200 OK\r\n
    const char *end = data + size;
    const char *newline = memchr(data, '\n', size); //смотрим, что это конец строки
    if (newline == NULL || newline == data || newline[-1] != '\r') { //и что перед этим идет \r
        return false;
    }

    int status = parse_response_status(data, (size_t)(newline - 1 - data));
    if (status < 0) {
        return false;
    }

    bool has_content_length = false;
    size_t content_length = 0;
    const char *line = newline + 1;

    while (line < end) {
        newline = memchr(line, '\n', (size_t)(end - line));
        if (newline == NULL || newline == line || newline[-1] != '\r') {
            return false;
        }

        const char *line_end = newline - 1;
        size_t length = (size_t)(line_end - line);

        if (length == 0) {
            size_t body_size = (size_t)(end - (newline + 1));
            if (status == 204 || status == 304) {
                return body_size == 0;
            }
            return !has_content_length || body_size == content_length;
        }

        if (length >= 18 && strncasecmp(line, "Transfer-Encoding:", 18) == 0) {
            return false;
        }

        if (length >= 15 && strncasecmp(line, "Content-Length:", 15) == 0) {
            size_t parsed;
            if (!parse_content_length(line + 15, line_end, &parsed)) {
                return false;
        }
            if (has_content_length && parsed != content_length) {
                return false;
            }
            content_length = parsed;
            has_content_length = true;
        }

        line = newline + 1;
    }

    return false;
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
        if (received == 0) {
            break;
        }

        if (!append_cache_data(entry, buf, (size_t)received)) {
            break;
        }
    }

    enum cache_state result = FAILED;
    if (received == 0 && response_is_complete(entry->data, entry->size)) {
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
    if (pthread_attr_init(&attr) != 0) {
        return download_start_failed(entry);
    }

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
