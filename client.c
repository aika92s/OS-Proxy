#define _POSIX_C_SOURCE 200809L

#include "proxy.h"

#include <ctype.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>

static bool parse_http_url(const char *url, char *host, unsigned *port, char *path) {
    if (strncmp(url, "http://", 7) != 0 || strchr(url, '#') != NULL)
        return false;

    const char *authority = url + 7;
    const char *target = authority + strcspn(authority, "/?");
    const char *colon = memchr(authority, ':', (size_t)(target - authority));
    const char *host_end = colon != NULL ? colon : target;
    size_t host_len = (size_t)(host_end - authority);
    if (host_len == 0 || host_len >= HOST_BUFFER_SIZE)
        return false;

    for (size_t i = 0; i < host_len; i++) {
        unsigned char c = (unsigned char)authority[i];
        if (!isalnum(c) && c != '.' && c != '-')
            return false;
        host[i] = (char)tolower(c);
    }
    host[host_len] = '\0';

    *port = HTTP_PORT;
    if (colon != NULL) {
        const char *digits = colon + 1;
        size_t len = (size_t)(target - digits);
        if (len == 0 || len > 5 || strspn(digits, "0123456789") != len)
            return false;
        unsigned value = (unsigned)strtoul(digits, NULL, 10);
        if (value == 0 || value > 65535)
            return false;
        *port = value;
    }

    int len = snprintf(path, PATH_BUFFER_SIZE, "%s%s",
                       *target == '/' ? "" : "/", target);
    return len >= 0 && (size_t)len < PATH_BUFFER_SIZE;
}

static void forward_request(int client_fd, char *request)
{
    char *line_end = strstr(request, "\r\n");
    *line_end = '\0';
    for (const unsigned char *p = (const unsigned char *)request; *p; p++) {
        if (*p < ' ' || *p > '~') {
            send_http_error(client_fd, "400 Bad Request");
            return;
        }
    }

    char *url = strchr(request, ' ');
    char *version = url != NULL ? strchr(url + 1, ' ') : NULL;
    if (version == NULL || (strcmp(version + 1, "HTTP/1.0") != 0 &&
                            strcmp(version + 1, "HTTP/1.1") != 0)) {
        send_http_error(client_fd, "400 Bad Request");
        return;
    }
    *url++ = '\0';
    *version = '\0';

    if (strcmp(request, "GET") != 0) {
        send_http_error(client_fd, "501 Not Implemented");
        return;
    }

    char host[HOST_BUFFER_SIZE];
    char path[PATH_BUFFER_SIZE];
    unsigned port;
    if (!parse_http_url(url, host, &port, path)) {
        send_http_error(client_fd, "400 Bad Request");
        return;
    }

    bool created = false;
    struct cache_entry *entry = get_cache_entry(host, port, path, &created);

    if (entry == NULL) {
        printf("err: cache allocation\n");
        send_http_error(client_fd, "503 Service Unavailable");
        return;
    }

    fprintf(stderr, "[CACHE %s] GET http://%s:%u%.*s\n",
            created ? "MISS" : "HIT", host, port, (int)strcspn(path, "?"), path);

    if (created) {
        start_download(entry);  //запускает отдельный поток через pthread_create
    }

    send_cached_response(client_fd, entry);
    release_cache_entry(entry);
}

void *serve_client(void *arg)
{
    const int client_fd = (int)(intptr_t)arg;
    char request[REQUEST_BUFFER_SIZE];
    size_t used = 0;
    bool headers_complete = false;

    while (!headers_complete && used < sizeof(request) - 1) {
        ssize_t received = recv(client_fd, request + used,sizeof(request) - used - 1, 0);

        if (received < 0) {
            if (errno == EINTR) continue;
            printf("err: recv\n");
            break;
        }

        if (received == 0) break;

        used += (size_t)received;
        request[used] = '\0';
        headers_complete = strstr(request, "\r\n\r\n") != NULL;
    }

    if (headers_complete) {
        forward_request(client_fd, request);
    }

    close(client_fd);
    worker_done();
    return NULL;
}
