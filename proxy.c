#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define PORT 8080
#define BACKLOG 10
#define REQUEST_BUFFER_SIZE 4096
#define IP_BUFFER_SIZE 16
#define PATH_BUFFER_SIZE 1024

enum cache_state {
    LOADING,
    READY,
    FAILED
};

struct cache_entry {
    char ip[IP_BUFFER_SIZE];
    unsigned port;
    char path[PATH_BUFFER_SIZE];

    char *data;
    size_t size;
    enum cache_state state;
    struct cache_entry *next;

    pthread_mutex_t mutex;
    pthread_cond_t updated;
};

static struct cache_entry *cache_head = NULL;
static pthread_mutex_t cache_mutex = PTHREAD_MUTEX_INITIALIZER;

static int send_all(int fd, const char *data, size_t size) {
    while (size > 0) {
        ssize_t n = send(fd, data, size, MSG_NOSIGNAL);
        if (n <= 0)
            return -1;
        data += n;
        size -= (size_t)n;
    }
    return 0;
}

static int connect_to_server(const struct cache_entry *entry) {
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)entry->port);

    if (inet_pton(AF_INET, entry->ip, &addr.sin_addr) != 1)
        return -1;

    int server = socket(AF_INET, SOCK_STREAM, 0);
    if (server < 0) {
        printf("err: server socket\n");
        return -1;
    }

    if (connect(server, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        printf("err: connect\n");
        close(server);
        return -1;
    }

    return server;
}

static int send_cached_response(int client_fd, struct cache_entry *entry) {
    size_t sent = 0;
    char buf[REQUEST_BUFFER_SIZE];

    while (true) {
        pthread_mutex_lock(&entry->mutex);

        while (sent == entry->size && entry->state == LOADING) {
            pthread_cond_wait(&entry->updated, &entry->mutex);
        }

        if (entry->state == FAILED) {
            pthread_mutex_unlock(&entry->mutex);

            if (sent > 0)
                return -1;

            const char response[] =
                "HTTP/1.0 502 Bad Gateway\r\n"
                "Content-Length: 0\r\n"
                "Connection: close\r\n"
                "\r\n";

            return send_all(client_fd, response, sizeof(response) - 1);
        }

        if (entry->state == READY && sent == entry->size) {
            pthread_mutex_unlock(&entry->mutex);
            return 0;
        }

        size_t count = entry->size - sent;
        if (count > sizeof(buf))
            count = sizeof(buf);

        memcpy(buf, entry->data + sent, count);
        pthread_mutex_unlock(&entry->mutex);

        if (send_all(client_fd, buf, count) < 0)
            return -1;

        sent += count;
    }
}

struct cache_entry *get_cache_entry(const char *ip, unsigned port, const char *path, bool *created) {
    *created = false;
    //чтобы 2 потока одновременно не попытались добавить запись с одинаковым url
    pthread_mutex_lock(&cache_mutex);

    struct cache_entry *current = cache_head;
    while (current != NULL) {
        if (strcmp(current->ip, ip) == 0 &&
            strcmp(current->path, path) == 0 &&
            current->port == port) {
            pthread_mutex_unlock(&cache_mutex);
            return current;
        }
        current = current->next;
    }

    struct cache_entry *entry = calloc(1, sizeof(struct cache_entry));
    if (entry == NULL) {
        pthread_mutex_unlock(&cache_mutex);
        return NULL;
    }

    if (pthread_mutex_init(&entry->mutex, NULL) != 0) {
        printf("err: cache entry mutex init\n");
        free(entry);
        pthread_mutex_unlock(&cache_mutex);
        return NULL;
    }

    if (pthread_cond_init(&entry->updated, NULL) != 0) {
        printf("err: cache entry cond init\n");
        pthread_mutex_destroy(&entry->mutex);
        free(entry);
        pthread_mutex_unlock(&cache_mutex);
        return NULL;
    }

    strcpy(entry->ip, ip);
    strcpy(entry->path, path);
    entry->port = port;
    entry->state = LOADING;

    entry->next = cache_head;
    cache_head = entry;
    *created = true;

    pthread_mutex_unlock(&cache_mutex);
    return entry;
}

static void set_cache_state(struct cache_entry *entry, enum cache_state state) {
    pthread_mutex_lock(&entry->mutex);
    entry->state = state;
    pthread_cond_broadcast(&entry->updated);
    pthread_mutex_unlock(&entry->mutex);
}

static int download_start_failed(struct cache_entry *entry) {
    printf("err: start download\n");
    set_cache_state(entry, FAILED);
    return -1;
}

static void *download_response(void *arg) {
    struct cache_entry *entry = arg;

    char request[REQUEST_BUFFER_SIZE];
    int len = snprintf(request, sizeof(request),
                       "GET %s HTTP/1.0\r\n"
                       "Host: %s:%u\r\n"
                       "Connection: close\r\n"
                       "\r\n", entry->path, entry->ip, entry->port);

    if (len < 0 || (size_t)len >= sizeof(request)) {
        printf("err: download");
        set_cache_state(entry, FAILED);
        return NULL;
    }

    int server_fd = connect_to_server(entry);
    if (server_fd < 0) {
        set_cache_state(entry, FAILED);
        return NULL;
    }

    if (send_all(server_fd, request, (size_t)len) < 0) {
        set_cache_state(entry, FAILED);
        close(server_fd);
        return NULL;
    }

    ssize_t received;
    bool got_data = false;

    char buf[REQUEST_BUFFER_SIZE];
    while (true) {
        received = recv(server_fd, buf, sizeof(buf), 0);
        if (received < 0 && errno == EINTR) {
            continue;
        }

        if (received <= 0) {
            break;
        }

        size_t count = (size_t)received;
        pthread_mutex_lock(&entry->mutex);

        if (count > SIZE_MAX - entry->size) {
            pthread_mutex_unlock(&entry->mutex);
            break;
        }

        char *data = realloc(entry->data, entry->size + count);
        if (data == NULL) {
            pthread_mutex_unlock(&entry->mutex);
            break;
        }

        memcpy(data + entry->size, buf, count);
        entry->data = data;
        entry->size += count;
        got_data = true;

        pthread_cond_broadcast(&entry->updated);
        pthread_mutex_unlock(&entry->mutex);
    }

    enum cache_state result = FAILED;
    if (received == 0 && got_data) {
        result = READY;
    }
    close(server_fd);
    set_cache_state(entry, result);
    return NULL;
}

static int start_download(struct cache_entry* entry) {
    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0)
        return download_start_failed(entry);

    if (pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED) != 0) {
        pthread_attr_destroy(&attr);
        return download_start_failed(entry);
    }

    pthread_t thread;
    if (pthread_create(&thread, &attr, download_response, entry) != 0) {
        pthread_attr_destroy(&attr);
        return download_start_failed(entry);
    }

    pthread_attr_destroy(&attr);
    return 0;

}

static void forward_request(int client_fd, const char *request)
{
    char ip[IP_BUFFER_SIZE];
    char path[PATH_BUFFER_SIZE];
    unsigned port;

    if (sscanf(request, "GET http://%15[0-9.]:%5u%1023s", ip, &port, path) != 3 ||
        port == 0 || port > 65535 || path[0] != '/') return;

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) return;

    bool created = false;
    struct cache_entry *entry = get_cache_entry(ip, port, path, &created);

    if (entry == NULL) {
        printf("err: cache allocation\n");
        return;
    }

    if (created) {
        start_download(entry);  //запускает отдельный поток через pthread_create
    }

    send_cached_response(client_fd, entry);
}

static void *serve_client(void *arg)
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
    return NULL;
}

int main() {
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        printf("err: server socket\n");
        return 1;
    }
    struct sockaddr_in address = {0};
    address.sin_family = AF_INET;
    address.sin_port = htons(PORT);
    address.sin_addr.s_addr = INADDR_ANY; //любой сетевой интерфейс

    if (bind(server_fd, (struct sockaddr *) &address, sizeof(address)) < 0) {
        printf("err: bind\n");
        close(server_fd);
        return 1;
    }

    if (listen(server_fd, BACKLOG) < 0) {
        printf("err: listen\n");
        close(server_fd);
        return 1;
    }

    pthread_attr_t attr;
    if (pthread_attr_init(&attr) != 0) {
        printf("err: attr init");
        close(server_fd);
        return 1;
    }

    if (pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED)) {
        printf("err: attr set detach");
        pthread_attr_destroy(&attr);
        close(server_fd);
        return 1;
    }

    while (true) {
        int client_fd = accept(server_fd, NULL, NULL);
        if (client_fd < 0) {
            printf("err: client\n");
            break;
        }

        pthread_t thread;
        if (pthread_create(&thread, &attr, serve_client, (void *)(intptr_t)client_fd)) {
            printf("err: pthread_create");
            close(client_fd);
        }
    }

    pthread_attr_destroy(&attr);
    close(server_fd);
    return 0;
}
