#define _POSIX_C_SOURCE 200809L

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>

#define HTTP_PORT 80
#define PORT HTTP_PORT
#define IO_TIMEOUT_SECONDS 15
#define CONNECT_TIMEOUT_MS 5000
#define BACKLOG 10
#define REQUEST_BUFFER_SIZE 4096
#define HOST_BUFFER_SIZE 256
#define PATH_BUFFER_SIZE 1024
enum cache_state {
    LOADING,
    READY,
    FAILED
};

struct cache_entry {
    char host[HOST_BUFFER_SIZE];
    unsigned port;
    char path[PATH_BUFFER_SIZE];

    char *data;
    size_t size;
    size_t capacity;
    enum cache_state state;
    struct cache_entry *next;
    size_t refs;

    pthread_mutex_t mutex;
    pthread_cond_t updated;
};

static struct cache_entry *cache_head = NULL;
static pthread_mutex_t cache_mutex = PTHREAD_MUTEX_INITIALIZER;

static pthread_mutex_t workers_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t workers_done = PTHREAD_COND_INITIALIZER;
static size_t active_workers = 0;

static void worker_done(void) {
    pthread_mutex_lock(&workers_mutex);
    active_workers--;
    if (active_workers == 0)
        pthread_cond_signal(&workers_done);
    pthread_mutex_unlock(&workers_mutex);
}

static int start_worker(pthread_t *thread, const pthread_attr_t *attr,
                        void *(*run)(void *), void *arg) {
    pthread_mutex_lock(&workers_mutex);
    active_workers++;
    pthread_mutex_unlock(&workers_mutex);

    int error = pthread_create(thread, attr, run, arg);
    if (error != 0)
        worker_done();
    return error;
}

static void wait_for_workers(void) {
    pthread_mutex_lock(&workers_mutex);
    while (active_workers != 0) {
        pthread_cond_wait(&workers_done, &workers_mutex);
    }
    pthread_mutex_unlock(&workers_mutex);
}

static void free_cache_entry(struct cache_entry *entry) {
    pthread_cond_destroy(&entry->updated);
    pthread_mutex_destroy(&entry->mutex);
    free(entry->data);
    free(entry);
}

static void free_cache(void) {
    while (cache_head != NULL) {
        struct cache_entry *entry = cache_head;
        cache_head = entry->next;

        free_cache_entry(entry);
    }
}

static int send_all(int fd, const char *data, size_t size) {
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

static bool set_socket_timeouts(int fd) {
    const struct timeval timeout = {.tv_sec = IO_TIMEOUT_SECONDS};
    return setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0 &&
           setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) == 0;
}

static int send_http_error(int fd, const char *status) {
    char response[128];
    int len = snprintf(response, sizeof(response),
                       "HTTP/1.0 %s\r\nContent-Length: 0\r\n"
                       "Connection: close\r\n\r\n", status);
    if (len < 0 || (size_t)len >= sizeof(response))
        return -1;
    return send_all(fd, response, (size_t)len);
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

            return send_http_error(client_fd, "502 Bad Gateway");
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

static void release_cache_entry_locked(struct cache_entry *entry) {
    if (--entry->refs == 0)
        free_cache_entry(entry);
}

static void release_cache_entry(struct cache_entry *entry) {
    pthread_mutex_lock(&cache_mutex);
    release_cache_entry_locked(entry);
    pthread_mutex_unlock(&cache_mutex);
}

static struct cache_entry *get_cache_entry(
    const char *host, unsigned port, const char *path, bool *created) {
    *created = false;
    pthread_mutex_lock(&cache_mutex);

    struct cache_entry *prev = NULL;
    struct cache_entry *current = cache_head;
    while (current != NULL) {
        if (current->port == port &&
            strcmp(current->host, host) == 0 &&
            strcmp(current->path, path) == 0) {
            break;
        }

        prev = current;
        current = current->next;
    }

    if (current != NULL) {
        pthread_mutex_lock(&current->mutex);
        bool failed = current->state == FAILED;
        pthread_mutex_unlock(&current->mutex);
        if (!failed) {
            current->refs++;
            pthread_mutex_unlock(&cache_mutex);
            return current;
        }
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

    strcpy(entry->host, host);
    strcpy(entry->path, path);
    entry->port = port;
    entry->state = LOADING;

    entry->refs = 2; //список и клиент
    if (current != NULL) {
        //старые клиенты сохраняют ссылку на старую запись
        entry->next = current->next;
        if (prev == NULL) {
            cache_head = entry;
        } else {
            prev->next = entry;
        }
        release_cache_entry_locked(current);
    } else {
        entry->next = cache_head;
        cache_head = entry;
    }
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


static bool connect_with_timeout(int fd, const struct addrinfo *addr) {
    int flags = fcntl(fd, F_GETFL);
    if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        return false;

    if (connect(fd, addr->ai_addr, addr->ai_addrlen) < 0) {
        if (errno != EINPROGRESS && errno != EINTR)
            return false;

        struct pollfd pending = {.fd = fd, .events = POLLOUT};
        if (poll(&pending, 1, CONNECT_TIMEOUT_MS) <= 0)
            return false;

        int error;
        socklen_t len = sizeof(error);
        if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &len) < 0 || error != 0)
            return false;
    }

    return fcntl(fd, F_SETFL, flags) == 0;
}

static int connect_to_server(const struct cache_entry *entry) {
    struct addrinfo hints = {0};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = AI_NUMERICSERV;

    char service[6];
    snprintf(service, sizeof(service), "%u", entry->port);
    struct addrinfo *addresses;
    int error = getaddrinfo(entry->host, service, &hints, &addresses);
    if (error != 0) {
        fprintf(stderr, "err: getaddrinfo: %s\n", gai_strerror(error));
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
        printf("err: connect\n");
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
        printf("err: download");
        set_cache_state(entry, FAILED);
        return;
    }

    int server_fd = connect_to_server(entry);
    if (server_fd < 0) {
        set_cache_state(entry, FAILED);
        return;
    }

    if (send_all(server_fd, request, (size_t)len) < 0) {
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

        if (received <= 0) {
            break;
        }

        size_t count = (size_t)received;
        pthread_mutex_lock(&entry->mutex);

        if (count > SIZE_MAX - entry->size) {
            pthread_mutex_unlock(&entry->mutex);
            break;
        }

        size_t needed = entry->size + count;
        if (needed > entry->capacity) {
            size_t capacity = entry->capacity;
            if (capacity <= SIZE_MAX / 2)
                capacity *= 2;
            if (capacity < needed)
                capacity = needed;

            char *data = realloc(entry->data, capacity);
            if (data == NULL) {
                pthread_mutex_unlock(&entry->mutex);
                break;
            }
            entry->data = data;
            entry->capacity = capacity;
        }

        memcpy(entry->data + entry->size, buf, count);
        entry->size = needed;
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
}

static void *download_response(void *arg) {
    struct cache_entry *entry = arg;
    load_response(entry);
    release_cache_entry(entry);
    worker_done();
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

    pthread_mutex_lock(&cache_mutex);
    entry->refs++;
    pthread_mutex_unlock(&cache_mutex);

    pthread_t thread;
    if (start_worker(&thread, &attr, download_response, entry) != 0) {
        pthread_attr_destroy(&attr);
        release_cache_entry(entry);
        return download_start_failed(entry);
    }

    pthread_attr_destroy(&attr);
    return 0;

}

static bool parse_http_url(const char *url, char *host, unsigned *port, char *path)
{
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

    if (created) {
        start_download(entry);  //запускает отдельный поток через pthread_create
    }

    send_cached_response(client_fd, entry);
    release_cache_entry(entry);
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
    worker_done();
    return NULL;
}

int main(void) {
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        printf("err: server socket\n");
        return 1;
    }

    int reuse = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        printf("err: SO_REUSEADDR\n");
        close(server_fd);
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

    int result = 0;
    while (true) {
        int client_fd = accept(server_fd, NULL, NULL); //не нужны айпи и порт
        if (client_fd < 0) {
            if (errno == EINTR || errno == ECONNABORTED) //ожидание прервал сигнал | входящее соединение прервалось до того, как его приняли
                continue;
            if (errno == EMFILE || errno == ENFILE || //закончились fd
                errno == ENOBUFS || errno == ENOMEM) { //нет сетевых буфферов | памяти
                const struct timespec delay = {.tv_nsec = 100000000};
                nanosleep(&delay, NULL);
                continue;
            }
            printf("err: client\n");
            result = 1;
            break;
        }

        if (!set_socket_timeouts(client_fd)) {
            close(client_fd);
            continue;
        }

        pthread_t thread;
        if (start_worker(&thread, &attr, serve_client, (void *)(intptr_t)client_fd) != 0) {
            printf("err: pthread_create");
            close(client_fd);
        }
    }

    close(server_fd);
    pthread_attr_destroy(&attr);
    wait_for_workers();
    free_cache();
    pthread_cond_destroy(&workers_done);
    pthread_mutex_destroy(&workers_mutex);
    pthread_mutex_destroy(&cache_mutex);
    return result;
}
