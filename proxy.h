#ifndef PROXY_H
#define PROXY_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>

#define HTTP_PORT 80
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

int start_worker(pthread_t *thread, const pthread_attr_t *attr,
                 void *(*run)(void *), void *arg);
void worker_done();
void *serve_client(void *arg);

struct cache_entry *get_cache_entry(const char *host, unsigned port,
                                    const char *path, bool *created);
void retain_cache_entry(struct cache_entry *entry);
void release_cache_entry(struct cache_entry *entry);
void set_cache_state(struct cache_entry *entry, enum cache_state state);
bool append_cache_data(struct cache_entry *entry, const char *buf, size_t count);
int send_cached_response(int client_fd, struct cache_entry *entry);
void free_cache();

int start_download(struct cache_entry *entry);
bool set_socket_timeouts(int fd);
int send_all(int fd, const char *data, size_t size);
int send_http_error(int fd, const char *status);

#endif
