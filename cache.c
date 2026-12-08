#define _POSIX_C_SOURCE 200809L

#include "proxy.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static struct cache_entry *cache_head = NULL;
static pthread_mutex_t cache_mutex = PTHREAD_MUTEX_INITIALIZER;

static void free_cache_entry(struct cache_entry *entry) {
    pthread_cond_destroy(&entry->updated);
    pthread_mutex_destroy(&entry->mutex);
    free(entry->data);
    free(entry);
}

void free_cache() {
    while (cache_head != NULL) {
        struct cache_entry *entry = cache_head;
        cache_head = entry->next;

        free_cache_entry(entry);
    }
    pthread_mutex_destroy(&cache_mutex);
}

void retain_cache_entry(struct cache_entry *entry) {
    pthread_mutex_lock(&cache_mutex);
    entry->refs++;
    pthread_mutex_unlock(&cache_mutex);
}

int send_cached_response(int client_fd, struct cache_entry *entry) {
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

void release_cache_entry(struct cache_entry *entry) {
    pthread_mutex_lock(&cache_mutex);
    release_cache_entry_locked(entry);
    pthread_mutex_unlock(&cache_mutex);
}

struct cache_entry *get_cache_entry(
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

void set_cache_state(struct cache_entry *entry, enum cache_state state) {
    pthread_mutex_lock(&entry->mutex);
    entry->state = state;
    size_t size = entry->size;
    pthread_cond_broadcast(&entry->updated);
    pthread_mutex_unlock(&entry->mutex);

    fprintf(stderr, "[DOWNLOAD %s] http://%s:%u%.*s (%zu bytes)\n",
            state == READY ? "READY" : "FAILED", entry->host, entry->port,
            (int)strcspn(entry->path, "?"), entry->path, size);
}

bool append_cache_data(struct cache_entry *entry, const char *buf, size_t count) {
    pthread_mutex_lock(&entry->mutex);

    if (count > SIZE_MAX - entry->size) {
        pthread_mutex_unlock(&entry->mutex);
        return false;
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
            return false;
        }
        entry->data = data;
        entry->capacity = capacity;
    }

    memcpy(entry->data + entry->size, buf, count);
    entry->size = needed;

    pthread_cond_broadcast(&entry->updated);
    pthread_mutex_unlock(&entry->mutex);
    return true;
}
