#define _POSIX_C_SOURCE 200809L

#include "proxy.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <time.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define PORT HTTP_PORT
#define BACKLOG 10

static pthread_mutex_t workers_mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t workers_done = PTHREAD_COND_INITIALIZER;
static size_t active_workers = 0;

void worker_done() {
    pthread_mutex_lock(&workers_mutex);
    active_workers--;
    if (active_workers == 0)
        pthread_cond_signal(&workers_done);
    pthread_mutex_unlock(&workers_mutex);
}

int start_worker(pthread_t *thread, const pthread_attr_t *attr, void *(*run)(void *), void *arg) {
    pthread_mutex_lock(&workers_mutex);
    active_workers++;
    pthread_mutex_unlock(&workers_mutex);

    int error = pthread_create(thread, attr, run, arg);
    if (error != 0)
        worker_done();
    return error;
}

static void wait_for_workers() {
    pthread_mutex_lock(&workers_mutex);
    while (active_workers != 0) {
        pthread_cond_wait(&workers_done, &workers_mutex);
    }
    pthread_mutex_unlock(&workers_mutex);
}

int main() {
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

    fprintf(stderr, "[PROXY] listening on port %d\n", PORT);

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
    return result;
}
