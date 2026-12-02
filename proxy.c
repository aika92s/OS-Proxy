#include <arpa/inet.h>
#include <errno.h>
#include <pthread.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define PORT 8080
#define BACKLOG 10
#define REQUEST_BUFFER_SIZE 4096
#define IP_BUFFER_SIZE 16
#define PATH_BUFFER_SIZE 1024

static int send_all(int fd, const char *data, size_t size)
{
    while (size > 0) {
        ssize_t n = send(fd, data, size, MSG_NOSIGNAL);
        if (n <= 0)
            return -1;
        data += n;
        size -= (size_t)n;
    }
    return 0;
}

static void forward_request(int client, const char *request)
{
    char ip[IP_BUFFER_SIZE];
    char path[PATH_BUFFER_SIZE];
    unsigned port;

    if (sscanf(request, "GET http://%15[0-9.]:%5u%1023s",
               ip, &port, path) != 3 ||
        port == 0 || port > 65535 || path[0] != '/')
        return;

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1)
        return;

    char buf[REQUEST_BUFFER_SIZE];
    int len = snprintf(buf, sizeof buf,
                       "GET %s HTTP/1.0\r\n"
                       "Host: %s:%u\r\n"
                       "Connection: close\r\n\r\n",
                       path, ip, port);
    if (len < 0 || (size_t)len >= sizeof buf) return;

    int server = socket(AF_INET, SOCK_STREAM, 0);
    if (server < 0) {
        printf("err: server socket\n");
        return;
    }

    if (connect(server, (struct sockaddr *)&addr, sizeof addr) < 0) {
        printf("err: connect\n");
        close(server);
        return;
    }

    if (send_all(server, buf, (size_t)len) == 0) {
        while (true) {
            ssize_t n = recv(server, buf, sizeof buf, 0);

            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) break;
            if (send_all(client, buf, (size_t)n) < 0) break;
        }
    }
    close(server);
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
