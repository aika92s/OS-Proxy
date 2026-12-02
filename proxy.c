#include <pthread.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define PORT 8080
#define BACKLOG 10
#define REQUEST_BUFFER_SIZE 4096

static void *serve_client(void* arg) {
    const int client_fd = (int)(intptr_t) arg;

    char request[REQUEST_BUFFER_SIZE];

    ssize_t received = recv(client_fd, request, sizeof(request), 0);

    if (received > 0) {
        printf("received %zd bytes\n", received);
        write(STDOUT_FILENO, request, (size_t)received);
    } else {
        printf("err: recv\n");
        close(client_fd);
        return NULL;
    }

    //пример заголовка шаблон (возможно еще нужно время, имя сервера не обязательно)
    const char response[] =
    "HTTP/1.0 200 OK\r\n"
    "Content-Type: text/plain\r\n"
    "Content-Length: 6\r\n"
    "Connection: close\r\n"
    "\r\n"
    "hello\n";

    if (send(client_fd, response, sizeof(response) - 1, MSG_NOSIGNAL) < 0) {
        printf("err: send\n");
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