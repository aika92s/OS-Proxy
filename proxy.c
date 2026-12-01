#include <stdio.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define PORT 80
#define BACKLOG 10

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

    int client_fd = accept(server_fd, NULL, NULL);
    if (client_fd < 0) {
        printf("err: client\n");
        close(server_fd);
        return 1;
    }

    close(client_fd);
    close(server_fd);
    return 0;
}