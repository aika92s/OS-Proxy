#include "../proxy.h"

#include <arpa/inet.h>
#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define BODY_SIZE (512 * 1024)
#define RESPONSE_CAPACITY (BODY_SIZE + 4096)

static unsigned origin_port;
static int origin_fd;
static pid_t proxy_pid;
static atomic_int stream_requests;
static atomic_int reset_requests;
static atomic_bool server_running = true;
static int failures;
static unsigned char body[BODY_SIZE];

struct response {
    unsigned char *data;
    size_t size;
    bool eof;
};

static void check(const char *name, bool passed) {
    printf("[%s] %s\n", passed ? "PASS" : "FAIL", name);
    fflush(stdout);

    if (!passed) {
        failures++;
    }
}

//создаем слушающий сокет тестового http-сервера
static int listen_local(unsigned port, unsigned *bound_port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0) {
        return -1;
    }

    int reuse = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    socklen_t len = sizeof(addr);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 ||
        listen(fd, 64) < 0 ||
        getsockname(fd, (struct sockaddr *)&addr, &len) < 0) {
        close(fd);
        return -1;
    }

    //сохраняем выбранный порт для запросов через прокси
    *bound_port = ntohs(addr.sin_port);
    return fd;
}

static int connect_proxy(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0) {
        return -1;
    }

    struct timeval timeout = {30, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(HTTP_PORT);

    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }

    return fd;
}

static bool write_all(int fd, const void *data, size_t size) {
    const unsigned char *p = data;

    while (size > 0) {
        ssize_t n = send(fd, p, size, MSG_NOSIGNAL);

        if (n < 0 && errno == EINTR) {
            continue;
        }

        if (n <= 0) {
            return false;
        }

        p += n;
        size -= (size_t)n;
    }

    return true;
}

static int request(unsigned port, const char *path) {
    int fd = connect_proxy();

    if (fd < 0) {
        return -1;
    }

    char buf[512];
    int n = snprintf(buf, sizeof(buf), "GET http://127.0.0.1:%u%s HTTP/1.0\r\n\r\n", port, path);

    if (n < 0 || (size_t)n >= sizeof(buf) || !write_all(fd, buf, (size_t)n)) {
        close(fd);
        return -1;
    }

    return fd;
}

static struct response read_response(int fd) {
    struct response response = {0};

    if (fd < 0) {
        return response;
    }

    response.data = malloc(RESPONSE_CAPACITY);

    if (response.data == NULL) {
        close(fd);
        return response;
    }

    while (response.size < RESPONSE_CAPACITY) {
        ssize_t n = recv(fd, response.data + response.size,
                         RESPONSE_CAPACITY - response.size, 0);
        if (n < 0 && errno == EINTR) {
            continue;
        }

        if (n <= 0) {
            response.eof = n == 0;
            break;
        }

        response.size += (size_t)n;
    }

    close(fd);
    return response;
}

static bool status_is(const struct response *r, const char *status) {
    size_t n = strlen(status);
    return r->eof && r->size >= n && memcmp(r->data, status, n) == 0;
}

static bool full_response(const struct response *r) {
    char header[128];
    int n = snprintf(header, sizeof(header), "HTTP/1.0 200 OK\r\nContent-Length: %d\r\n\r\n", BODY_SIZE);
    return r->eof && r->size == (size_t)n + BODY_SIZE &&
           memcmp(r->data, header, (size_t)n) == 0 &&
           memcmp(r->data + n, body, BODY_SIZE) == 0;
}

static bool send_body(int fd, unsigned delay_seconds) {
    char header[128];
    int n = snprintf(header, sizeof(header),
                     "HTTP/1.0 200 OK\r\nContent-Length: %d\r\n\r\n", BODY_SIZE);

    if (!write_all(fd, header, (size_t)n)) {
        return false;
    }

    size_t chunk = BODY_SIZE / 4;
    for (size_t offset = 0; offset < BODY_SIZE; offset += chunk) {
        if (offset != 0 && delay_seconds > 0) {
            sleep(delay_seconds);
        }

        if (!write_all(fd, body + offset, chunk)) {
            return false;
        }
    }

    return true;
}

static void serve_origin(int fd) {
    char req[4096] = {0};
    size_t used = 0;

    while (used < sizeof(req) - 1 && strstr(req, "\r\n\r\n") == NULL) {
        ssize_t n = recv(fd, req + used, sizeof(req) - used - 1, 0);

        if (n <= 0) {
            return;
        }

        used += (size_t)n;
        req[used] = '\0';
    }

    if (strncmp(req, "GET /client ", 12) == 0) {
        atomic_fetch_add(&stream_requests, 1);
        send_body(fd, 1);
    } else if (strncmp(req, "GET /reset ", 11) == 0 &&
               atomic_fetch_add(&reset_requests, 1) == 0) {
        //отправляем часть ответа и обрываем tcp-соединение
        const char partial[] = "HTTP/1.0 200 OK\r\nContent-Length: 10000\r\n\r\nabc";
        write_all(fd, partial, sizeof(partial) - 1);
        sleep(1);

        struct linger reset = {1, 0};
        setsockopt(fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
    } else if (strncmp(req, "GET /slow ", 10) == 0) {
        //четыре порции с паузами по 6 секунд, всего 18 секунд
        send_body(fd, 6);
    } else if (strncmp(req, "GET /stall ", 11) == 0) {
        //пауза больше таймаута прокси
        sleep(25);
    } else {
        send_body(fd, 0);
    }
}

static void *origin_server(void *arg) {
    int server_fd = *(int *)arg;

    while (atomic_load(&server_running)) {
        int fd = accept(server_fd, NULL, NULL);

        if (fd < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        serve_origin(fd);
        close(fd);
    }

    return NULL;
}

//тест 1: обрыв соединения с клиентом
static void test_client_disconnect() {
    //первый клиент отключается во время загрузки, второй получает весь файл
    int first = request(origin_port, "/client");
    if (first < 0) {
        check("client disconnect", false);
        return;
    }

    unsigned char prefix[128];
    ssize_t received = recv(first, prefix, sizeof(prefix), 0);
    int second = request(origin_port, "/client");

    struct linger reset = {1, 0};
    setsockopt(first, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
    close(first);

    struct response r = read_response(second);
    check("client disconnect: second client receives complete response",
          received > 0 && full_response(&r) && atomic_load(&stream_requests) == 1);
    free(r.data);
}

//тест 2: обрыв соединения с сервером
static void test_server_disconnect() {
    //сервер обрывает ответ, повторный запрос должен загрузить файл заново
    struct response first = read_response(request(origin_port, "/reset"));
    bool interrupted = first.eof &&
                       (status_is(&first, "HTTP/1.0 502 ") ||
                        (first.size > 0 && !full_response(&first)));
    free(first.data);

    struct response second = read_response(request(origin_port, "/reset"));
    check("server disconnect: retry receives complete response",
          interrupted && full_response(&second) && atomic_load(&reset_requests) == 2);
    free(second.data);
}

static double elapsed_seconds(struct timespec start, struct timespec end) {
    return (end.tv_sec - start.tv_sec) + (end.tv_nsec - start.tv_nsec) / 1000000000.0;
}

//тест 3: данные передаются дольше времени таймаута
static void test_slow_response() {
    //ответ идет дольше 15 секунд, но каждая пауза меньше таймаута
    struct timespec start, end;
    clock_gettime(CLOCK_MONOTONIC, &start);

    struct response r = read_response(request(origin_port, "/slow"));
    clock_gettime(CLOCK_MONOTONIC, &end);

    check("slow response: complete transfer takes more than 15 seconds",
          full_response(&r) && elapsed_seconds(start, end) >= 15);
    free(r.data);
}

//тест 4: превышение таймаута ожидания данных от сервера
static void test_server_timeout() {
    //сервер молчит больше 15 секунд, клиент должен получить 502
    struct timespec start, end;
    clock_gettime(CLOCK_MONOTONIC, &start);

    struct response r = read_response(request(origin_port, "/stall"));
    clock_gettime(CLOCK_MONOTONIC, &end);

    double elapsed = elapsed_seconds(start, end);
    check("server timeout: 502 after about 15 seconds",
          status_is(&r, "HTTP/1.0 502 ") && elapsed >= 14 && elapsed < 20);
    free(r.data);
}

static int run_tests() {
    //проверяем, что на порту прокси уже не работает другой сервер
    int existing = connect_proxy();
    if (existing >= 0) {
        close(existing);
        fprintf(stderr, "err: proxy port is already in use\n");
        return 1;
    }

    //заполняем тело ответа повторяющимися байтами для проверки целостности данных
    for (size_t i = 0; i < sizeof(body); i++) {
        body[i] = (unsigned char)(i % 251);
    }

    origin_fd = listen_local(0, &origin_port);
    if (origin_fd < 0) {
        return 1;
    }

    //запускаем прокси под valgrind, отчет выводится в терминал
    proxy_pid = fork();
    if (proxy_pid == 0) {
        close(origin_fd);
        execlp("valgrind", "valgrind", "--leak-check=full",
               "--show-leak-kinds=all", "--errors-for-leak-kinds=all",
               "--error-exitcode=99", "./tests/proxy_checked", (char *)NULL);
        perror("valgrind");
        _exit(127);
    }

    if (proxy_pid < 0) {
        close(origin_fd);
        return 1;
    }

    pthread_t origin;
    if (pthread_create(&origin, NULL, origin_server, &origin_fd) != 0) {
        kill(proxy_pid, SIGTERM);
        waitpid(proxy_pid, NULL, 0);
        close(origin_fd);
        return 1;
    }

    bool ready = false;
    for (int i = 0; i < 10; i++) {
        if (waitpid(proxy_pid, NULL, WNOHANG) == proxy_pid) {
            proxy_pid = 0;
            break;
        }

        int fd = connect_proxy();
        if (fd >= 0) {
            close(fd);
            ready = true;
            break;
        }
        sleep(1);
    }

    if (ready) {
        test_client_disconnect();
        test_server_disconnect();
        test_slow_response();
        test_server_timeout();
    } else {
        check("proxy startup", false);
    }

    atomic_store(&server_running, false);
    shutdown(origin_fd, SHUT_RDWR);
    pthread_join(origin, NULL);
    close(origin_fd);

    //разблокируем accept, прокси освобождает кэш и завершает работу
    if (proxy_pid > 0) {
        kill(proxy_pid, ready ? SIGUSR1 : SIGTERM);

        int status;
        bool exited = waitpid(proxy_pid, &status, 0) == proxy_pid;
        if (ready) {
            //проверяем код завершения valgrind, при ошибках памяти он вернет 99
            check("valgrind: no memory errors or leaks",
                  exited && WIFEXITED(status) && WEXITSTATUS(status) == 1);
        }
    }

    printf("\n%d failed tests\n", failures);
    return failures != 0;
}

int main() {
    return run_tests();
}
