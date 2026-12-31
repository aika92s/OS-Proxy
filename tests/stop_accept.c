//файл, чтобы проверить, когда завершается прокси (в proxy.c бесконечный цикл), поэтому завершаем по сигналу
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stddef.h>
#include <sys/socket.h>

static volatile sig_atomic_t stop_requested = 0;

//по сигналу устанавливаем флаг завершения
static void stop_accept(int signal_number) {
    if (signal_number == SIGUSR1) {
        stop_requested = 1;
    }
}

int __real_accept(int fd, struct sockaddr *addr, socklen_t *len);

int __wrap_accept(int fd, struct sockaddr *addr, socklen_t *len) {
    struct sigaction action = {0};
    action.sa_handler = stop_accept;
    sigemptyset(&action.sa_mask);

    if (sigaction(SIGUSR1, &action, NULL) < 0) {
        return -1;
    }

    //каждые 100 мс проверяем, нужно ли завершить прокси
    struct pollfd pending = {.fd = fd, .events = POLLIN};

    while (!stop_requested) {
        int result = poll(&pending, 1, 100);

        if (result > 0) {
            return __real_accept(fd, addr, len);
        }

        if (result < 0 && errno != EINTR) {
            return -1;
        }
    }

    //main выходит из цикла accept и освобождает ресурсы
    errno = EBADF;
    return -1;
}
