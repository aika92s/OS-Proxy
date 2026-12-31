CPPFLAGS += -D_POSIX_C_SOURCE=200809L
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic

SOURCES = proxy.c client.c cache.c network.c

proxy: $(SOURCES) proxy.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -pthread $(SOURCES) $(LDLIBS) -o $@

tests/proxy_tests: tests/proxy_tests.c proxy.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -pthread tests/proxy_tests.c $(LDLIBS) -o $@

tests/proxy_checked: $(SOURCES) proxy.h tests/stop_accept.c
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -g -pthread $(SOURCES) tests/stop_accept.c -Wl,--wrap=accept $(LDLIBS) -o $@

test: tests/proxy_checked tests/proxy_tests
	./tests/proxy_tests
