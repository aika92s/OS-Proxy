CPPFLAGS += -D_POSIX_C_SOURCE=200809L
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic

SOURCES = proxy.c client.c cache.c network.c

proxy: $(SOURCES) proxy.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(LDFLAGS) -pthread $(SOURCES) $(LDLIBS) -o $@
