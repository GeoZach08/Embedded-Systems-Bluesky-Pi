CC = arm-linux-gnueabihf-gcc
SYSROOT = $(HOME)/pi_sysroot
CFLAGS = -Wall -O2 -pthread --sysroot=$(SYSROOT)
LIBS = -lwebsockets -lcjson -lrt

TARGET = jetstream_rt
SRC = main.c

all: $(TARGET)

$(TARGET): $(SRC)
	$(CC) $(CFLAGS) -o $(TARGET) $(SRC) $(LIBS)

clean:
	rm -f $(TARGET)

