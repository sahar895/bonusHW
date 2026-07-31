CC = gcc
CFLAGS = -Wall -Wextra -Wpedantic -std=c11 -pthread
TARGET = bonus_hw
SOURCE = bonus_hw.c

all: $(TARGET)

$(TARGET): $(SOURCE)
	$(CC) $(CFLAGS) -o $(TARGET) $(SOURCE)

run: $(TARGET)
	./$(TARGET) > output.txt

clean:
	rm -f $(TARGET) *.o output.txt
