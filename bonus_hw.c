/*
 * Name: Sahar Alqadri
 * BlazerId: B01830130
 * Project #: Bonus HW
 *
 * To compile:
 * gcc -Wall -pthread -o bonus_hw bonus_hw.c
 * make
 *
 * To run:
 * ./bonus_hw > output.txt
 * make run
 *
 * Description:
 * Parent process creates 10 producer threads.
 * Child process creates 20 consumer threads.
 * Producers write numbers to a shared pipe.
 * Consumers read numbers, calculate sums, and the average.
 * The final average is saved to output.txt.
 */
 

#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* Number of producer and consumer threads. */
#define PRODUCER_COUNT 10
#define NUMBERS_PER_PRODUCER 500
#define CONSUMER_COUNT 20
#define NUMBERS_PER_CONSUMER 250
#define RANDOM_MAX 1000

/* Information passed to each producer thread. */
typedef struct {
    int id;
    int pipe_fd;
} producer_arg_t;

/* Information passed to each consumer thread. */
typedef struct {
    int id;
    int pipe_fd;
    long long *sum_slot;
} consumer_arg_t;

/* Protect the shared pipe from simultaneous producer writes. */
static pthread_mutex_t pipe_write_mutex = PTHREAD_MUTEX_INITIALIZER;

/* Protect the shared pipe from simultaneous consumer reads. */
static pthread_mutex_t pipe_read_mutex = PTHREAD_MUTEX_INITIALIZER;

/* Prevent thread messages from being mixed together on the screen. */
static pthread_mutex_t print_mutex = PTHREAD_MUTEX_INITIALIZER;

/* Counts the producers that finished generating their numbers. */
static sem_t generation_done;

/* Holds producers until the parent allows them to write to the pipe. */
static sem_t start_writing;

/* Changed by the SIGUSR1 handler when the child may begin reading. */
static volatile sig_atomic_t child_may_start = 0;

/*
 * Signal handler for SIGUSR1.
 * It performs only a simple and signal-safe variable assignment.
 */
static void handle_sigusr1(int signo)
{
    (void)signo;
    child_may_start = 1;
}

/*
 * Write exactly count bytes to a file descriptor.
 * write() may write fewer bytes than requested or may be interrupted,
 * so this function repeats the operation until all bytes are written.
 */
static int write_full(int fd, const void *buffer, size_t count)
{
    const unsigned char *data = buffer;
    size_t total = 0;

    while (total < count) {
        ssize_t written = write(fd, data + total, count - total);

        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }

        total += (size_t)written;
    }

    return 0;
}

/*
 * Read exactly count bytes from a file descriptor.
 * Return 1 for success, 0 for end of file, and -1 for an error.
 */
static int read_full(int fd, void *buffer, size_t count)
{
    unsigned char *data = buffer;
    size_t total = 0;

    while (total < count) {
        ssize_t received = read(fd, data + total, count - total);

        if (received == 0) {
            return 0;
        }

        if (received < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }

        total += (size_t)received;
    }

    return 1;
}

/* Print producer progress while holding the print mutex. */
static void print_progress(int producer_id, int percent)
{
    pthread_mutex_lock(&print_mutex);
    fprintf(stderr, "Producer %d progress: %d%%\n", producer_id, percent);
    pthread_mutex_unlock(&print_mutex);
}

/*
 * Create 500 unique values for one producer.
 * The function shuffles the numbers 0 through 1000 with the
 * Fisher-Yates algorithm and copies the first 500 values.
 */
static void create_unique_numbers(
    int numbers[NUMBERS_PER_PRODUCER],
    unsigned int *seed)
{
    int pool[RANDOM_MAX + 1];

    /* Fill the pool with the values 0 through 1000. */
    for (int i = 0; i <= RANDOM_MAX; ++i) {
        pool[i] = i;
    }

    /* Shuffle the pool to produce a random order. */
    for (int i = RANDOM_MAX; i > 0; --i) {
        int j = (int)(rand_r(seed) % (unsigned int)(i + 1));
        int temp = pool[i];
        pool[i] = pool[j];
        pool[j] = temp;
    }

    /* Use the first 500 shuffled values. */
    for (int i = 0; i < NUMBERS_PER_PRODUCER; ++i) {
        numbers[i] = pool[i];
    }
}

/* Function executed by each producer thread. */
static void *producer_thread(void *argument)
{
    producer_arg_t *producer = argument;
    int numbers[NUMBERS_PER_PRODUCER];

    /* Create a different random seed for every producer. */
    unsigned int seed =
        (unsigned int)time(NULL) ^
        (unsigned int)getpid() ^
        (unsigned int)(producer->id * 2654435761U);

    /* Generate all 500 numbers before writing to the pipe. */
    create_unique_numbers(numbers, &seed);

    /* Inform the parent that this producer finished generation. */
    sem_post(&generation_done);

    /* Wait until the parent sends SIGUSR1 to the child. */
    sem_wait(&start_writing);

    for (int i = 0; i < NUMBERS_PER_PRODUCER; ++i) {
        /* Only one producer may write a complete integer at a time. */
        pthread_mutex_lock(&pipe_write_mutex);

        if (write_full(producer->pipe_fd,
                       &numbers[i],
                       sizeof(numbers[i])) != 0) {
            pthread_mutex_unlock(&pipe_write_mutex);
            perror("write");
            return (void *)(intptr_t)1;
        }

        pthread_mutex_unlock(&pipe_write_mutex);

        /* Print progress after every 100 writes: 20%, 40%, ..., 100%. */
        if ((i + 1) % 100 == 0) {
            print_progress(
                producer->id,
                ((i + 1) * 100) / NUMBERS_PER_PRODUCER);
        }
    }

    /* Print a completion message without mixing thread output. */
    pthread_mutex_lock(&print_mutex);
    fprintf(stderr,
            "Producer %d finished. Thread ID: %lu\n",
            producer->id,
            (unsigned long)pthread_self());
    pthread_mutex_unlock(&print_mutex);

    return NULL;
}

/* Function executed by each consumer thread. */
static void *consumer_thread(void *argument)
{
    consumer_arg_t *consumer = argument;
    long long sum = 0;

    /* Each consumer must read exactly 250 integers. */
    for (int i = 0; i < NUMBERS_PER_CONSUMER; ++i) {
        int value = 0;
        int result;

        /* Only one consumer may read a complete integer at a time. */
        pthread_mutex_lock(&pipe_read_mutex);
        result = read_full(consumer->pipe_fd, &value, sizeof(value));
        pthread_mutex_unlock(&pipe_read_mutex);

        if (result != 1) {
            pthread_mutex_lock(&print_mutex);
            fprintf(stderr,
                    "Consumer %d could not read all numbers.\n",
                    consumer->id);
            pthread_mutex_unlock(&print_mutex);
            return (void *)(intptr_t)1;
        }

        sum += value;
    }

    /* Save this consumer's sum in its own array position. */
    *consumer->sum_slot = sum;

    pthread_mutex_lock(&print_mutex);
    fprintf(stderr,
            "Consumer %d finished. Thread ID: %lu, Sum: %lld\n",
            consumer->id,
            (unsigned long)pthread_self(),
            sum);
    pthread_mutex_unlock(&print_mutex);

    return NULL;
}

/* Run all work performed by the child process. */
static int run_child(int read_fd)
{
    pthread_t consumers[CONSUMER_COUNT];
    consumer_arg_t args[CONSUMER_COUNT];
    long long sums[CONSUMER_COUNT] = {0};

    /*
     * Graduate requirement:
     * The child waits for SIGUSR1 before creating consumer threads.
     */
    while (!child_may_start) {
        pause();
    }

    fprintf(stderr, "Child received SIGUSR1. Starting consumers.\n");

    /* Create the 20 consumer threads. */
    for (int i = 0; i < CONSUMER_COUNT; ++i) {
        args[i].id = i + 1;
        args[i].pipe_fd = read_fd;
        args[i].sum_slot = &sums[i];

        int rc = pthread_create(
            &consumers[i],
            NULL,
            consumer_thread,
            &args[i]);

        if (rc != 0) {
            fprintf(stderr,
                    "pthread_create consumer: %s\n",
                    strerror(rc));
            return EXIT_FAILURE;
        }
    }

    /* Wait until every consumer thread finishes. */
    for (int i = 0; i < CONSUMER_COUNT; ++i) {
        void *thread_result = NULL;
        int rc = pthread_join(consumers[i], &thread_result);

        if (rc != 0 || (intptr_t)thread_result != 0) {
            return EXIT_FAILURE;
        }
    }

    /* Add the 20 sums and calculate their average. */
    long long total = 0;

    for (int i = 0; i < CONSUMER_COUNT; ++i) {
        total += sums[i];
    }

    /*
     * This is printed to standard output.
     * Use ./bonus_hw > output.txt to save it in a text file.
     */
    printf("Average of the 20 consumer sums: %.2f\n",
           (double)total / CONSUMER_COUNT);
    fflush(stdout);

    close(read_fd);
    return EXIT_SUCCESS;
}

int main(void)
{
    int pipe_fds[2];
    struct sigaction action;

    /* Install the SIGUSR1 handler before fork(). */
    memset(&action, 0, sizeof(action));
    action.sa_handler = handle_sigusr1;
    sigemptyset(&action.sa_mask);

    if (sigaction(SIGUSR1, &action, NULL) == -1) {
        perror("sigaction");
        return EXIT_FAILURE;
    }

    /* Initialize the two synchronization semaphores. */
    if (sem_init(&generation_done, 0, 0) == -1) {
        perror("sem_init");
        return EXIT_FAILURE;
    }

    if (sem_init(&start_writing, 0, 0) == -1) {
        perror("sem_init");
        return EXIT_FAILURE;
    }

    /* Create the pipe before fork() so both processes inherit it. */
    if (pipe(pipe_fds) == -1) {
        perror("pipe");
        return EXIT_FAILURE;
    }

    /* Create the child process. */
    pid_t child_pid = fork();

    if (child_pid < 0) {
        perror("fork");
        return EXIT_FAILURE;
    }

    if (child_pid == 0) {
        /* Child reads only, so it closes the pipe's write end. */
        close(pipe_fds[1]);
        _exit(run_child(pipe_fds[0]));
    }

    /* Parent writes only, so it closes the pipe's read end. */
    close(pipe_fds[0]);

    pthread_t producers[PRODUCER_COUNT];
    producer_arg_t args[PRODUCER_COUNT];

    /* Create the 10 producer threads. */
    for (int i = 0; i < PRODUCER_COUNT; ++i) {
        args[i].id = i + 1;
        args[i].pipe_fd = pipe_fds[1];

        int rc = pthread_create(
            &producers[i],
            NULL,
            producer_thread,
            &args[i]);

        if (rc != 0) {
            fprintf(stderr,
                    "pthread_create producer: %s\n",
                    strerror(rc));
            kill(child_pid, SIGTERM);
            return EXIT_FAILURE;
        }
    }

    /* Wait until all 10 producers finish generating their values. */
    for (int i = 0; i < PRODUCER_COUNT; ++i) {
        sem_wait(&generation_done);
    }

    /* Notify the child that generation is complete. */
    fprintf(stderr,
            "Parent: all numbers generated. Sending SIGUSR1.\n");

    if (kill(child_pid, SIGUSR1) == -1) {
        perror("kill");
        return EXIT_FAILURE;
    }

    /* Allow all producer threads to begin writing to the pipe. */
    for (int i = 0; i < PRODUCER_COUNT; ++i) {
        sem_post(&start_writing);
    }

    /* Wait for all producer threads and check their results. */
    int failed = 0;

    for (int i = 0; i < PRODUCER_COUNT; ++i) {
        void *thread_result = NULL;
        int rc = pthread_join(producers[i], &thread_result);

        if (rc != 0 || (intptr_t)thread_result != 0) {
            failed = 1;
        }
    }

    /* Closing the write end lets readers detect end-of-file if needed. */
    close(pipe_fds[1]);

    /* Parent waits for the child process to finish. */
    int child_status = 0;

    if (waitpid(child_pid, &child_status, 0) == -1) {
        perror("waitpid");
        failed = 1;
    }

    /* Release synchronization resources before exiting. */
    sem_destroy(&generation_done);
    sem_destroy(&start_writing);
    pthread_mutex_destroy(&pipe_write_mutex);
    pthread_mutex_destroy(&pipe_read_mutex);
    pthread_mutex_destroy(&print_mutex);

    /* Return failure if a thread or the child process failed. */
    if (failed ||
        !WIFEXITED(child_status) ||
        WEXITSTATUS(child_status) != EXIT_SUCCESS) {
        return EXIT_FAILURE;
    }

    fprintf(stderr, "Parent: child finished successfully.\n");
    return EXIT_SUCCESS;
}
