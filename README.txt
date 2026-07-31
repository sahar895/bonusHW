Bonus Homework
Name: Sahar Alqadri

Compile:
make

Run:
make run

The final average will be saved in output.txt.
Progress messages will appear on the screen.

Clean:
make clean

Program Summary:
- Parent creates 10 producer threads.
- Each producer generates 500 unique numbers in its own set.
- Parent sends SIGUSR1 after generation is complete.
- Child starts only after receiving the signal.
- Child creates 20 consumer threads.
- Each consumer reads 250 numbers and calculates a sum.
- The average of the 20 sums is written to output.txt.

Note:
The range 0-1000 has only 1001 unique numbers, but the assignment requires
5000 numbers. Therefore, each producer has 500 unique numbers, but values
may repeat between different producers.
