# PoliceDataThreads
Description:
A multithreaded program to process binary data files that contain
records of law enforcement dispatched calls for service.

Approach:
In this assignment, I will design my multithreaded C program so that it parses the law
enforcement dispatch data file according to a header specification, distributes work across
multiple threads, and computes a range of statistical measures. My plan is to begin by validating
the program’s seven command-line arguments, which will include the data file name, header
file name, number of threads, subfield type (police district or analysis neighborhood), and two
subfield values to filter by. I will then parse the header file using open, read, and close,
extracting each column’s width and name. These will be stored in a global array of FieldDef
structures, where each FieldDef contains the column name, its fixed width, and its byte offset
within the record. This will allow me to jump directly to any column’s value without using strtok
repeatedly for every record. After parsing header.txt, I will parse the data file to determine its
total size and calculate the total number of records as fileSize / recordLength. This record count
will be divided across the specified number of threads, and each thread will receive a dedicated
ThreadArgs structure containing its record range, file path, the subfield value filters, and
pointers to the global statistics data structures. Each ThreadArgs will also include pointers to
three GroupStats structures. One will represent the entire dataset and one for each subfield
value. A GroupStats will contain an array of CallTypeStats, where each CallTypeStats will hold a
callType string and dynamic arrays to accumulate response-time differences. To avoid race
conditions during updates, each CallTypeStats will also include its own pthread_mutex_t. These
design choices will allow me to efficiently process data in parallel while ensuring updates to
statistics remain thread-safe. Next, I will implement thread_worker. When invoked, each thread
will open the data file and use pread to jump to its designated starting position. The thread will
read records one buffer at a time, then extract the relevant fields using the offsets from the
header file. For each record, the thread will parse the received_datetime, dispatch_datetime,
enroute_datetime, and onscene_datetime. I will also compute the appropriate time difference
using helper functions that call strptime() and mktime(), and classify the record by its call type
and subfield value. It will then update the global statistics by locking the correct CallTypeStats
mutex, appending the time difference to its dynamic array, and incrementing its record count. If
the record matches one of the specified subfield values, the thread will also update the
corresponding subfield-specific statistics. Once all threads have completed, I will implement a
finalize_groupstats() utility that iterates over each CallTypeStats. For each one, it will calculate
the mean (sum / count), standard deviation (sqrt((sumSquares / count) - mean^2)), and five-number 
summary statistics. The median will be computed by selecting the middle value , and Q1 and Q3 will
be determined by splitting the sorted list into halves and selecting medians of those subsets. I 
will also compute the interquartile range (IQR = Q3 - Q1) and use it to establish the lower and 
upper bounds for outlier detection (Q1 - 1.5 * IQR and Q3 + 1.5 * IQR). This can be done with
compute_median(), compute_quartile(), and compute_iqr_bounds() that receive a sorted long array
and its length. After this, I can print the results in a table. If I have time for extra credit, 
I will also produce a box-and-whisker plot for each call type that visually illustrates the 
distribution between min, Q1, median, Q3, and max.

Issues and Resolutions:
My first issue was when I printed the statistics table, the columns did not line up properly.
The data in the table would sometimes shift to the left or right, making the table hard to 
read. This was because the length of the call types of numeric fields varied, and I was
manually adding spaces in my print statement like “                   Call Type”. I resolved it
by adding formatting specifiers in the print f statements that generate the tables. For each
column I used a consistent width and alignment. After making these changes, the columns in my
output aligned perfectly.   Next issue was when I added mutexes to protect the shared data
structures the threads were going to use, instead of fixing race conditions my program would
sometimes hang and take forever to finish, like I had time to shower and it didn’t even finish
then, and I’m talking like girl getting ready to go out to dinner shower not some 1 minute military
shower. I asked a friend to come over and take a look at my code and he helped me figure out
this happened because I was just putting mutexes anywhere. Threads were getting locked waiting
for access to locks, especially when I locked the arrays.  I resolved it by adding a separate
mutex for each row in CallTypeStats so only updates to the same call would ever block each other
instead of locking the entire array. I used a separate lock for creating new rows in the stats
array, but released it right after. These changes allowed threads to update different call
types in parallel which made my program run much faster. 


Analysis:
My program generates statistics about police response times for different call types and
neighborhoods and police districts. For each neighborhood and police district call type, it
calculates the minimum, maximum, mean, median, quartiles, standard deviation, and outliers for
three response intervals. For example, the interval from when the call was received to when
officers arrived on scene (OnScene Time - Received Time). The data shows that, across all call types,
the median response time is generally lower than the mean, indicating that while most calls are
responded to relatively quickly. However, there is a right skewed distribution meaning, there are
some calls with much longer response times that pull the average up. The presence of outliers on on
the upper quartile side (n > 1.5*Q3) supports this.  Comparing the two neighborhoods Tenderloin and
Financial District/South Beach, I initially assumed the Financial District would have faster response
times, expecting that police might prioritize this area because more rich people live there and there
are a lot of banks and companies there. However, in my results, the Tenderloin neighborhood actually
showed faster average response times than the Financial District for several call types, though the
Financial District did have slightly fewer extreme outliers. So I was wrong, the Tenderloin having
higher rates of poverty and number of people of color as well as drug-related calls receive
relatively quicker police responses probably due to a higher volume of calls.

The program run times varied depending on the number of threads used, the size of the data set,
and the specific neighborhoods selected for analysis. In single-threaded runs, the program took
significantly longer to process the Law_Full.dat and Law500k.dat files because all records were
read and analyzed sequentially. There wasn’t much of a difference with Law5k.dat and Law10k.dat or
Law 50k.dat. As I increased the number of threads, the total processing time decreased, due to
parallelization as each thread handled a separate chunk of records. However, after using 8 threads,
the amount to which it got faster was negligible. This plateau was due to the overhead of managing
more threads and limits of the CPU cores (I had 2). 

