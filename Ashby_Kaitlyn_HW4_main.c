/**************************************************************
* Class::  CSC-415-01 Spring 2025
* Name:: Kaitlyn Ashby
* Student ID:: 922684305
* GitHub-Name:: kashby2004
* Project:: Assignment 4 – Processing FLR Data with Threads
*
* File:: Ashby_Kaitlyn_HW4_main.c
*
* Description:: This program processes a the binary data files 
* containing law enforcement dispatch calls. The program reads 
* header.txt to determine the layout of each record, as well as
* parses and processes the main data file using multiple threads. 
* This program also computes min, max, mean, median, quartiles, 
* standard deviation, IQR and outliers for several response-time 
* intervals between event timestamps (dispatch-received, 
* onscene-enroute, onscene-received). The data is grouped and 
* summarized by total, and by user-selected subfields. The 
* results are output in formatted tables. In addition it 
* measures and reports total processing time displays a
*  box-and-whisker plot visualization of the computed statistics.
**************************************************************/
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <errno.h>
#include <ctype.h>
#include <math.h>

// Global constants for field sizes and thread limits
#define MAX_FIELDS 64
#define MAX_FIELD_NAME 64
#define MAX_CALLTYPE 64
#define MAX_SUBFIELD_VALUE 64
#define MAX_LINE 128
#define MAX_THREADS 16
#define INITIAL_TYPE_CAP 64
#define INITIAL_DIFFS_CAP 128

typedef enum {
    DIFF_DISPATCH_RECEIVED = 0,
    DIFF_ONSCENE_ENROUTE = 1,
    DIFF_ONSCENE_RECEIVED = 2,
    NUM_DIFF_TYPES = 3
} DiffKind;

const char *diff_labels[NUM_DIFF_TYPES] = {
    "Dispatch Time - Received Time",
    "OnScene Time - Enroute Time",
    "OnScene Time - Received Time"
};

// Each field in the record is described by name, width, and offset
typedef struct {
    char name[MAX_FIELD_NAME];
    int width;
    int offset;
} FieldDef;

// Stores statistics for a particular call type and time diff
typedef struct {
    char callType[MAX_CALLTYPE];
    size_t count;
    long *timeDiffs; 
    size_t diffsCap;
    size_t diffsLen;
    long min, max;
    double mean, stddev;
    long q1, median, q3, iqr;
    long lowerBound, upperBound;
    size_t outlierCount;
    long sum;
    long sumSquares;
    // Keep one mutex per row 
    pthread_mutex_t lock; 
} CallTypeStats;

// Stores all callType stats for a group (total or subfield), for each diff type
typedef struct {
    char groupLabel[MAX_SUBFIELD_VALUE];
    CallTypeStats *stats[NUM_DIFF_TYPES];
    size_t numTypes[NUM_DIFF_TYPES];
    size_t capTypes[NUM_DIFF_TYPES];
    // One lock per diff for creating new rows
    pthread_mutex_t statArrayLock[NUM_DIFF_TYPES]; 
} GroupStats;

// Per-thread arguments
typedef struct {
    int threadId;
    char *dataFile;
    size_t startIdx, endIdx;
    int fd; 
    size_t recordLength;
    FieldDef *fieldDefs;
    int numFields;
    GroupStats *gStatsTotal;
    GroupStats *gStatsSub1;
    GroupStats *gStatsSub2;
    char subfieldName[MAX_FIELD_NAME];
    char subfieldVal1[MAX_SUBFIELD_VALUE];
    char subfieldVal2[MAX_SUBFIELD_VALUE];
} ThreadArgs;

// Function declarations
int parse_header_file(const char *headerFile, FieldDef *fieldDefs, int *numFields, int *recordLen);
int find_field_index(FieldDef *fieldDefs, int numFields, const char *fieldName);
int parse_datetime(const char *datetimeStr, struct tm *out_tm);
long time_diff_seconds(const char *a, const char *b);
void update_calltype_stats(CallTypeStats *stats, long diff);
CallTypeStats *get_or_create_calltype(GroupStats *group, DiffKind diff, const char *callType);
void compute_stats(CallTypeStats *stats);
void sort_long_array(long *arr, size_t n);
long get_quantile(long *arr, size_t n, double q);
void print_stats_table(GroupStats *group, DiffKind diff); 
void print_all_boxplots(GroupStats *group, DiffKind diff); 
void init_groupstats(GroupStats *group, const char *label);
void destroy_groupstats(GroupStats *group);
void print_boxplot(CallTypeStats *s); 
void *thread_worker(void *arg);

// Parse the header file to extract all field names, widths, and compute offsets
int parse_header_file(const char *headerFile, FieldDef *fieldDefs, int *numFields, int *recordLen) {
    int fd = open(headerFile, O_RDONLY);
    if (fd < 0) {
        perror("open header");
        return -1;
    }
    char buf[4096];
    ssize_t bytes = read(fd, buf, sizeof(buf)-1);
    if (bytes < 0) {
        perror("read header");
        close(fd);
        return -1;
    }
    buf[bytes] = '\0';
    close(fd);

    *numFields = 0;
    int offset = 0;
    char *line = strtok(buf, "\n");
    while (line && *numFields < MAX_FIELDS) {
        int width;
        char fname[MAX_FIELD_NAME];
        if (sscanf(line, "%d: %63[^\n]", &width, fname) == 2) {
            fieldDefs[*numFields].width = width;
            strncpy(fieldDefs[*numFields].name, fname, MAX_FIELD_NAME);
            fieldDefs[*numFields].offset = offset;
            offset += width;
            (*numFields)++;
        }
        line = strtok(NULL, "\n");
    }
    *recordLen = offset;
    return 0;
}

// Helper to find the index of a field name in the fieldDefs array
int find_field_index(FieldDef *fieldDefs, int numFields, const char *fieldName) {
    for (int i = 0; i < numFields; i++) {
        if (strcmp(fieldDefs[i].name, fieldName) == 0)
            return i;
    }
    return -1;
}

// Parse MM/DD/YYYY HH:MM:SS AM/PM time strings into struct tm
int parse_datetime(const char *datetimeStr, struct tm *out_tm) {
    memset(out_tm, 0, sizeof(struct tm));
    int month, day, year, hour, min, sec;
    char ampm[3];
    if (sscanf(datetimeStr, "%2d/%2d/%4d %2d:%2d:%2d %2s",
               &month, &day, &year, &hour, &min, &sec, ampm) < 7)
        return -1;
    if (month < 1 || month > 12 || day < 1 || day > 31) return -1;
    if (hour < 1 || hour > 12) return -1;
    if (strcmp(ampm, "AM") == 0) {
        if (hour == 12) hour = 0;
    } else if (strcmp(ampm, "PM") == 0) {
        if (hour != 12) hour += 12;
    } else {
        return -1;
    }
    out_tm->tm_year = year - 1900;
    out_tm->tm_mon = month - 1;
    out_tm->tm_mday = day;
    out_tm->tm_hour = hour;
    out_tm->tm_min = min;
    out_tm->tm_sec = sec;
    return 0;
}

// Compute the time difference in seconds between two datetime strings
long time_diff_seconds(const char *a, const char *b) {
    struct tm tm_a, tm_b;
    if (parse_datetime(a, &tm_a) < 0) return -1;
    if (parse_datetime(b, &tm_b) < 0) return -1;
    time_t ta = mktime(&tm_a);
    time_t tb = mktime(&tm_b);
    if (ta == (time_t)-1 || tb == (time_t)-1) return -1;
    return tb - ta;
}

// Append a time difference to a CallTypeStats array and update running stats
void update_calltype_stats(CallTypeStats *stats, long diff) {
    // Only lock this row
    pthread_mutex_lock(&stats->lock); 
    if (stats->diffsLen == stats->diffsCap) {
        size_t newCap = stats->diffsCap * 2;
        long *newArr = realloc(stats->timeDiffs, sizeof(long) * newCap);
        if (!newArr) {
            pthread_mutex_unlock(&stats->lock);
            fprintf(stderr, "OOM in update_calltype_stats\n");
            exit(1);
        }
        stats->timeDiffs = newArr;
        stats->diffsCap = newCap;
    }
    stats->timeDiffs[stats->diffsLen++] = diff;
    stats->count++;
    stats->sum += diff;
    stats->sumSquares += (long)diff * (long)diff;
    if (stats->count == 1) {
        stats->min = stats->max = diff;
    } else {
        if (diff < stats->min) stats->min = diff;
        if (diff > stats->max) stats->max = diff;
    }
    // Unlock this row
    pthread_mutex_unlock(&stats->lock); 
}

// Sort an array of longs, used for stats computation
void sort_long_array(long *arr, size_t n) {
    int cmp_long(const void *a, const void *b) {
        long aa = *(long *)a, bb = *(long *)b;
        return (aa > bb) - (aa < bb);
    }
    qsort(arr, n, sizeof(long), cmp_long);
}

// Return the value at quantile q in a sorted array
long get_quantile(long *arr, size_t n, double q) {
    if (n == 0) return 0;
    double idx = q * (n - 1);
    size_t lo = (size_t)idx;
    size_t hi = lo + 1;
    double frac = idx - lo;
    if (hi >= n) return arr[lo];
    return (long)((1.0 - frac) * arr[lo] + frac * arr[hi]);
}

// Compute mean, stddev, median, quartiles, IQR, bounds, outliers
void compute_stats(CallTypeStats *stats) {
    if (stats->count == 0) {
        stats->mean = 0;
        stats->stddev = 0;
        stats->median = 0;
        stats->q1 = 0;
        stats->q3 = 0;
        stats->iqr = 0;
        stats->lowerBound = 0;
        stats->upperBound = 0;
        stats->outlierCount = 0;
        return;
    }
    sort_long_array(stats->timeDiffs, stats->diffsLen);
    stats->mean = (double)stats->sum / stats->count;
    if (stats->count > 1) {
        stats->stddev = sqrt((double)stats->sumSquares / stats->count - stats->mean * stats->mean);
    } else {
        stats->stddev = 0;
    }
    stats->median = get_quantile(stats->timeDiffs, stats->diffsLen, 0.5);
    stats->q1 = get_quantile(stats->timeDiffs, stats->diffsLen, 0.25);
    stats->q3 = get_quantile(stats->timeDiffs, stats->diffsLen, 0.75);
    stats->iqr = stats->q3 - stats->q1;
    stats->lowerBound = stats->q1 - (long)(1.5 * stats->iqr);
    if (stats->lowerBound < stats->min) stats->lowerBound = stats->min;
    stats->upperBound = stats->q3 + (long)(1.5 * stats->iqr);
    if (stats->upperBound > stats->max) stats->upperBound = stats->max;
    size_t nOut = 0;
    for (size_t i = 0; i < stats->diffsLen; i++) {
        if (stats->timeDiffs[i] < stats->lowerBound || stats->timeDiffs[i] > stats->upperBound) nOut++;
    }
    stats->outlierCount = nOut;
}

// Look up or create a CallTypeStats in a GroupStats for the given diff/callType
CallTypeStats *get_or_create_calltype(GroupStats *group, DiffKind diff, const char *callType) {
    for (size_t i = 0; i < group->numTypes[diff]; i++) {
        if (strcmp(group->stats[diff][i].callType, callType) == 0)
            return &group->stats[diff][i];
    }
    // Only lock when adding a new row
    pthread_mutex_lock(&group->statArrayLock[diff]); 
    // Double check another thread didn't just add the row
    for (size_t i = 0; i < group->numTypes[diff]; i++) {
        if (strcmp(group->stats[diff][i].callType, callType) == 0) {
            pthread_mutex_unlock(&group->statArrayLock[diff]);
            return &group->stats[diff][i];
        }
    }
    if (group->numTypes[diff] == group->capTypes[diff]) {
        size_t newCap = group->capTypes[diff] ? group->capTypes[diff] * 2 : INITIAL_TYPE_CAP;
        CallTypeStats *newArr = realloc(group->stats[diff], newCap * sizeof(CallTypeStats));
        if (!newArr) {
            pthread_mutex_unlock(&group->statArrayLock[diff]);
            fprintf(stderr, "OOM in get_or_create_calltype\n");
            exit(1);
        }
        group->stats[diff] = newArr;
        group->capTypes[diff] = newCap;
    }
    CallTypeStats *s = &group->stats[diff][group->numTypes[diff]++];
    memset(s, 0, sizeof(CallTypeStats));
    strncpy(s->callType, callType, MAX_CALLTYPE);
    s->diffsCap = INITIAL_DIFFS_CAP;
    s->timeDiffs = malloc(INITIAL_DIFFS_CAP * sizeof(long));
    if (!s->timeDiffs) {
        pthread_mutex_unlock(&group->statArrayLock[diff]);
        fprintf(stderr, "OOM in calltype timeDiffs\n");
        exit(1);
    }
    // Init row lock
    pthread_mutex_init(&s->lock, NULL); 
    pthread_mutex_unlock(&group->statArrayLock[diff]);
    return s;
}

// Initialize a GroupStats (label, zero all stats arrays)
void init_groupstats(GroupStats *group, const char *label) {
    memset(group, 0, sizeof(GroupStats));
    strncpy(group->groupLabel, label, MAX_SUBFIELD_VALUE);
    for (int d = 0; d < NUM_DIFF_TYPES; d++) {
        group->stats[d] = NULL;
        group->capTypes[d] = 0;
        group->numTypes[d] = 0;
        // Init per-diff array lock
        pthread_mutex_init(&group->statArrayLock[d], NULL); 
    }
}

// Free all dynamically allocated arrays and destroy mutexes in GroupStats
void destroy_groupstats(GroupStats *group) {
    for (int d = 0; d < NUM_DIFF_TYPES; d++) {
        for (size_t i = 0; i < group->numTypes[d]; i++) {
            CallTypeStats *s = &group->stats[d][i];
            if (s->timeDiffs) free(s->timeDiffs);
            // Destroy row lock
            pthread_mutex_destroy(&s->lock); 
        }
        free(group->stats[d]);
        // Destroy array lock
        pthread_mutex_destroy(&group->statArrayLock[d]); 
    }
}

// Print a stats table for a group and diff type
void print_stats_table(GroupStats *group, DiffKind diff) {
    printf("%-24s|%8s|%9s|%9s|%9s|%9s|%13s|%11s|%11s|%11s|%11s|%13s|%11s\n",
        "Call Type", "count", "min", "LB", "Q1", "med", "mean", "Q3", "UB", "max", "IQR", "stddev", "outliers");
    for (size_t i = 0; i < group->numTypes[diff]; i++) {
        CallTypeStats *s = &group->stats[diff][i];
        compute_stats(s);
        printf("%24s|%8zu|%9ld|%9ld|%9ld|%9ld|%13.2f|%11ld|%11ld|%11ld|%11ld|%13.2f|%11zu\n",
            s->callType, s->count, s->min, s->lowerBound, s->q1, s->median,
            s->mean, s->q3, s->upperBound, s->max, s->iqr, s->stddev, s->outlierCount);
    }
    printf("\n");
}

// Print box plot
void print_boxplot(CallTypeStats *s) {
    const int width = 60;
    const int n_ticks = 8; 
    if (s->count == 0) {
        printf(" (no data)\n");
        return;
    }
    long range = s->upperBound - s->lowerBound;
    if (range == 0) range = 1;

    // Find actual min/max in data for whiskers
    long whiskerL = s->min, whiskerR = s->max;
    for (size_t i = 0; i < s->diffsLen; i++)
        if (s->timeDiffs[i] >= s->lowerBound) { whiskerL = s->timeDiffs[i]; break; }
    for (size_t i = s->diffsLen; i-- > 0;)
        if (s->timeDiffs[i] <= s->upperBound) { whiskerR = s->timeDiffs[i]; break; }

    // Positions
    int posLB = 0;
    int posWl = (int)((double)(whiskerL - s->lowerBound) * width / range);
    int posQ1 = (int)((double)(s->q1 - s->lowerBound) * width / range);
    int posMed = (int)((double)(s->median - s->lowerBound) * width / range);
    int posQ3 = (int)((double)(s->q3 - s->lowerBound) * width / range);
    int posWr = (int)((double)(whiskerR - s->lowerBound) * width / range);
    int posUB = (int)((double)(s->upperBound - s->lowerBound) * width / range);
    int posMean = (int)((double)(s->mean - s->lowerBound) * width / range);

    // Outliers
    int outlierPos[64] = {0};
    int nOut = 0;
    for (size_t i = 0; i < s->diffsLen && nOut < 64; i++) {
        if (s->timeDiffs[i] < s->lowerBound || s->timeDiffs[i] > s->upperBound) {
            int outPos = (int)((double)(s->timeDiffs[i] - s->lowerBound) * width / range);
            if (outPos < 0) outPos = 0;
            if (outPos >= width) outPos = width-1;
            outlierPos[nOut++] = outPos;
        }
    }

    // Plot line
    printf("  ");
    for (int i = 0; i < width; i++) {
        int isOut = 0;
        for (int k = 0; k < nOut; k++) if (outlierPos[k] == i) isOut = 1;
        if (isOut)
            printf("o");
        else if (i == posLB)
            printf("|");
        else if (i == posWl)
            printf("-");
        else if (i == posQ1)
            printf("[");
        else if (i == posQ3)
            printf("]");
        else if (i == posMed)
            printf("|");
        else if (i == posWr)
            printf("|"); 
        else if (i == posUB)
            printf("|");
        else if (i == posMean)
            printf("x");
        else if (i > posQ1 && i < posQ3)
            printf("=");
        else if (i > posWl && i < posQ1)
            printf("-");
        else if (i > posQ3 && i < posWr)
            printf("-");
        else
            printf("-"); 
    }
    printf("\n");

    // Number line (tick marks)
    printf("  ");
    for (int t = 0; t < n_ticks; t++) {
        int tick_pos = (int)((double)t * width / (n_ticks - 1));
        for (int i = (t == 0 ? 0 : (int)((double)(t-1) * width / (n_ticks - 1)) + 1); i < tick_pos; i++)
            printf(" ");
        printf("|");
    }
    printf("\n  ");
    for (int t = 0; t < n_ticks; t++) {
        int tick_pos = (int)((double)t * width / (n_ticks - 1));
        long tick_val = s->lowerBound + (long)((double)t * range / (n_ticks - 1));
        if (t == 0)
            printf("%-5ld", tick_val);
        else {
            int prev_tick_pos = (int)((double)(t-1) * width / (n_ticks - 1));
            int spaces = tick_pos - prev_tick_pos - 5;
            for (int sp = 0; sp < (spaces > 0 ? spaces : 0); sp++) printf(" ");
            printf("%-5ld", tick_val);
        }
    }
    printf("\n");
}

// Print all boxplots for a group and diff after the tables
void print_all_boxplots(GroupStats *group, DiffKind diff) {
    printf("%s   -  %s (Box Plots)\n", group->groupLabel, diff_labels[diff]);
    for (size_t i = 0; i < group->numTypes[diff]; i++) {
        CallTypeStats *s = &group->stats[diff][i];
        compute_stats(s);
        printf("%s\n", s->callType);
        print_boxplot(s);
    }
    printf("\n");
}

// Thread worker
void *thread_worker(void *arg) {
    ThreadArgs *targs = (ThreadArgs *)arg;
    printf("Thread[%d] Starts from %ld and ends on %ld\n", targs->threadId, targs->startIdx, targs->endIdx);
    char *recordBuf = malloc(targs->recordLength);
    if (!recordBuf) {
        fprintf(stderr, "OOM in thread_worker\n");
        pthread_exit(NULL);
    }

    int idxCallFinal = find_field_index(targs->fieldDefs, targs->numFields, "call_type_final_desc");
    int idxCallOrig  = find_field_index(targs->fieldDefs, targs->numFields, "call_type_original_desc");
    int idxRecv      = find_field_index(targs->fieldDefs, targs->numFields, "received_datetime");
    int idxDisp      = find_field_index(targs->fieldDefs, targs->numFields, "dispatch_datetime");
    int idxEnr       = find_field_index(targs->fieldDefs, targs->numFields, "enroute_datetime");
    int idxOnsc      = find_field_index(targs->fieldDefs, targs->numFields, "onscene_datetime");
    int idxSubfield  = find_field_index(targs->fieldDefs, targs->numFields, targs->subfieldName);

    for (size_t i = targs->startIdx; i < targs->endIdx; i++) {
        off_t offset = i * targs->recordLength;
        ssize_t n = pread(targs->fd, recordBuf, targs->recordLength, offset);
        if (n != targs->recordLength) continue;

        // Extract call type 
        char cFinal[MAX_CALLTYPE+1] = {0};
        char cOrig[MAX_CALLTYPE+1] = {0};
        strncpy(cFinal, &recordBuf[targs->fieldDefs[idxCallFinal].offset], targs->fieldDefs[idxCallFinal].width);
        strncpy(cOrig,  &recordBuf[targs->fieldDefs[idxCallOrig].offset],  targs->fieldDefs[idxCallOrig].width);
        // Trim trailing spaces
        for (int k = targs->fieldDefs[idxCallFinal].width-1; k >= 0 && isspace((unsigned char)cFinal[k]); k--) cFinal[k] = 0;
        for (int k = targs->fieldDefs[idxCallOrig].width-1; k >= 0 && isspace((unsigned char)cOrig[k]); k--) cOrig[k] = 0;
        char *callType = (*cFinal) ? cFinal : cOrig;
        // Skip if empty callType
        if (!*callType) continue; 

        // Extract subfield value district or neighborhood
        char subValue[MAX_SUBFIELD_VALUE+1] = {0};
        strncpy(subValue, &recordBuf[targs->fieldDefs[idxSubfield].offset], targs->fieldDefs[idxSubfield].width);
        for (int k = targs->fieldDefs[idxSubfield].width-1; k >= 0 && isspace((unsigned char)subValue[k]); k--) subValue[k] = 0;
        // Skip if empty subfield value
        if (!*subValue) continue; 

        // Extract all relevant datetime fields
        char recv[32], disp[32], enr[32], onsc[32];
        strncpy(recv, &recordBuf[targs->fieldDefs[idxRecv].offset], targs->fieldDefs[idxRecv].width); recv[targs->fieldDefs[idxRecv].width]=0;
        strncpy(disp, &recordBuf[targs->fieldDefs[idxDisp].offset], targs->fieldDefs[idxDisp].width); disp[targs->fieldDefs[idxDisp].width]=0;
        strncpy(enr,  &recordBuf[targs->fieldDefs[idxEnr].offset],  targs->fieldDefs[idxEnr].width); enr[targs->fieldDefs[idxEnr].width]=0;
        strncpy(onsc, &recordBuf[targs->fieldDefs[idxOnsc].offset], targs->fieldDefs[idxOnsc].width); onsc[targs->fieldDefs[idxOnsc].width]=0;

        // Compute all three time differences for this record
        long diff_dispatch_recv = time_diff_seconds(recv, disp);
        long diff_onscene_enrt  = time_diff_seconds(enr, onsc);
        long diff_onscene_recv  = time_diff_seconds(recv, onsc);

        // Update the correct stats arrays for this record in all relevant groups
        if (diff_dispatch_recv >= 0)
            update_calltype_stats(get_or_create_calltype(targs->gStatsTotal, DIFF_DISPATCH_RECEIVED, callType), diff_dispatch_recv);
        if (diff_onscene_enrt >= 0)
            update_calltype_stats(get_or_create_calltype(targs->gStatsTotal, DIFF_ONSCENE_ENROUTE, callType), diff_onscene_enrt);
        if (diff_onscene_recv >= 0)
            update_calltype_stats(get_or_create_calltype(targs->gStatsTotal, DIFF_ONSCENE_RECEIVED, callType), diff_onscene_recv);

        if (strcmp(subValue, targs->subfieldVal1) == 0) {
            if (diff_dispatch_recv >= 0)
                update_calltype_stats(get_or_create_calltype(targs->gStatsSub1, DIFF_DISPATCH_RECEIVED, callType), diff_dispatch_recv);
            if (diff_onscene_enrt >= 0)
                update_calltype_stats(get_or_create_calltype(targs->gStatsSub1, DIFF_ONSCENE_ENROUTE, callType), diff_onscene_enrt);
            if (diff_onscene_recv >= 0)
                update_calltype_stats(get_or_create_calltype(targs->gStatsSub1, DIFF_ONSCENE_RECEIVED, callType), diff_onscene_recv);
        }
        if (strcmp(subValue, targs->subfieldVal2) == 0) {
            if (diff_dispatch_recv >= 0)
                update_calltype_stats(get_or_create_calltype(targs->gStatsSub2, DIFF_DISPATCH_RECEIVED, callType), diff_dispatch_recv);
                update_calltype_stats(get_or_create_calltype(targs->gStatsSub2, DIFF_ONSCENE_ENROUTE, callType), diff_onscene_enrt);
            if (diff_onscene_recv >= 0)
                update_calltype_stats(get_or_create_calltype(targs->gStatsSub2, DIFF_ONSCENE_RECEIVED, callType), diff_onscene_recv);
        }
    }
    free(recordBuf);
    printf("Thread[%d] Terminated!\n", targs->threadId);
    pthread_exit(NULL);
}

int main (int argc, char *argv[])
{
    // Parse and validate 7 command-line arguments
    if (argc != 7) {
        fprintf(stderr, "Usage: %s <data file> <header file> <threads> <subfield> <subfield val1> <subfield val2>\n", argv[0]);
        exit(1);
    }
    char *dataFile = argv[1];
    char *headerFile = argv[2];
    int numThreads = atoi(argv[3]);
    if (numThreads < 1 || numThreads > MAX_THREADS) {
        fprintf(stderr, "Invalid thread count\n");
        exit(1);
    }
    char *subfieldName = argv[4];
    char *subfieldVal1 = argv[5];
    char *subfieldVal2 = argv[6];

    // Parse header.txt to get the fixed record structure
    FieldDef fieldDefs[MAX_FIELDS];
    int numFields, recordLength;
    if (parse_header_file(headerFile, fieldDefs, &numFields, &recordLength) < 0) {
        fprintf(stderr, "Failed to parse header\n");
        exit(1);
    }

    // Open data file, use fstat to get file size, and compute total records
    int fd = open(dataFile, O_RDONLY);
    if (fd < 0) {
        perror("open data");
        exit(1);
    }
    struct stat st;
    if (fstat(fd, &st) < 0) {
        perror("fstat");
        close(fd);
        exit(1);
    }
    size_t totalRecords = st.st_size / recordLength;
    size_t recordsPerThread = totalRecords / numThreads;
    size_t remainder = totalRecords % numThreads;

    // Initialize the global GroupStats for total, subfield 1, and subfield 2
    GroupStats gStatsTotal, gStatsSub1, gStatsSub2;
    init_groupstats(&gStatsTotal, "TOTAL");
    init_groupstats(&gStatsSub1, subfieldVal1);
    init_groupstats(&gStatsSub2, subfieldVal2);

    pthread_t threads[MAX_THREADS];
    ThreadArgs threadArgs[MAX_THREADS];
    size_t startIdx = 0;

    //**************************************************************
    // DO NOT CHANGE THIS BLOCK
    //Time stamp start
    struct timespec startTime;
    struct timespec endTime;

    clock_gettime(CLOCK_REALTIME, &startTime);
    //**************************************************************

    // Launch threads: pthread_create for each, passing ThreadArgs
    for (int t = 0; t < numThreads; t++) {
        threadArgs[t].threadId = t;
        threadArgs[t].dataFile = dataFile;
        threadArgs[t].fd = fd;
        threadArgs[t].recordLength = recordLength;
        threadArgs[t].fieldDefs = fieldDefs;
        threadArgs[t].numFields = numFields;
        threadArgs[t].gStatsTotal = &gStatsTotal;
        threadArgs[t].gStatsSub1  = &gStatsSub1;
        threadArgs[t].gStatsSub2  = &gStatsSub2;
        strncpy(threadArgs[t].subfieldName, subfieldName, MAX_FIELD_NAME);
        strncpy(threadArgs[t].subfieldVal1, subfieldVal1, MAX_SUBFIELD_VALUE);
        strncpy(threadArgs[t].subfieldVal2, subfieldVal2, MAX_SUBFIELD_VALUE);

        threadArgs[t].startIdx = startIdx;
        size_t nRecs = recordsPerThread + (t < remainder ? 1 : 0);
        threadArgs[t].endIdx = startIdx + nRecs;
        startIdx += nRecs;

        if (pthread_create(&threads[t], NULL, thread_worker, &threadArgs[t]) != 0) {
            perror("pthread_create");
            exit(1);
        }
    }
    for (int t = 0; t < numThreads; t++) {
        pthread_join(threads[t], NULL);
    }

    // Print all tables
    for (DiffKind d = 0; d < NUM_DIFF_TYPES; d++) {
        print_stats_table(&gStatsTotal, d); 
        print_stats_table(&gStatsSub1, d);
        print_stats_table(&gStatsSub2, d);
    }

    // Print all box plots after tables 
    for (DiffKind d = 0; d < NUM_DIFF_TYPES; d++) {
        print_all_boxplots(&gStatsTotal, d); 
        print_all_boxplots(&gStatsSub1, d);
        print_all_boxplots(&gStatsSub2, d);
    }

    //**************************************************************
    // DO NOT CHANGE THIS BLOCK
    //Clock output
    clock_gettime(CLOCK_REALTIME, &endTime);
    time_t sec = endTime.tv_sec - startTime.tv_sec;
    long n_sec = endTime.tv_nsec - startTime.tv_nsec;
    if (endTime.tv_nsec < startTime.tv_nsec)
        {
        --sec;
        n_sec = n_sec + 1000000000L;
        }

    printf("Total Time was %ld.%09ld seconds\n", sec, n_sec);
    //**************************************************************

    // cleanup
    destroy_groupstats(&gStatsTotal);
    destroy_groupstats(&gStatsSub1);
    destroy_groupstats(&gStatsSub2);
    close(fd);
    return EXIT_SUCCESS;
}