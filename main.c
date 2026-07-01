#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <time.h>
#include <unistd.h>
#include <libwebsockets.h>
#include <cjson/cJSON.h>

#define BUFFER_SIZE 2048
#define JETSTREAM_URL "jetstream1.us-east.bsky.network"
#define JETSTREAM_PATH "/subscribe?wantedCollections=app.bsky.feed.post"

char* circular_buffer[BUFFER_SIZE];
int head = 0, tail = 0, count = 0;
pthread_mutex_t buffer_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t buffer_cond = PTHREAD_COND_INITIALIZER;

int commit_c = 0, identity_c = 0, account_c = 0, info_c = 0;
pthread_mutex_t metrics_mutex = PTHREAD_MUTEX_INITIALIZER;

unsigned long long prev_total_jiffies = 0, prev_idle_jiffies = 0;

volatile int network_connected = 0;
volatile int needs_reconnect = 1;

double get_cpu_usage() {
    FILE* file = fopen("/proc/stat", "r");
    if (!file) return 0.0;

    char buffer[256];
    if (fgets(buffer, sizeof(buffer), file) == NULL) {
        fclose(file);
        return 0.0;
    }
    fclose(file);

    unsigned long long user, nice, system, idle, iowait, irq, softirq, steal;
    sscanf(buffer, "cpu %llu %llu %llu %llu %llu %llu %llu %llu",
           &user, &nice, &system, &idle, &iowait, &irq, &softirq, &steal);

    unsigned long long total_idle = idle + iowait;
    unsigned long long total_non_idle = user + nice + system + irq + softirq + steal;
    unsigned long long total_jiffies = total_idle + total_non_idle;

    double cpu_pct = 0.0;
    if (prev_total_jiffies != 0) {
        unsigned long long total_diff = total_jiffies - prev_total_jiffies;
        unsigned long long idle_diff = total_idle - prev_idle_jiffies;
        cpu_pct = (double)(total_diff - idle_diff) / total_diff * 100.0;
    }

    prev_total_jiffies = total_jiffies;
    prev_idle_jiffies = total_idle;
    return cpu_pct;
}

static int callback_jetstream(struct lws *wsi, enum lws_callback_reasons reason, void *user, void *in, size_t len) {
    switch (reason) {
        case LWS_CALLBACK_CLIENT_ESTABLISHED:
            printf("[Producer] Connected to Firehose!\n");
            network_connected = 1; 
            needs_reconnect = 0;
            break;
        case LWS_CALLBACK_CLIENT_RECEIVE:
            pthread_mutex_lock(&buffer_mutex);
            if (count < BUFFER_SIZE) {
                circular_buffer[head] = strndup((char*)in, len);
                head = (head + 1) % BUFFER_SIZE;
                count++;
                pthread_cond_signal(&buffer_cond);
            }
            pthread_mutex_unlock(&buffer_mutex);
            break;
        case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
        case LWS_CALLBACK_CLIENT_CLOSED:
            network_connected = 0;
            needs_reconnect = 1;
            break;
        default:
            break;
    }
    return lws_callback_http_dummy(wsi, reason, user, in, len);
}

static struct lws_protocols protocols[] = {
    { "jetstream-protocol", callback_jetstream, 0, 65536 },
    { NULL, NULL, 0, 0 }
};

void* producer_thread(void* arg) {
    struct lws_context_creation_info info;
    memset(&info, 0, sizeof(info));
    info.port = CONTEXT_PORT_NO_LISTEN;
    info.protocols = protocols;
    info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;

    struct lws_context *context = lws_create_context(&info);
    struct lws_client_connect_info ccinfo;
    memset(&ccinfo, 0, sizeof(ccinfo));
    ccinfo.context = context;
    ccinfo.address = JETSTREAM_URL;
    ccinfo.port = 443;
    ccinfo.path = JETSTREAM_PATH;
    ccinfo.host = ccinfo.address;
    ccinfo.origin = ccinfo.address;
    ccinfo.ssl_connection = LCCSCF_USE_SSL;
    ccinfo.protocol = protocols[0].name;

    while (1) {
        if (needs_reconnect) {
            needs_reconnect = 0;
            lws_client_connect_via_info(&ccinfo);
            sleep(1); 
        }
        lws_service(context, 50);
    }
    lws_context_destroy(context);
    return NULL;
}

void* consumer_thread(void* arg) {
    while (1) {
        pthread_mutex_lock(&buffer_mutex);
        while (count == 0) { pthread_cond_wait(&buffer_cond, &buffer_mutex); }

        char* json_str = circular_buffer[tail];
        tail = (tail + 1) % BUFFER_SIZE;
        count--;
        pthread_mutex_unlock(&buffer_mutex);

        cJSON *json = cJSON_Parse(json_str);
        if (json) {
            cJSON *kind = cJSON_GetObjectItemCaseSensitive(json, "kind");
            if (cJSON_IsString(kind)) {
                pthread_mutex_lock(&metrics_mutex);
                if (strcmp(kind->valuestring, "commit") == 0) commit_c++;
                else if (strcmp(kind->valuestring, "identity") == 0) identity_c++;
                else if (strcmp(kind->valuestring, "account") == 0) account_c++;
                else info_c++;
                pthread_mutex_unlock(&metrics_mutex);
            }
            cJSON_Delete(json);
        }
        free(json_str);
    }
    return NULL;
}

void* monitor_thread(void* arg) {
    FILE* log_file = fopen("metrics_log.txt", "a");
    if (!log_file) { exit(1); }

    fseek(log_file, 0, SEEK_END);
    if (ftell(log_file) == 0) {
        fprintf(log_file, "Seconds,Nanoseconds,Commit_Count,Identity_Count,Account_Count,Info_Count,Buffer_Occupancy_Pct,CPU_Pct\n");
    }
    fflush(log_file);

    struct timespec next_wake;
    clock_gettime(CLOCK_REALTIME, &next_wake);

    while (1) {
        next_wake.tv_sec += 1;
        clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &next_wake, NULL);

        struct timespec current_time;
        clock_gettime(CLOCK_REALTIME, &current_time);

        pthread_mutex_lock(&metrics_mutex);
        int cur_commit = commit_c; commit_c = 0;
        int cur_identity = identity_c; identity_c = 0;
        int cur_account = account_c; account_c = 0;
        int cur_info = info_c; info_c = 0;
        pthread_mutex_unlock(&metrics_mutex);

        pthread_mutex_lock(&buffer_mutex);
        double buffer_pct = ((double)count / BUFFER_SIZE) * 100.0;
        pthread_mutex_unlock(&buffer_mutex);

        double cpu_pct = get_cpu_usage();

        if (network_connected) {
            fprintf(log_file, "%lld,%ld,%d,%d,%d,%d,%.2f,%.2f\n",
                    (long long)current_time.tv_sec, (long)current_time.tv_nsec,
                    cur_commit, cur_identity, cur_account, cur_info,
                    buffer_pct, cpu_pct);
        } else {
            fprintf(log_file, "%lld,%ld,NaN,NaN,NaN,NaN,NaN,%.2f\n",
                    (long long)current_time.tv_sec, (long)current_time.tv_nsec,
                    cpu_pct);
        }
        fflush(log_file);
    }
    return NULL;
}

int main() {
    pthread_t prod_t, cons_t, mon_t;
    pthread_create(&prod_t, NULL, producer_thread, NULL);
    pthread_create(&cons_t, NULL, consumer_thread, NULL);
    pthread_create(&mon_t, NULL, monitor_thread, NULL);
    
    pthread_join(prod_t, NULL);
    pthread_join(cons_t, NULL);
    pthread_join(mon_t, NULL);
    
    return 0;
}
