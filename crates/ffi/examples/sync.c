/* A minimal dsync client: sync SRC DST */
#include "dsync.h"

#include <stdio.h>

static void on_event(void *user, int kind, const char *text)
{
    (void)user;
    if (kind == DSYNC_EVENT_WARNING)
        fprintf(stderr, "warning: %s\n", text);
    else if (kind == DSYNC_EVENT_FILE)
        printf("%s\n", text);
}

static void on_progress(void *user, const dsync_progress *p)
{
    (void)user;
    fprintf(stderr, "%llu / %llu bytes\n", (unsigned long long)p->bytes_done,
            (unsigned long long)p->bytes_total);
}

int main(int argc, char **argv)
{
    if (argc != 3) {
        fprintf(stderr, "usage: %s SRC DST\n", argv[0]);
        return 2;
    }

    dsync_config *config = dsync_config_new();
    if (dsync_config_set(config, "delete", "true") != DSYNC_OK ||
        dsync_config_set(config, "exclude", "*.tmp") != DSYNC_OK) {
        fprintf(stderr, "error: %s\n", dsync_last_error());
        dsync_config_free(config);
        return 1;
    }
    dsync_config_on_event(config, on_event, NULL);
    dsync_config_on_progress(config, on_progress, NULL);

    dsync_report report;
    int status = dsync_sync(argv[1], argv[2], config, &report);
    if (status != DSYNC_OK) {
        const char *hint = dsync_last_error_hint();
        fprintf(stderr, "error: %s (%s)\n", dsync_last_error(), dsync_last_error_code());
        if (hint)
            fprintf(stderr, "hint: %s\n", hint);
    }
    if (status != DSYNC_ERROR)
        printf("dsync %s: %llu files, %llu transferred\n", dsync_version(),
               (unsigned long long)report.files,
               (unsigned long long)report.files_transferred);

    dsync_config_free(config);
    return status;
}
