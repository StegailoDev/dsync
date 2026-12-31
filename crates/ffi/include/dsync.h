/*
 * dsync: fast, verified, delta-capable file synchronization over QUIC.
 *
 * All strings are UTF-8 and NUL-terminated. Functions may be called from any
 * thread; one dsync_config must not be changed while another thread uses it.
 *
 * Remote [user@]host:path locations need the `dsync` command on that host and
 * an `ssh` client on this one.
 */
#ifndef DSYNC_H
#define DSYNC_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Return values. */
#define DSYNC_OK 0
#define DSYNC_ERROR 1    /* failed, see dsync_last_error() */
#define DSYNC_PARTIAL 23 /* finished, but some files failed */

/* Kinds of events. */
#define DSYNC_EVENT_WARNING 0 /* text: message, e.g. why a file failed */
#define DSYNC_EVENT_INFO 1    /* text: message, e.g. how it is connected */
#define DSYNC_EVENT_FILE 2    /* text: path of a transferred file */
#define DSYNC_EVENT_DELETED 3 /* text: path of a deleted entry */

typedef struct dsync_config dsync_config;

typedef struct dsync_progress {
    uint64_t bytes_done;
    uint64_t bytes_total;
    uint64_t files_done;
    uint64_t files_total;
    int list_complete; /* nonzero once the totals are final */
    double elapsed_seconds;
} dsync_progress;

typedef struct dsync_report {
    uint64_t files; /* in the source tree */
    uint64_t dirs;
    uint64_t bytes;
    uint64_t files_transferred;
    uint64_t files_unchanged;
    uint64_t files_deleted;
    uint64_t literal_bytes; /* file bytes that had to be sent */
    uint64_t matched_bytes; /* file bytes reused at the destination */
    uint64_t payload_bytes; /* bytes sent for file contents, compressed */
    uint64_t files_ignored; /* left out by exclude, since and the like */
    uint64_t errors;        /* files that failed */
    double elapsed_seconds;
} dsync_report;

/*
 * Callbacks run on dsync's own threads, possibly several at once, and only
 * while dsync_sync() runs. Pointers passed to them are valid during the call.
 * They must return normally: no longjmp and no C++ exceptions.
 */
typedef void (*dsync_event_fn)(void *user, int kind, const char *text);
typedef void (*dsync_progress_fn)(void *user, const dsync_progress *progress);

/* Version of the library, such as "0.1.0". */
const char *dsync_version(void);

/*
 * What went wrong in the last failed call on this thread. Valid until the
 * next dsync call on this thread.
 */
const char *dsync_last_error(void);

/*
 * The same for programs: usage, not_found, permission_denied, authentication,
 * connection, not_installed, incompatible, conflict, corrupt, disk_full or
 * other.
 */
const char *dsync_last_error_code(void);

/* What may help, or NULL. */
const char *dsync_last_error_hint(void);

/* A configuration with default settings. Free it with dsync_config_free(). */
dsync_config *dsync_config_new(void);
void dsync_config_free(dsync_config *config);

/*
 * Sets an option named like the command's long flags. Returns DSYNC_OK or
 * DSYNC_ERROR.
 *
 *   "true"/"false":  dry-run checksum delete whole-file fsync perms two-way
 *                    ignore-existing resume
 *   numbers:         compress-level jobs connections retries
 *   times:           since before, such as 7d or 2026-12-31T18:30
 *   text:            exclude exclude-regex header (these are repeatable)
 *                    ssh remote-dsync port token fingerprint digest
 *                    files-from (a file with one path in each line)
 *                    user (NAME:PASSWORD) bearer
 *                    s3-access-key s3-secret-key s3-session-token
 *                    s3-endpoint s3-region s3-profile, and the same with
 *                    s3-source- for a source in another storage
 *   choices:         transport (auto, direct, tcp, ssh)  cc (cubic, bbr)
 *                    time (either, modified, created)  http (1.1, 2, 3)
 *                    prefer (newer, src, dst)
 */
int dsync_config_set(dsync_config *config, const char *name, const char *value);

/* Installs a callback, or removes it when `callback` is NULL. */
void dsync_config_on_event(dsync_config *config, dsync_event_fn callback, void *user);
void dsync_config_on_progress(dsync_config *config, dsync_progress_fn callback, void *user);

/*
 * Synchronizes src into dst and blocks until done. Each is a local path,
 * [user@]host:path, dsync://host[:port]/path or s3://bucket/path; at most one
 * may be remote, except from S3 to S3. src may also be an http://, https:// or
 * ftp:// address.
 * "src/" means the contents of src, "src" the directory itself.
 *
 * `config` may be NULL for defaults. `report` may be NULL; it is filled in
 * unless DSYNC_ERROR is returned.
 */
int dsync_sync(const char *src, const char *dst, const dsync_config *config,
               dsync_report *report);

#ifdef __cplusplus
}
#endif

#endif /* DSYNC_H */
