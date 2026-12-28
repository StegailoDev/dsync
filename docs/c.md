# C library

Releases include a C library for each platform: `dsync.h`, a shared library
and a static one. To build it yourself:

```sh
cargo build --profile release-ffi -p dsync-ffi
```

This profile matters: it keeps an internal failure from taking down your
program.

```c
#include "dsync.h"
#include <stdio.h>

int main(void)
{
    dsync_config *config = dsync_config_new();
    dsync_config_set(config, "delete", "true");
    dsync_config_set(config, "exclude", "*.tmp");

    dsync_report report;
    int status = dsync_sync("data/", "backup@host:/srv/data", config, &report);
    if (status != DSYNC_OK)
        fprintf(stderr, "dsync: %s\n", dsync_last_error());
    if (status != DSYNC_ERROR)
        printf("%llu files updated\n", (unsigned long long)report.files_transferred);

    dsync_config_free(config);
    return status;
}
```

`dsync_last_error_code()` returns a [name](automation.md#errors) such as
`"not_found"` for programs, and `dsync_last_error_hint()` what may help, or `NULL`.

The [header](https://github.com/StegailoDev/dsync/blob/master/crates/ffi/include/dsync.h)
documents every function, and
[`sync.c`](https://github.com/StegailoDev/dsync/blob/master/crates/ffi/examples/sync.c)
shows events and progress.

## Linking

| platform | shared | static |
|---|---|---|
| Linux | `cc app.c -ldsync_c` | `cc app.c libdsync_c.a -lpthread -ldl -lm` |
| macOS (build it yourself) | `cc app.c -ldsync_c` | `cc app.c libdsync_c.a` |
| Windows (MSVC) | `cl app.c dsync_c.lib` | `cl /MT app.c dsync_c_static.lib ws2_32.lib ntdll.lib bcrypt.lib advapi32.lib userenv.lib` |

## Other languages

Anything that can call C can use the shared library. Python, for example:

```python
import ctypes

lib = ctypes.CDLL("libdsync_c.so")
lib.dsync_last_error.restype = ctypes.c_char_p

if lib.dsync_sync(b"data/", b"backup@host:/srv/data", None, None) != 0:
    print(lib.dsync_last_error().decode())
```

Functions that return or take a `dsync_config *` need
`ctypes.c_void_p` as their type.

Until version 1.0, the layout of the structs may change between minor
versions, so use the header that came with your library.
