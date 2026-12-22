import { bench } from '#lib/bench.server.js';
import { highlight } from '#lib/highlight.server.js';

const SAMPLES = [
	{
		title: 'Command line',
		slug: 'cli',
		link: 'All options',
		lang: 'sh',
		code: `# Push a directory, with progress
dsync -P ./dataset/ user@server:/srv/dataset

# Pull it on another machine
dsync user@server:/srv/dataset/ ./dataset

# Mirror: see first what would change, then do it
dsync -n --delete ./site/ user@server:/var/www
dsync --delete ./site/ user@server:/var/www`
	},
	{
		title: 'Rust',
		slug: 'rust',
		link: 'Using the crate',
		lang: 'rust',
		code: `fn main() -> dsync::Result<()> {
    let mut cfg = dsync::Config::default();
    cfg.options.delete = true;

    let report = dsync::sync("data/", "backup@host:/srv/data", &cfg)?;
    println!("{} files updated", report.receiver.files_transferred);
    Ok(())
}`
	},
	{
		title: 'C',
		slug: 'c',
		link: 'Using the C library',
		lang: 'c',
		code: `dsync_config *config = dsync_config_new();
dsync_config_set(config, "delete", "true");

int status = dsync_sync("data/", "backup@host:/srv/data", config, NULL);
if (status != DSYNC_OK)
    fprintf(stderr, "%s\\n", dsync_last_error());

dsync_config_free(config);`
	},
	{
		title: 'Python',
		slug: 'c',
		link: 'Calling it from other languages',
		lang: 'python',
		code: `import ctypes

lib = ctypes.CDLL("libdsync_c.so")
lib.dsync_last_error.restype = ctypes.c_char_p

if lib.dsync_sync(b"data/", b"backup@host:/srv/data", None, None) != 0:
    print(lib.dsync_last_error().decode())`
	}
];

export const load = () => ({
	bench,
	samples: SAMPLES.map(({ code, lang, ...rest }) => ({ ...rest, html: highlight(code, lang) }))
});
