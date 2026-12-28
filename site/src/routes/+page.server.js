import { bench, measured } from '#lib/bench.server.js';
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

const USES = [
	{
		title: 'Only what you need',
		text: 'Leave files out by name, by regular expression or by time: what is new this week, or what nobody has touched since December.',
		code: `dsync --since 7d ./photos/ user@nas:photos/
dsync --ignore node_modules/ ./work/ user@nas:work/`,
		link: 'All ways to choose files',
		anchor: '#which-files'
	},
	{
		title: 'Keep two directories the same',
		text: 'Both sides watch their files, and a change arrives within milliseconds plus the time over the network. If the connection breaks, dsync waits until it is back.',
		code: `dsync watch ./project/ user@server:project/`,
		link: 'More on both directions',
		anchor: '#both-directions'
	},
	{
		title: 'S3, in both directions',
		text: 'Every file is an ordinary object. Of a large file, only the changed parts are transferred, and from bucket to bucket the storage copies by itself.',
		code: `dsync ./photos/ s3://bucket/photos/
dsync s3://bucket-a/x/ s3://bucket-b/x/`,
		link: 'More on S3',
		anchor: '#s3'
	},
	{
		title: 'Download faster than a browser',
		text: 'Ten connections for one file, from web and FTP servers. An interrupted download continues, and a checksum makes sure that it is the right file.',
		code: `dsync https://example.com/image.iso .`,
		link: 'More on downloads',
		anchor: '#downloads'
	},
	{
		title: 'See which way is the fastest',
		text: 'UDP, TCP or SSH, HTTP/1.1, 2 or 3, one connection or many: dsync measures them all. Long transfers try them by themselves.',
		code: `dsync probe user@server:`,
		link: 'More on dsync probe',
		anchor: '#which-way-is-the-fastest'
	},
	{
		title: 'Made for scripts and agents, too',
		text: 'One JSON object per line, error codes that do not change, and hints that say what to do next.',
		code: `dsync --json --dry-run ./site/ user@server:/var/www`,
		link: 'Scripts and agents',
		slug: 'automation'
	}
];

export const load = () => ({
	bench: { server: bench.server, s3: bench.s3 },
	measured,
	uses: USES.map(({ code, ...rest }) => ({ ...rest, html: highlight(code, 'sh') })),
	samples: SAMPLES.map(({ code, lang, ...rest }) => ({ ...rest, html: highlight(code, lang) }))
});
