# How it works

## Connecting

For a remote over SSH, dsync runs `dsync --server` on the other side. That
process picks a port, generates a throw-away certificate and a 256-bit token,
and prints them back through SSH. The client accepts only that
certificate and proves itself with the token. There is no certificate
authority and nothing to configure.

The client then tries two paths at once: QUIC over UDP to that port, and QUIC
carried inside the SSH session. It takes the direct one if it comes up within
a moment, otherwise the tunnel.

Some networks slow UDP down. So when a transfer over UDP still has at least 6
seconds to go, dsync opens *tunnels* as well: TCP connections to the same port
number if a firewall lets them through. Otherwise it opens more SSH sessions,
but only if at least 15 seconds are left, because they cost more. All data
then moves to the tunnels for a few seconds, and stays there only if that was
faster than UDP at its best. Segments of large files that are stuck on the
abandoned path are sent again on the new one. Inside a tunnel, dsync speaks the
same QUIC with the same encryption as over UDP.

`-v` prints which paths were taken, and `--transport` chooses one.

## Choosing a route

`dsync probe` measures all ways to a place and prints a table. A normal transfer
does not wait for that: it starts with what usually works and tries the rest
while it is running, so whatever is loaded meanwhile counts.

* **Between two dsyncs** that is UDP first, then TCP or SSH, as described above.
* **Downloads over HTTPS** start with several HTTP/1.1 connections, because many
  servers limit each connection. For files from 1 GiB on that need at least 20 more
  seconds, dsync tries HTTP/3 if the server announces it, and HTTP/2 if the server
  refused some of the connections. It changes only if that is at least 1.2 times as
  fast, and gives up early on what is clearly slower.
* **Compression** is only used between two dsyncs, and only for data that gets
  smaller by it.

## Several connections

A session uses four connections by default. Each is its own UDP flow, TCP
connection or SSH session, with its own congestion control. Many networks limit
every flow separately, and there four connections carry close to four times as
much as one.

One TCP connection carries less than a UDP flow the farther it goes, so dsync
opens twice as many of them: eight by default. With SSH sessions it does so
only when the round trip takes more than 50 ms. They are opened once there are
more than 16 MiB to move.

File data goes to whichever connection has the least to do. Files larger than
16 MiB are cut into 8 MiB segments that travel independently and are written
in place at the destination, so a single big file also uses all connections.

## Finding changes

The source sends its file list. The destination compares size and
modification time and asks for what differs. For a file it already has in some
version, it sends along a signature: the file cut into chunks at positions
that depend on the contents, with a hash of each chunk. The source cuts its
version the same way and sends only chunks the destination lacks.

Nobody waits for the other side to finish reading a large file. The
destination sends the signature piece by piece while it reads the old version,
the source compares it with its own version as it goes, and the destination
already puts the new file together from what is known to be the same. If both
versions have the same size, little has usually moved, and the destination
copies the old one while reading it.

Because the cuts follow the contents, inserting a byte at the start of a file
moves the following chunks but does not change them.

## Watching

With `dsync watch`, each side keeps an index of its directory and is told by the
system what changes. The client compares the changes of both sides with what was
the same before, and has files copied, moved or deleted. A file is only replaced
or deleted if it is still what the client thinks it is, so an edit that was made
in the meantime is never lost.

What was the same on both sides is stored in `~/.cache/dsync`
(`%LOCALAPPDATA%\dsync\cache` on Windows). Without it, dsync would take what was
deleted on one side for something new on the other.

## S3

Storage of this kind cannot run dsync, so there is nobody on the other side to
compare files with. Instead, every large object says in its metadata what it
consists of: up to 56 blocks, each with a hash and with a place in it by which it
can be recognized. Whoever has another version of the file looks for these blocks
in it, also at other offsets.

An upload then sends only the parts that are new and has the storage copy the
others from the object that is there. A download takes them from the local file.
There is little space for metadata, so a block is large: 19 MiB for a file of 1 GiB.
Changes that are spread over the whole file touch every block, and then all of it
is transferred.

Many requests run at the same time. For small files most of the time goes into
waiting for answers, so there are up to 256 of them. Large files are sent in parts,
the largest files first. All connections start together, because one that joins a
busy line later stays slow for long. If in the end everything waits for one part, it
is sent once more over another connection, and the faster one counts.

## Writing safely

Every file, or every segment of a large one, carries a BLAKE3 hash. Data is
written to a temporary file next to the target, checked, given its times and
permissions, and only then renamed over the old version. An interrupted
transfer leaves the old file intact. A delta that does not check out is
repeated as a full copy.

While a large file arrives, a log next to it says which segments are complete, with
their hashes. After an interruption, dsync checks them and asks only for the rest.

This also means that updating a file needs free space for a second copy of it.

With `--backup-dir`, the old version gets a second name in that directory, a hard link,
before the new one is renamed over it. So the file is there at every moment, and keeping
it takes no time. Where hard links are not possible, it is copied. In S3, the storage
copies the old object first.

## Versions

Both sides say which version of the protocol and which features they know, and
use what they have in common. Every version works together with 0.2 and later.
What only one of them knows is left out, or refused with a message, such as
`watch`.

## Security

* All traffic is encrypted with TLS 1.3, whether it goes over UDP, TCP or
  through SSH.
* The token of a session goes through SSH only, and never appears on a command
  line, where other users of the machine could see it.
* Over SSH, the remote process has the permissions of the SSH user.
* A daemon resolves client paths below its root and rejects `..`.
* The destination does not write through symlinks inside the tree it receives, or in
  the backup directory.
