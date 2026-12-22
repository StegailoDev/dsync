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

## Writing safely

Every file, or every segment of a large one, carries a BLAKE3 hash. Data is
written to a temporary file next to the target, checked, given its times and
permissions, and only then renamed over the old version. An interrupted
transfer leaves the old file intact. A delta that does not check out is
repeated as a full copy.

This also means that updating a file needs free space for a second copy of it.

## Security

* All traffic is encrypted with TLS 1.3, whether it goes over UDP, TCP or
  through SSH.
* The token of a session goes through SSH only, and never appears on a command
  line, where other users of the machine could see it.
* Over SSH, the remote process has the permissions of the SSH user.
* A daemon resolves client paths below its root and rejects `..`.
* The destination does not write through symlinks inside the tree it receives.
