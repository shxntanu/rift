# Direct transport security

Rift uses Go's `crypto/tls` with a minimum version of TLS 1.3. Remote
`rift cp` transfers try direct TCP by default. Use `rift cp --ssh` to disable
the listener. Directory sync only requests a listener with `--direct`.

## Authentication and lifetime

SSH authenticates the host and user and deploys a matching Rift server.
The server creates an ephemeral Ed25519 key and self-signed certificate.
The initial SSH connection carries the certificate, a random 32-byte client
credential, and the listening port. The private key stays on the server.

The client trusts only the certificate received through SSH and verifies
the fixed certificate name `rift.invalid`. The SSH connection establishes
host identity. DNS only determines where the client attempts TCP connections.
After TLS verification, the client sends the credential and a connection slot
inside the encrypted stream. The server checks the credential in constant
time, accepts each of 32 slots once, and acknowledges the slot before serving
Rift frames. Failed authentication leaves the slot available.

The listener binds an ephemeral port on all interfaces. It limits concurrent
connections to 32 and gives each handshake five seconds. Closing the control
session closes the listener and pending and active sockets. Rift disables TLS
session tickets and creates a fresh listener for each transfer. A direct
connection must match the SSH session ID, absolute root, and source or
destination role. It cannot start another listener or switch sessions.

## Copies through the client

The client authenticates to the source and destination separately. Each leg
can use TLS or SSH. No host receives credentials for the other host. Plaintext
passes through client memory. The transfer is encrypted separately on each
leg, so the client must be trusted.

Source sessions only accept scans, bounded reads, and synchronization requests.
The client checks the source manifest for invalid names, duplicates, and
children of non-directories. Before sending file data, it waits for the
receiver to check destination directories in parent-first order. The receiver
rejects directory symlinks inside the copied tree.

## Failure handling and limits

If direct setup fails, Rift can use the authenticated SSH connection. A worker
can also fall back to SSH. Once writes start, a failed stream aborts the
transfer. Rift requires explicit acknowledgements for pending direct writes
because TLS can report EOF at a record boundary without a close alert.

The server runs with the SSH user's permissions. Root and role checks do
not provide a filesystem sandbox. Use trusted destination parents and avoid
concurrent writers, including local processes that could replace directories
with symlinks during a transfer. An attacker who can reach the listener can
occupy handshake slots or consume CPU. Restrict network access or use
`--ssh` where opening an ephemeral port is inappropriate.

The direct transport has not had an independent security audit.
