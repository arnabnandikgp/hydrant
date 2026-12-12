# Security policy

To report a vulnerability, use GitHub's private reporting on this repository: Security tab, "Report a vulnerability". Please do not open a public issue with the details. If the button is not there, open an issue that asks for a private channel and says nothing else about the problem.

No version has been released yet. Fixes land on the `main` branch, and only its latest commit is supported.

In scope:

- the daemon's network listener, including the gRPC and HTTP/2 handling of untrusted requests
- the `--x-token` check
- TLS, including cipher selection and certificate loading
- the shared-memory files (the ring and the journal) and how a reader validates what it maps
- `rdma-hydrant`: the exporter's TCP handshake, its optional shared-secret authentication, and how a reader validates what lands in its ring
