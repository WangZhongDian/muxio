# Security Policy

## Supported versions

Muxio is pre-1.0 software. Security fixes are applied to the latest commit on
the `main` branch.

## Reporting a vulnerability

Please **do not** open a public issue for security vulnerabilities.

Use [GitHub Private Vulnerability Reporting](https://github.com/WangZhongDian/muxio/security/advisories/new)
to report vulnerabilities privately. Please include:

- The affected platform, compiler and I/O backend (`epoll`, `io_uring`, `kqueue`, `IOCP`).
- A minimal reproducer or the specific lifetime/cancellation/race scenario.
- Expected versus observed behavior, plus any sanitizer output if available.

We will acknowledge reports as soon as practical and coordinate disclosure
once a fix is available.
