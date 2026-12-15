# Security Policy

## Reporting a vulnerability

Please don't report security vulnerabilities through public GitHub issues, discussions or pull
requests. Email them to [labs-oss@databricks.com](mailto:labs-oss@databricks.com) instead, with
`IMPULSE SECURITY` in the subject line. Include:

- a description of the vulnerability and its impact,
- the steps to reproduce it,
- the affected version of the `databricks-impulse` package or of the Impulse App.

## Supported versions

Security fixes go into the next release of the `databricks-impulse` package and of the Impulse App
in `apps/adhoc-reporting/`. They aren't backported to earlier releases.

## Scope

In scope are the `databricks-impulse` package in `src/` and the Impulse App in
`apps/adhoc-reporting/`. Please report vulnerabilities in third-party dependencies to their
maintainers.
