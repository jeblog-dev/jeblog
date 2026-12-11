# Security policy

## Supported versions

Fixes go into the newest release. Older releases and development builds
(`X.Y.Z-dev.N.gSHA`, `dev`) get none: update to the newest release.

## Reporting a vulnerability

Please do not open a public issue for something that could be used against
people who run jeblog. Report it in private:
[Security > Report a vulnerability](https://github.com/jeblog-dev/jeblog/security/advisories/new).
Only the maintainers see the report.

It helps to say:

- which version or image tag you run, and how it is configured as far as it
  matters (never the secrets themselves);
- what happens and what you expected;
- how to make it happen again.

The answer comes in the thread of the report. When a fix is released, the
advisory is published, with credit to you unless you would rather not be
named.

## What is worth reporting

jeblog reads the logs of every pod in the cluster and holds the credentials
of the places it delivers to. So, above all:

- a secret (a token, a password, the address of a webhook) that ends up in
  the log of jeblog, in an error message or in a delivered record;
- records that reach a sink the configuration does not send them to;
- a way to make jeblog use its permissions for something other than reading
  pods, events and logs and keeping its own leases;
- anything in the published images or the chart that is not what the
  workflows of this repository built.

A vulnerability in a dependency that jeblog does not reach is not one of
jeblog's. The scheduled scan in CI (`govulncheck`) reports those that it does
reach, and they are fixed by updating the dependency.

## Checking where an image comes from

Every image is published with a signed statement of which commit and which
workflow of this repository built it. With the [GitHub CLI](https://cli.github.com):

```sh
gh attestation verify oci://ghcr.io/jeblog-dev/jeblog:1.2.3 --repo jeblog-dev/jeblog
```
