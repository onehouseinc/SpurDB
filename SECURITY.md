<!-- Copyright 2026 Onehouse, Inc. -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Security policy

## Reporting a vulnerability

Please don't open a public issue. Report it privately through GitHub's
[private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability):
on this repository, open the **Security** tab and choose **Report a vulnerability**.

Include what you found, how to reproduce it, and the version or commit affected. We'll
acknowledge the report, keep you updated while we work on a fix, and credit you in
the advisory if you'd like.

## Supported versions

Fixes land on `main`. Until there are tagged releases, only the latest `main` is
supported.

## Scope

In scope: `spurdb start-server` (writes, Flight SQL reads, and the dashboard). SpurDB
has no authentication by design, so open access to a reachable listener is not a
vulnerability; the read-only SQL gate and request-size limits matter most.

Out of scope: the scripts under `scripts/`, which are for local development
only.
