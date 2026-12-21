# Security policy

## Supported versions

FairMQ is in beta. Security fixes land in the latest `0.1.0-beta.N` on the
`beta` dist-tag only; upgrade to it to get them.

## Reporting a vulnerability

Don't open a public issue. Report it privately through
[**Security → Report a vulnerability**](https://github.com/serafimqwe/fairmq/security/advisories/new)
on the GitHub repo, with the version, a description, and the steps or code
that reproduce it.

You'll get a reply within 7 days. Once the issue is confirmed, a fix is
released and a GitHub security advisory is published, crediting you unless
you'd rather not be named.

## Scope

In scope: the `fairmq` package (`src/`, including the Lua scripts it runs on
Valkey/Redis) and this repo's CI workflows. Out of scope: Valkey/Redis
themselves, a server reachable without authentication, and payloads that
hold secrets or personal data, which the docs advise against.
