# ADR-0050: Requester mode forwards only to the configured S3 domains, over TLS

Date: 2026-12-02 · Status: **Accepted.** Tightens how
[0041](0041-requester-identity-auth-mode.md) chooses the host a request is sent to.

## Context

In `auth.mode: requester` a client uses the daemon as an HTTP proxy, so each request arrives
in absolute form: a request-target such as `http://bucket.s3.us-east-2.amazonaws.com/key`,
plus a `Host` header. ADR-0041 says each request goes "over TLS to the host the client signed
for". SigV4 signs the `Host` header, and the daemon reads the bucket and key from `Host` (and
the path).

Two parts of the implementation did not match that:

1. **The connection target came from the request-target, and nothing checked it against
   `Host` or against `auth.requester.s3Domains`.** The raw forward, the write tee, the
   authorization probe and each chunk read all dialed the request-target's authority. The
   bucket and key the cache stored under came from `Host`. A request whose two hosts differed
   was served as if they agreed.
2. **The scheme came from the client too.** With the documented plaintext setup (an
   `http://` endpoint through the `:9000` proxy), the daemon's own hop to S3 was also
   plaintext. That hop is the only one on which a certificate can show the server is S3.

`s3Domains` itself could not close the gap: s3s's `MultiDomain` treats a well-formed host
outside the list as a bucket name (S3's CNAME addressing) and does not reject it.

## Decision

**Before any other classification, `RequesterFront` pins every request to a configured S3
host, and the daemon dials that host only over HTTPS.**

1. The request-target's host and port must equal the `Host` header's, compared in lowercase,
   with the scheme's default port treated the same as no port. The request-target may not
   carry userinfo.
2. That host must be one of `s3Domains` or `<bucket>.<one of s3Domains>`. The check uses the
   list itself, not `MultiDomain`.
3. A request that fails either check gets a `400` and is not forwarded. It is counted in
   `pacer_authz_upstream_refused_total`.
4. A request that passes has its URI rewritten to `https://<that host><path and query>`. That
   URI is the one every outbound request is built from: the raw forward, the write tee, the
   probe and the chunk reads. SigV4 does not sign the scheme, so the client's signature still
   covers the request. The forwarding connector is HTTPS-only, with native roots.

## Consequences

- **A pod can still send `http://` to the daemon.** The plaintext client contract in ADR-0041
  § 9 is unchanged for the pod's hop. Only the daemon's hop to S3 is now TLS in every case.
- **Every host a client uses through the proxy must be in `s3Domains`.** This includes VPC
  interface endpoints and S3-compatible test servers. Before this change an unlisted host was
  forwarded. Now it gets a `400`, and the startup log line that prints the resolved list is
  where to look. A process that routes all its HTTP traffic through the daemon, for example
  through `HTTP_PROXY` with no `NO_PROXY` for non-S3 hosts, now gets a `400` for those calls
  instead of having them forwarded.
- **A domain entry with an explicit port is dialed on that port over HTTPS.** An S3-compatible
  server on plain HTTP is no longer reachable through requester mode.
- **Node mode is unaffected.** It never forwards a client's request; it re-signs with the
  node's identity against its configured backend.
- **The in-process tests dial plaintext fakes** through `Forwarder::plaintext_for_tests`. No
  configuration can select it.
