# Remote tool recovery

A running gateway automatically polls active HTTP and SSE MCP sources. This
also works when configuration file watching is off. Local container servers,
inactive catalog entries, dry runs and Skills discovery are unaffected.

- A remote with no registered tools gets its first probe after 5 seconds.
  Otherwise the first probe and subsequent successful probes wait 30 seconds.
- A failed probe retries after 5, 10, 20, 40, 80, then 120 seconds. Success
  resets the delay. Each source has its own timer and one probe at a time.
  Delays start after session cleanup.
- Each discovery attempt has a 10-second context deadline. Detached HTTP
  requests such as closing a session also have a 10-second request limit.
- Each poll opens a fresh session and reads all pages of `tools/list` (up
  to 1024 pages). It never calls a business tool. The gateway validates
  definitions, applies configured filters and policy, and checks names
  against other sources before publishing additions, updates and removals.
- Failed probes keep the previous registrations. A successful empty list
  removes the source's tools. Losing access through policy or configuration
  can also remove tools. Invocation policy still applies to each call.
- Disabling a source cancels its worker and prevents late responses from
  adding tools back. Clients that cache tools and ignore list-change
  notifications must request `tools/list` again to see changes.
