# Experimental Skills over MCP

Set `DOCKER_MCP_SKILLS_SERVERS` on the gateway process:

- Unset (default): disable Skills forwarding.
- Explicitly empty (`DOCKER_MCP_SKILLS_SERVERS=""`): forward skills from all active catalog servers that advertise the extension. This includes newly enabled providers on the next gateway startup.
- Comma-separated catalog server names (not image names): forward only the named providers. A list of only whitespace or separators stays disabled.

**Upgrade note:** remove the variable entirely to keep forwarding disabled if your deployment previously set an empty value. Restart the gateway after changing the setting.

The setting does not enable any server, change
tool filters, authorize a new gateway client or execute any skill. Skills
forwarding is available in the file-based gateway mode (catalog and server
flags), not in the `--profile` working-set mode. Providers must be active at
gateway startup as well as when requested. The allowlist is gateway-wide;
this feature does not introduce different identities or permissions per
client.

While enabled, clients discover `io.modelcontextprotocol/skills` in the
gateway's initialize capabilities. The gateway implements `skills/list`,
`skills/get` and `resources/read` for manifest-listed files. It consumes
upstream list pages, returns one aggregate list, and ignores legacy sources
that do not advertise the extension during initialize. URIs are namespaced by
server and original origin, preserving the directory layout and relative
references. Clients should use the URI published in each entry, not infer it
from the skill name. When serving a file, the gateway validates its SHA-256 and
byte length; it never resolves the URI as a network URL.

This is a compatibility implementation for stateful MCP 2025-11-25
clients and servers that advertise the [Skills
extension](https://github.com/modelcontextprotocol/ext-skills) during
`initialize`. It does not add the newer stateless MCP lifecycle or
`server/discover`. It does not relay change notifications from the Skills
extension or accept unlisted/dynamic files. For safety, only static
manifest entries are exposed. Discovery is bounded to 64 upstream pages per
provider, 1024 skills in total and at most 512 files and 16 MiB per skill.

Discovery isolates failures in both allowlist and all-server modes. A malformed
manifest is skipped. Duplicate public URIs are excluded, including the first
copy. When frontmatter is absent, the gateway converts top-level name and
description strings into frontmatter for both list and get. All normal URI,
resource and integrity checks still apply.

Each provider gets a 15-second discovery context. If a provider is unavailable,
fails pagination or exceeds the remaining aggregate capacity, its entire
contribution is discarded. The gateway logs omissions and sets
`_meta["docker.com/skillsPartial"]` to true on the surviving list.
`resultType: "complete"` indicates a finished RPC, not provider coverage.
Clients should avoid treating missing entries in a partial list as deletions.
If discovery encountered failures and no skills survived, the gateway returns
a JSON-RPC error. A clean empty list is still valid. Get and read only discover
the active, allowed provider identified by the public URI.

Browsing a skill is not approval to load or execute it.

The vendored Go SDK needs a small patch because it rejects unknown methods
before receiving middleware; the methods remain part of the existing
authenticated transports and client session, with no new endpoint.
