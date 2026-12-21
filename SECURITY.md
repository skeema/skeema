# Security Policy

## Threat Model

Skeema is primarily designed for connecting to trusted database servers, and operating on trusted SQL input from private repositories. While it is possible to use Skeema in public CI and/or with untrusted input, doing so securely may require overriding Skeema's default configuration options, including (but not limited to) the [workspace configuration](https://www.skeema.io/docs/features/workspaces/). 

Issues that require running Skeema on non-trusted/external SQL input, or a public database/CI environment, are generally *not* considered valid security vulnerabilities.

Issues that require connecting to a *compromised* (but otherwise legitimate and trusted) database server are generally considered valid security vulnerabilities, as long as the problematic logic is in Skeema code and not in a third-party dependency (such as the go-sql-driver/mysql database driver).

Issues that require replacing or MitM'ing a real database server with a malicious custom server/proxy are generally not considered security vulnerabilities. See our [TLS documentation](https://www.skeema.io/docs/features/tls/) for information on how to protect against MitM attacks using Skeema Premium.

## Reporting a Vulnerability

If you believe you have found a security issue, open a [private security advisory](https://github.com/skeema/skeema/security/advisories/new) to discuss. Be sure to describe how the specific vulnerability actually affects Skeema, keeping in mind that Skeema is a command-line developer tool, not a server/daemon.

Vulnerabilities that are caused by one of Skeema's dependencies can be reported here if there is specific impact on Skeema's behavior. (This is rare, as we keep our [dependency tree](go.mod) quite small, and we run [`govulncheck`](https://pkg.go.dev/golang.org/x/vuln/cmd/govulncheck) in GitHub Actions on every commit.)

If you have general questions about Skeema's security policy, feel free to ask in a public [discussions post](https://github.com/skeema/skeema/discussions), but only if it is possible to do so without revealing any specific vulnerability.

