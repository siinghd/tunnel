package main

import (
	"fmt"
	"strings"
	"time"
)

const cssBlock = `
* { margin:0; padding:0; box-sizing:border-box; }
body { background:#0a0a0a; color:#e0e0e0; font-family:'SF Mono','Fira Code','JetBrains Mono',monospace; }
.ctr { max-width:960px; margin:0 auto; padding:40px 20px; }
h1 { font-size:28px; font-weight:700; margin-bottom:8px; }
h1 span { color:#00d4aa; }
.sub { color:#666; font-size:14px; margin-bottom:40px; }
.stats { display:flex; gap:24px; margin-bottom:32px; }
.st { background:#111; border:1px solid #222; border-radius:8px; padding:16px 24px; flex:1; }
.sv { font-size:32px; font-weight:700; color:#00d4aa; }
.sl { font-size:12px; color:#666; text-transform:uppercase; letter-spacing:1px; margin-top:4px; }
table { width:100%%; border-collapse:collapse; }
th { text-align:left; font-size:11px; color:#666; text-transform:uppercase; letter-spacing:1px; padding:12px 16px; border-bottom:1px solid #222; }
td { padding:12px 16px; border-bottom:1px solid #151515; font-size:14px; }
tr:hover td { background:#111; }
a { color:#00d4aa; text-decoration:none; }
a:hover { text-decoration:underline; }
.empty { text-align:center; padding:60px 20px; color:#444; }
code { background:#151515; padding:2px 6px; border-radius:4px; font-size:13px; }
`

func timeAgo(t time.Time) string {
	s := int(time.Since(t).Seconds())
	if s < 60 {
		return fmt.Sprintf("%ds ago", s)
	}
	if s < 3600 {
		return fmt.Sprintf("%dm ago", s/60)
	}
	if s < 86400 {
		return fmt.Sprintf("%dh ago", s/3600)
	}
	return fmt.Sprintf("%dd ago", s/86400)
}

func fmtBytes(b int64) string {
	switch {
	case b < 1024:
		return fmt.Sprintf("%d B", b)
	case b < 1048576:
		return fmt.Sprintf("%.1f KB", float64(b)/1024)
	case b < 1073741824:
		return fmt.Sprintf("%.1f MB", float64(b)/1048576)
	default:
		return fmt.Sprintf("%.1f GB", float64(b)/1073741824)
	}
}

func dashboardHTML(tunnels []TunnelInfo, baseDomain string) string {
	var totalReq int64
	var totalBytes int64
	for _, t := range tunnels {
		totalReq += t.ReqCount
		totalBytes += t.BytesIn + t.BytesOut
	}

	var rows string
	if len(tunnels) == 0 {
		rows = `<tr><td colspan="5" class="empty">
			<div style="font-size:48px;margin-bottom:16px">~</div>
			<div>No active tunnels</div>
			<div style="margin-top:8px;color:#555">Run <code>htunnel &lt;port&gt;</code> to start one</div>
		</td></tr>`
	} else {
		var sb strings.Builder
		for _, t := range tunnels {
			url := fmt.Sprintf("https://%s.%s", t.Subdomain, baseDomain)
			fmt.Fprintf(&sb, `<tr>
				<td><a href="%s" target="_blank">%s</a></td>
				<td><a href="%s" target="_blank">%s.%s</a></td>
				<td>%d</td>
				<td>%s</td>
				<td>%s</td>
			</tr>`, url, t.Subdomain, url, t.Subdomain, baseDomain, t.ReqCount, fmtBytes(t.BytesIn+t.BytesOut), timeAgo(t.ConnectedAt))
		}
		rows = sb.String()
	}

	return fmt.Sprintf(`<!DOCTYPE html>
<html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>htunnel</title>
<style>%s</style>
</head><body>
<div class="ctr">
	<h1><span>h</span>tunnel</h1>
	<div class="sub">Self-hosted tunnel service on *.%s</div>
	<div class="stats">
		<div class="st"><div class="sv">%d</div><div class="sl">Active Tunnels</div></div>
		<div class="st"><div class="sv">%d</div><div class="sl">Total Requests</div></div>
		<div class="st"><div class="sv">%s</div><div class="sl">Traffic</div></div>
	</div>
	<table>
		<thead><tr><th>Subdomain</th><th>URL</th><th>Requests</th><th>Traffic</th><th>Connected</th></tr></thead>
		<tbody>%s</tbody>
	</table>
</div>
<script>setTimeout(()=>location.reload(),5000)</script>
</body></html>`, cssBlock, baseDomain, len(tunnels), totalReq, fmtBytes(totalBytes), rows)
}

func notFoundHTML(sub, baseDomain string) string {
	return fmt.Sprintf(`<!DOCTYPE html>
<html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Tunnel Not Found</title>
<style>%s
.cen{display:flex;align-items:center;justify-content:center;min-height:100vh}
.card{background:#111;border:1px solid #222;border-radius:12px;padding:48px;text-align:center;max-width:480px}
.card h2{font-size:20px;margin-bottom:12px;color:#ff6b6b}
.card p{color:#888;font-size:14px;line-height:1.6}
.card code{color:#00d4aa}
</style>
</head><body>
<div class="cen"><div class="card">
	<h2>Tunnel not found</h2>
	<p>No tunnel is connected for <code>%s.%s</code></p>
	<p style="margin-top:16px">The tunnel may have disconnected.<br>Ask the owner to reconnect.</p>
</div></div>
</body></html>`, cssBlock, sub, baseDomain)
}

func errorHTML(title, message string) string {
	return fmt.Sprintf(`<!DOCTYPE html>
<html><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>%s</title>
<style>%s
.cen{display:flex;align-items:center;justify-content:center;min-height:100vh}
.card{background:#111;border:1px solid #222;border-radius:12px;padding:48px;text-align:center;max-width:480px}
.card h2{font-size:20px;margin-bottom:12px;color:#ff9f43}
.card p{color:#888;font-size:14px}
</style>
</head><body>
<div class="cen"><div class="card">
	<h2>%s</h2>
	<p>%s</p>
</div></div>
</body></html>`, title, cssBlock, title, message)
}
