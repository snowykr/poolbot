package disgovoice

import "testing"

func TestVoiceTransportSafeErrorDetailRedactsAuthorizationForms(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		want   string
		leaked string
	}{
		{
			name:   "authorization key-value",
			raw:    "dial failed authorization=AUTHSECRET",
			want:   "dial failed authorization=<redacted>",
			leaked: "AUTHSECRET",
		},
		{
			name:   "authorization bearer key-value",
			raw:    "dial failed authorization=Bearer BEARERSECRET",
			want:   "dial failed authorization=<redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization spaced bearer assignment",
			raw:    "dial failed authorization = Bearer AUTHZ safe",
			want:   "dial failed authorization = Bearer <redacted> safe",
			leaked: "AUTHZ",
		},
		{
			name:   "authorization bearer connector",
			raw:    "dial failed authorization is Bearer ISA safe",
			want:   "dial failed authorization is Bearer <redacted> safe",
			leaked: "ISA",
		},
		{
			name:   "auth bearer whitespace",
			raw:    "dial failed auth Bearer AUTHBEARER safe",
			want:   "dial failed auth Bearer <redacted> safe",
			leaked: "AUTHBEARER",
		},
		{
			name:   "auth spaced basic assignment",
			raw:    "dial failed auth = Basic AUTHSPACED safe",
			want:   "dial failed auth = Basic <redacted> safe",
			leaked: "AUTHSPACED",
		},
		{
			name:   "authorization bearer header",
			raw:    "dial failed Authorization: Bearer BEARERSECRET",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BEARERSECRET",
		},
		{
			name:   "authorization basic header",
			raw:    "dial failed Authorization: Basic BASICSECRET",
			want:   "dial failed Authorization: <redacted>",
			leaked: "BASICSECRET",
		},
		{
			name:   "proxy authorization bearer whitespace",
			raw:    "dial failed Proxy-Authorization Bearer PROXYBEARER safe",
			want:   "dial failed Proxy-Authorization Bearer <redacted> safe",
			leaked: "PROXYBEARER",
		},
		{
			name:   "proxy authorization digest whitespace",
			raw:    `dial failed Proxy-Authorization Digest username="poolbot", nonce="PROXYAUTHDIGESTSECRET", response="PROXYAUTHRESPONSESECRET"; retrying`,
			want:   "dial failed Proxy-Authorization=<redacted> retrying",
			leaked: "PROXYAUTHDIGESTSECRET",
		},
		{
			name:   "proxy authorization bearer assignment",
			raw:    "dial failed Proxy-Authorization=Bearer PROXYASSIGN safe",
			want:   "dial failed Proxy-Authorization=<redacted> safe",
			leaked: "PROXYASSIGN",
		},
		{
			name:   "proxy authenticate basic whitespace",
			raw:    "dial failed Proxy-Authenticate Basic PROXYBASIC safe",
			want:   "dial failed Proxy-Authenticate Basic <redacted> safe",
			leaked: "PROXYBASIC",
		},
		{
			name:   "proxy authenticate digest whitespace",
			raw:    `dial failed Proxy-Authenticate Digest realm="proxy", nonce="PROXYAUTHENTICATEDIGESTSECRET", response="PROXYAUTHENTICATERESPONSESECRET"; retrying`,
			want:   "dial failed Proxy-Authenticate=<redacted> retrying",
			leaked: "PROXYAUTHENTICATEDIGESTSECRET",
		},
		{
			name:   "proxy authenticate basic assignment",
			raw:    "dial failed Proxy-Authenticate=Basic PROXYBASICASSIGN safe",
			want:   "dial failed Proxy-Authenticate=<redacted> safe",
			leaked: "PROXYBASICASSIGN",
		},
		{
			name:   "www authenticate bearer whitespace",
			raw:    "dial failed WWW-Authenticate Bearer WWWBEARER safe",
			want:   "dial failed WWW-Authenticate Bearer <redacted> safe",
			leaked: "WWWBEARER",
		},
		{
			name:   "www authenticate digest whitespace",
			raw:    `dial failed WWW-Authenticate Digest realm="pool", nonce="WWWAUTHDIGESTSECRET", response="WWWAUTHRESPONSESECRET"; retrying`,
			want:   "dial failed WWW-Authenticate=<redacted> retrying",
			leaked: "WWWAUTHDIGESTSECRET",
		},
		{
			name:   "www authenticate digest assignment",
			raw:    `dial failed WWW-Authenticate=Digest realm="pool", nonce="WWWASSIGNSECRET"; retrying`,
			want:   "dial failed WWW-Authenticate=<redacted> retrying",
			leaked: "WWWASSIGNSECRET",
		},
		{
			name:   "www authenticate safe header status",
			raw:    "dial failed WWW-Authenticate header missing",
			want:   "dial failed WWW-Authenticate header missing",
			leaked: "impossible-secret-marker",
		},
		{
			name:   "proxy authenticate safe challenge status",
			raw:    "dial failed Proxy-Authenticate challenge required",
			want:   "dial failed Proxy-Authenticate challenge required",
			leaked: "impossible-secret-marker",
		},
		{
			name:   "authorization header bearer whitespace",
			raw:    "dial failed Authorization header Bearer HEADERBEARER safe",
			want:   "dial failed Authorization header Bearer <redacted> safe",
			leaked: "HEADERBEARER",
		},
		{
			name:   "proxy authenticate challenge basic whitespace",
			raw:    "dial failed Proxy-Authenticate challenge Basic CHALLENGEBASIC safe",
			want:   "dial failed Proxy-Authenticate challenge Basic <redacted> safe",
			leaked: "CHALLENGEBASIC",
		},
		{
			name:   "authorization header preserves following cookie context",
			raw:    "dial failed Authorization: Basic BASICSECRET Cookie: sid=abc; csrf=def safe cause preserved",
			want:   "dial failed Authorization: <redacted> Cookie: <redacted> safe cause preserved",
			leaked: "BASICSECRET",
		},
		{
			name:   "authorization digest header",
			raw:    `dial failed Authorization: Digest username="poolbot", nonce="DIGESTSECRET", response="RESPONSESECRET"; retrying`,
			want:   "dial failed Authorization: <redacted> retrying",
			leaked: "DIGESTSECRET",
		},
		{
			name:   "proxy authorization digest header",
			raw:    `dial failed Proxy-Authorization: Digest username="poolbot", nonce="PROXYDIGESTSECRET", response="PROXYRESPONSESECRET"; retrying`,
			want:   "dial failed Proxy-Authorization: <redacted> retrying",
			leaked: "PROXYDIGESTSECRET",
		},
		{
			name:   "authorization digest whitespace",
			raw:    `dial failed authorization Digest username="poolbot", nonce="WSPDIGESTSECRET", response="WSPRESPONSESECRET"; retrying`,
			want:   "dial failed authorization=<redacted> retrying",
			leaked: "WSPDIGESTSECRET",
		},
		{
			name:   "www authenticate digest header",
			raw:    `dial failed WWW-Authenticate: Digest realm="pool", nonce="WWWDIGESTSECRET", response="WWWRESPONSESECRET"; retrying`,
			want:   "dial failed WWW-Authenticate: <redacted> retrying",
			leaked: "WWWDIGESTSECRET",
		},
		{
			name:   "proxy authenticate digest header",
			raw:    `dial failed Proxy-Authenticate: Digest realm="proxy", nonce="AUTHDIGESTSECRET", response="AUTHRESPONSESECRET"; retrying`,
			want:   "dial failed Proxy-Authenticate: <redacted> retrying",
			leaked: "AUTHDIGESTSECRET",
		},
		{
			name:   "www authenticate basic header",
			raw:    "dial failed WWW-Authenticate: Basic BASICSECRET safe",
			want:   "dial failed WWW-Authenticate: <redacted> safe",
			leaked: "BASICSECRET",
		},
		{
			name:   "proxy authenticate bearer header",
			raw:    "dial failed Proxy-Authenticate: Bearer BEARERSECRET safe",
			want:   "dial failed Proxy-Authenticate: <redacted> safe",
			leaked: "BEARERSECRET",
		},
	}
	assertVoiceTransportRedactionCases(t, tests)
}

func TestVoiceTransportSafeErrorDetailRedactsProxyAndCookieForms(t *testing.T) {
	tests := []struct {
		name   string
		raw    string
		want   string
		leaked string
	}{
		{
			name:   "cookie key-value",
			raw:    "dial failed cookie=COOKIESECRET",
			want:   "dial failed cookie=<redacted>",
			leaked: "COOKIESECRET",
		},
		{
			name:   "cookie header",
			raw:    "dial failed Cookie: SESSIONSECRET",
			want:   "dial failed Cookie: <redacted>",
			leaked: "SESSIONSECRET",
		},
		{
			name:   "multi cookie header",
			raw:    "dial failed Cookie: a=one; b=two; c=three; d=COOKIESECRET path=/tmp/poolbot/socket",
			want:   "dial failed Cookie: <redacted> path=<path>",
			leaked: "COOKIESECRET",
		},
		{
			name:   "opaque proxy key-value",
			raw:    "dial failed proxy=opaque",
			want:   "dial failed proxy=<redacted>",
			leaked: "opaque",
		},
		{
			name:   "credentialed socks proxy key-value",
			raw:    "dial failed proxy=socks5://user:pass@proxy.local:1080",
			want:   "dial failed proxy=<redacted>",
			leaked: "user:pass@proxy.local",
		},
		{
			name:   "bare credentialed socks proxy",
			raw:    "dial failed socks5://user:pass@proxy.local:1080",
			want:   "dial failed socks5://<redacted>@proxy.local:1080",
			leaked: "user:pass@proxy.local",
		},
		{
			name:   "bare credentialed socks proxy with non proxy host",
			raw:    "dial failed socks5://user:pass@corp-proxy.local:1080",
			want:   "dial failed socks5://<redacted>@corp-proxy.local:1080",
			leaked: "user:pass",
		},
		{
			name:   "proxy label before credentialed socks proxy",
			raw:    "dial failed proxy socks5://user:pass@corp-proxy.local:1080 safe",
			want:   "dial failed proxy socks5://<redacted>@corp-proxy.local:1080 safe",
			leaked: "user:pass",
		},
	}
	assertVoiceTransportRedactionCases(t, tests)
}
