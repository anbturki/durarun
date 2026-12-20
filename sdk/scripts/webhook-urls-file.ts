const URL_REFUSALS = [
  "too_long",
  "malformed",
  "scheme",
  "userinfo",
  "fragment",
  "host_denied",
] as const;

type UrlRefusal = (typeof URL_REFUSALS)[number];

const URL_REFUSAL = {
  tooLong: "too_long",
  malformed: "malformed",
  scheme: "scheme",
  userinfo: "userinfo",
  fragment: "fragment",
  hostDenied: "host_denied",
} as const satisfies Record<string, UrlRefusal>;

const URL_MAX_LENGTH = 2048;

/** Instance-metadata host names; their addresses are refused again when the engine dials. */
const METADATA_HOSTS = [
  "metadata.google.internal",
  "metadata.goog",
  "metadata.amazonaws.com",
] as const;

/** The day the contract was written; fixed so the file regenerates byte for byte. */
const CONTRACT_DATE = "2026-11-01";

const LONG_BASE = "https://hooks.example.com/";

function pathOfLength(total: number): string {
  return `${LONG_BASE}${"a".repeat(total - LONG_BASE.length)}`;
}

interface UrlCase {
  name: string;
  url: string;
  allowHttp: boolean;
  refusal: UrlRefusal | null;
}

const { tooLong, malformed, scheme, userinfo, fragment, hostDenied } =
  URL_REFUSAL;

/** Each case once with the default policy (`allowHttp` off) unless it names the setting. */
const URL_CASES: readonly UrlCase[] = [
  {
    name: "https on a DNS name",
    url: "https://hooks.example.com/in?x=1",
    allowHttp: false,
    refusal: null,
  },
  {
    name: "https with a port",
    url: "https://hooks.example.com:8443/in",
    allowHttp: false,
    refusal: null,
  },
  {
    name: "upper-case scheme and host",
    url: "HTTPS://Hooks.Example.COM/",
    allowHttp: false,
    refusal: null,
  },
  {
    name: "punycode host",
    url: "https://xn--bcher-kva.example/",
    allowHttp: false,
    refusal: null,
  },
  {
    name: "punycode host with a trailing dot",
    url: "https://xn--bcher-kva.example./",
    allowHttp: false,
    refusal: null,
  },
  {
    name: "invalid punycode label",
    url: "https://xn--a.example/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "invalid punycode label upper case under a name",
    url: "https://hooks.XN--A.example/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "empty punycode label",
    url: "https://xn--.example/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "punycode label that decodes to a lone joiner",
    url: "https://xn--1ug.example/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "single-label host",
    url: "https://receiver/hook",
    allowHttp: false,
    refusal: null,
  },
  {
    name: "exactly the length bound",
    url: pathOfLength(URL_MAX_LENGTH),
    allowHttp: false,
    refusal: null,
  },
  {
    name: "one over the length bound",
    url: pathOfLength(URL_MAX_LENGTH + 1),
    allowHttp: false,
    refusal: tooLong,
  },
  { name: "empty", url: "", allowHttp: false, refusal: malformed },
  {
    name: "no scheme",
    url: "hooks.example.com/in",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "space inside",
    url: "https://hooks.example.com/a b",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "leading space",
    url: " https://hooks.example.com/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "tab inside the host",
    url: "https://hooks.exa\tmple.com/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "non-ASCII host",
    url: "https://bücher.example/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "backslash before an at sign",
    url: "https://evil.example\\@hooks.example.com/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "no slashes after the scheme",
    url: "https:hooks.example.com",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "empty authority",
    url: "https:///hooks.example.com",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "percent-encoded host",
    url: "https://%6c%6f%63%61%6c%68%6f%73%74/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "port out of range",
    url: "https://hooks.example.com:65536/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "port not a number",
    url: "https://hooks.example.com:http/",
    allowHttp: false,
    refusal: malformed,
  },
  {
    name: "http by default",
    url: "http://hooks.example.com/",
    allowHttp: false,
    refusal: scheme,
  },
  {
    name: "http when the settings allow it",
    url: "http://hooks.example.com/",
    allowHttp: true,
    refusal: null,
  },
  {
    name: "ftp even when http is allowed",
    url: "ftp://hooks.example.com/",
    allowHttp: true,
    refusal: scheme,
  },
  {
    name: "javascript",
    url: "javascript:alert(1)",
    allowHttp: false,
    refusal: scheme,
  },
  {
    name: "file",
    url: "file:///etc/passwd",
    allowHttp: false,
    refusal: scheme,
  },
  {
    name: "user and an empty password",
    url: "https://user:@hooks.example.com/",
    allowHttp: false,
    refusal: userinfo,
  },
  {
    name: "user only",
    url: "https://user@example.com/",
    allowHttp: false,
    refusal: userinfo,
  },
  {
    name: "empty userinfo",
    url: "https://@hooks.example.com/",
    allowHttp: false,
    refusal: userinfo,
  },
  {
    name: "fragment",
    url: "https://hooks.example.com/in#part",
    allowHttp: false,
    refusal: fragment,
  },
  {
    name: "empty fragment",
    url: "https://hooks.example.com/in#",
    allowHttp: false,
    refusal: fragment,
  },
  {
    name: "public IPv4 literal",
    url: "https://93.184.215.14/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "metadata IPv4 literal",
    url: "https://169.254.169.254/latest/meta-data",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "loopback IPv4 literal",
    url: "https://127.0.0.1/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "IPv4 in decimal",
    url: "https://2130706433/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "IPv4 in hex parts",
    url: "https://0x7f.1/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "IPv4 short form",
    url: "https://10.1/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "IPv6 loopback",
    url: "https://[::1]/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "IPv4-mapped IPv6",
    url: "https://[::ffff:127.0.0.1]/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "AWS IMDS over IPv6",
    url: "https://[fd00:ec2::254]/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "localhost",
    url: "https://localhost/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "name under localhost",
    url: "https://hooks.localhost:4700/",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "localhost with a trailing dot",
    url: "https://localhost./",
    allowHttp: false,
    refusal: hostDenied,
  },
  ...METADATA_HOSTS.map((host) => ({
    name: `metadata host ${host}`,
    url: `https://${host}/computeMetadata/v1/`,
    allowHttp: false,
    refusal: hostDenied,
  })),
  {
    name: "metadata host upper case with a trailing dot",
    url: "https://METADATA.google.internal./",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "metadata host with two trailing dots",
    url: "https://metadata.goog../",
    allowHttp: false,
    refusal: hostDenied,
  },
  {
    name: "localhost with two trailing dots",
    url: "https://localhost../",
    allowHttp: false,
    refusal: hostDenied,
  },
];

/** `conformance/webhook-urls.json`: the write-time rule for a webhook endpoint URL. */
export function webhookUrlsFile() {
  return {
    "$schema-note":
      "Write-time rules for a webhook endpoint URL. Generated; never edited by hand.",
    meta: {
      contract: "durarun.webhook-urls.v1",
      generatedFrom:
        "sdk/scripts/generate-vectors.ts (bun run vectors:generate in sdk)",
      date: CONTRACT_DATE,
    },
    rules: [
      "Rules run in the order of refusals; a URL gets the first that fails, or null when it is taken.",
      "too_long: more than maxLength characters, checked before anything else is read.",
      "malformed: a character outside printable ASCII, or a backslash; no scheme; no `//` authority; a percent sign in the authority; a host label starting xn-- that is empty, is not Punycode (RFC 3492) or does not decode to a valid label (UTS #46 nontransitional: CheckHyphens off, CheckBidi and CheckJoiners on); or a URL the WHATWG URL Standard does not parse.",
      "scheme: anything but https, or http when allowHttp is on.",
      "userinfo: an `@` in the authority, empty user included.",
      "fragment: a `#` anywhere.",
      "host_denied: the WHATWG-parsed host, trailing dots dropped, is an IPv4 or IPv6 literal of any range, localhost or a name under it, or one of metadataHosts.",
      "Every address a host resolves to is checked again when the engine dials; these rules only refuse early.",
    ],
    maxLength: URL_MAX_LENGTH,
    refusals: [...URL_REFUSALS],
    metadataHosts: [...METADATA_HOSTS],
    cases: URL_CASES.map((entry) => ({ ...entry })),
  };
}
