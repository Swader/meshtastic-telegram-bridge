"""Upload one object to an S3-compatible bucket (signature v4), with no SDK.

Signs with the region "auto", as Cloudflare R2 expects.
"""
import datetime
import hashlib
import hmac
import urllib.parse


def put(endpoint, bucket, key_id, secret, key, body, content_type, headers=None, region="auto"):
    """PUT body at bucket/key. Extra headers (e.g. cache-control) are signed too."""
    import requests
    url = f"{endpoint.rstrip('/')}/{bucket}/{urllib.parse.quote(key)}"
    host = urllib.parse.urlsplit(url).netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    payload = hashlib.sha256(body).hexdigest()
    signed_headers = {"host": host, "content-type": content_type, "x-amz-content-sha256": payload,
                      "x-amz-date": amz_date, **{k.lower(): v for k, v in (headers or {}).items()}}
    names = ";".join(sorted(signed_headers))
    canonical = "\n".join(["PUT", urllib.parse.urlsplit(url).path, "",
                           *(f"{k}:{signed_headers[k]}" for k in sorted(signed_headers)), "",
                           names, payload])
    scope = f"{day}/{region}/s3/aws4_request"
    to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope,
                         hashlib.sha256(canonical.encode()).hexdigest()])
    k = ("AWS4" + secret).encode()
    for part in (day, region, "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    signature = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    signed_headers["authorization"] = (f"AWS4-HMAC-SHA256 Credential={key_id}/{scope}, "
                                       f"SignedHeaders={names}, Signature={signature}")
    del signed_headers["host"]
    r = requests.put(url, data=body, headers=signed_headers, timeout=180)
    if r.status_code >= 300:
        raise RuntimeError(f"upload failed: HTTP {r.status_code} {r.text[:200]}")
