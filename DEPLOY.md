# Toru — Deployment

**Live URL:** https://toru.tercetai.com

- **Host:** a DigitalOcean droplet (`146.190.7.147`), moved there in December 2026.
  The old App Platform hosts `toru-t5lim` and `toru-zxxxv` (`*.ondigitalocean.app`)
  are gone. The domain is not in the code or `.env`: the app builds share links from
  `req.get("host")` at runtime.
- **Storage:** DigitalOcean Spaces (S3-compatible). Creds live in `.env`
  (`SPACES_*`), which is gitignored. Files auto-expire 24h via a bucket lifecycle
  rule (see `setup-bucket.mjs`).
- **Repo:** https://github.com/alfredreloj/toru

## Upload a file to the live site (no login)

```bash
curl -F "files=@yourfile.ext" https://toru.tercetai.com/api/upload
```

Returns JSON with `url` (`/d/<id>`) and `expiresAt`. Verify a link, then download a file from it:

```bash
curl https://toru.tercetai.com/api/link/<id>
curl -o out.bin "https://toru.tercetai.com/api/file/<id>/<fileId>?dl=1"
```
