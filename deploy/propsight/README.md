# floodGate in front of PropSight

PropSight's API runs on Render's free plan, which runs one container per
service. floodGate and the Flask API share that container: floodGate takes
Render's public port and forwards to gunicorn on `127.0.0.1:8000`.

```
Browser → Cloudflare → Render → floodGate :$PORT → gunicorn 127.0.0.1:8000 → Neon
                                    │
                                    └─ over the limit: 429 + Retry-After (Flask never sees it)
```

The deployment files live in the PropSight repo, because Render builds from
it:

| File (in PropSight) | What it does |
| --- | --- |
| `deploy/Dockerfile` | Builds floodGate from this repo at a pinned tag, then a Python image with the API and the floodgate binary. Runs as a non-root user. |
| `deploy/start.sh` | Starts gunicorn on localhost, waits until `/health` answers, then starts floodGate on `$PORT`. On SIGTERM it stops floodGate first, so in-flight requests (streamed AI answers included) finish, then gunicorn. If either process dies, it stops the other so Render restarts the service. |
| `deploy/floodgate.yaml` | The rules: `/health` and CORS preflights exempt, 5 AI questions a minute (burst 2), 10 sign-ins a minute (burst 5), 300 requests a minute (burst 60) for everything else, per visitor IP. |
| `render.yaml` | `runtime: docker` instead of `runtime: python`. The old settings are kept in a comment. |
| `.dockerignore` | Sends only `backend/` and `deploy/` to the build. |

PropSight's application code does not change. Its own limits (failed
sign-ins, sign-ups, daily AI quotas) stay as a second layer: floodGate stops
bursts and floods, PropSight counts daily usage.

## Deploying

1. Make this repo public, so Render's build can fetch it, and tag the
   version PropSight pins (`FLOODGATE_VERSION` in `deploy/Dockerfile`):
   ```sh
   git tag v0.1.0 && git push origin v0.1.0
   ```
2. Commit PropSight's `deploy/`, `.dockerignore` and `render.yaml`, and push.
   If Render does not apply the Blueprint change on its own, open the
   Blueprint in the Render dashboard and choose **Sync**.
3. Set `FLOODGATE_METRICS_TOKEN` in the service's environment to a long
   random value (`openssl rand -hex 32`), to read `/metrics` with
   `Authorization: Bearer <token>`. Without it, `/metrics` is off. (Before
   v0.1.1 it fell back to "this machine only", and since Render's proxy
   reaches the container over loopback, that made it public.)
4. Check the live API:
   ```sh
   deploy/propsight/verify.sh https://<your-api>.onrender.com
   ```
   It checks that `/health` is never limited, that pages carry RateLimit
   headers, that a 429 has `Retry-After` and a JSON body, and that a forged
   `CF-Connecting-IP` never decides who the caller is. The config trusts that
   header from every peer; this check is what makes that safe to rely on. In
   front of Render, Cloudflare goes further than overwriting the header: it
   refuses any request that carries one from a visitor (`403`,
   `error code: 1000`), so a forgery never reaches the service. The chat
   requests the script sends have no question, so they cost nothing.
5. By hand: the site loads, and Ask PropSight streams an answer.

## Trying it locally

From the PropSight repo, with floodGate checked out next to it:

```sh
docker build -f deploy/Dockerfile --build-arg FLOODGATE_SRC=local \
  --build-context floodgate-src=../floodGate -t propsight-api .
docker run --rm -p 10000:10000 -e PORT=10000 -e PROPSIGHT_DB_PATH=/tmp/propsight.db propsight-api
```

Locally there is no Cloudflare, so `verify.sh` reports the forged-IP check as
failed there; that is expected.

## Rolling back

Revert the PropSight commit that added floodGate and push. Render goes back
to `runtime: python` and the old start command.
