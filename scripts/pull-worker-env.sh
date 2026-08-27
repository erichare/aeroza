#!/usr/bin/env bash
# Regenerate .env.workers for docker-compose.workers.yml from Railway.
#
# Pulls the @aeroza/sdk service variables, then rewrites the NATS URLs so
# the local workers reach Railway's NATS through its public TCP proxy
# (with auth) instead of the unreachable railway.internal private domain.
# Everything else (Supabase DSN, R2 creds, retention settings) is reused
# verbatim. Requires: railway CLI, logged in.
set -euo pipefail
cd "$(dirname "$0")/.."

PROJECT=bb411708-1e4e-48a3-b246-05dc6ac3def8
ENV=b0b8f5c1-ae9d-4e36-8168-947fc63ebfbf
SDK=bcabb63b-35ed-404b-b56c-dae2798612b1
NATS=86a2c0e3-6c8e-4684-b47d-1c08b1f70375

railway api "query { sdk: variables(projectId: \"$PROJECT\", environmentId: \"$ENV\", serviceId: \"$SDK\"), natsVars: variables(projectId: \"$PROJECT\", environmentId: \"$ENV\", serviceId: \"$NATS\"), proxies: tcpProxies(serviceId: \"$NATS\", environmentId: \"$ENV\") { domain proxyPort } }" 2>/dev/null \
| python3 -c "
import json, sys

d = json.load(sys.stdin)['data']
sdk, nats_vars, proxies = d['sdk'], d['natsVars'], d['proxies']
if not proxies:
    sys.exit('no TCP proxy found on the NATS service — create one first')
password = nats_vars.get('NATS_PASSWORD') or sys.exit('NATS_PASSWORD missing on the NATS service')
proxy = proxies[0]
nats_public = f\"nats://aeroza:{password}@{proxy['domain'].rstrip('.')}:{proxy['proxyPort']}\"

out = {}
for k, v in sdk.items():
    if k.startswith('RAILWAY_'):
        continue
    out[k] = v
out['NATS_URL'] = nats_public
out['AEROZA_NATS_URL'] = nats_public
out['AEROZA_DATA_DIR'] = '/app/data'

with open('.env.workers', 'w') as fh:
    for k in sorted(out):
        fh.write(f'{k}={out[k]}\n')
print(f'wrote .env.workers ({len(out)} vars), NATS via {proxy[\"domain\"].rstrip(\".\")}:{proxy[\"proxyPort\"]}')
"
chmod 600 .env.workers
