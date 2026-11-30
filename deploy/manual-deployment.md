# Deploy SD Calendar

This guide covers the basics of running SD Calendar with Docker. The startup
script prepares the containers and checks that the API is ready, so you do not
need to start each service by hand.

## 🧩 How it is organized

The deployment runs these services:

```text
Web interface → 3 APIs → Ray head → 5 Raft workers
```

The workers store the data replicas. With five replicas, the system needs three
for a quorum and can tolerate the loss of two. All services run on one machine,
so this does not protect against that machine going down.

## 📋 Requirements

- Docker running.
- Bash, available through Git Bash or WSL on Windows.
- Python 3 to generate the authentication secret.
- Node.js and npm to run the web interface.

## 🚀 Start the deployment

Open Bash at the project root and run:

```bash
export SDCAL_AUTH_SECRET="$(python3 -c 'import secrets; print(secrets.token_urlsafe(48))')"
./deploy/up.sh
```

The secret is used for authentication. Store it securely and reuse it after
restarting if you want to keep existing sessions. On Windows, you can also
start the backend from PowerShell with `.\start.ps1`; the script stores the
secret locally.

The first run may take a few minutes while Docker downloads dependencies and
builds the images. When it finishes, the APIs are available at
`http://localhost:8081`, `http://localhost:8082`, and `http://localhost:8083`.
On PowerShell, `.\start.ps1` reuses the existing head, worker, and API images
when all three are present; it builds them if any image is missing. Use
`.\start.ps1 -Rebuild` to force a build from the current source. You can also
set `SDCAL_SKIP_BUILD=1` to skip building explicitly.

## 🌐 Start the web interface

In another terminal, from the project root:

```bash
cd ui
npm install
npm run dev
```

Open `http://localhost:5173` in your browser.

## ✅ Check and stop

Check that the API responds:

```bash
curl http://localhost:8081/health
docker ps
```

To stop the containers and keep the data:

```bash
./deploy/stop.sh
```

To also delete the stored data, run `./deploy/down.sh`. ⚠️ This removes the
deployment volumes.
