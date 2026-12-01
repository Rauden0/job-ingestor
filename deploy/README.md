# Deploying job-ingestor

## How a change reaches a server

```
pull request        → check (ruff, mypy, pytest), integration
push dev            → check, integration → image ghcr.io/<owner>/job-ingestor:<sha>
push release/x.y    → check, integration → image → deploy-local: staging on the jobs-local runner
push master         → check, integration → image → production, only when PRODUCTION_TARGET is set
```

| Branch | `PRODUCTION_TARGET` | Job | GitHub environment | Where |
|---|---|---|---|---|
| `release/*` | any | `deploy-local` | `staging` | the machine with the self-hosted runner labelled `jobs-local`, in `<LOCAL_DEPLOY_ROOT>\job-ingestor\staging` |
| `master` | unset or empty | none | | nothing is deployed |
| `master` | `local` | `deploy-local` | `production` | the `jobs-local` machine, in `<LOCAL_DEPLOY_ROOT>\job-ingestor\production` |
| `master` | `vps` | `deploy` | `production` | the VPS over SSH, in `/opt/job-ingestor/production` |

`PRODUCTION_TARGET` is a repository variable, and it does not exist yet: for now only staging
is deployed. Any value other than `local` or `vps` deploys nothing either. `dev` and pull
requests never deploy. See "Switching production on" below.

The gate before production is the merge to `master` plus that variable. Required reviewers on
the `production` environment, which would hold each deploy until someone approves it, are not
available on a private repository without GitHub Enterprise.

The image CI tested is the image that runs: every deploy uses the commit SHA as the tag. A
deploy job first checks its settings and stops with the names of what is missing: the
`DEPLOY_HOST`, `DEPLOY_USER`, `DEPLOY_SSH_KEY` and `DEPLOY_KNOWN_HOSTS` secrets for `deploy`,
the `LOCAL_DEPLOY_ROOT` variable and the `.env` in the deploy directory for `deploy-local`. It
then copies `deploy/docker-compose.yml` to the deploy directory, pulls the image, runs
migrations (`docker compose run --rm migrate`), restarts the services and waits up to 5
minutes for them to be healthy.

- **One at a time**: each environment has one deploy at a time (concurrency groups
  `deploy-production` and `deploy-staging`). A newer deploy waits for the running one and never
  cancels it; of several waiting, only the newest runs.
- **Timeouts**: the pull, migrate and restart step stops after 15 minutes, the whole deploy
  job after 20. A deploy stopped this way can leave the stack half restarted: check
  `docker compose ps` in the deploy directory and re-run the job. A push waits in the queue
  while the `jobs-local` runner is offline, and GitHub cancels it after 24 hours.

The image is reproducible: the base image is pinned by digest and every dependency by version
and hash in `requirements.lock` (CI installs `requirements-dev.lock` the same way). After
changing dependencies in `pyproject.toml`, run `deploy/lock.sh` and commit both lock files;
`UPGRADE=1 deploy/lock.sh` moves everything to the newest versions. App containers run with a
read-only root file system, no Linux capabilities and `no-new-privileges`; on a host whose
kernel and runc refuse every exec under `no-new-privileges`, set `NO_NEW_PRIVILEGES=false` in
`.env`.

Each environment is a compose project with its own directory, `.env`, database volume and
Docker network:

```
staging      jobs-local  <LOCAL_DEPLOY_ROOT>\job-ingestor\staging\     .env  docker-compose.yml  → project job-ingestor-staging
production   jobs-local  <LOCAL_DEPLOY_ROOT>\job-ingestor\production\  .env  docker-compose.yml  → project job-ingestor-production
             or VPS      /opt/job-ingestor/production/                 .env  docker-compose.yml  → project job-ingestor-production
```

RabbitMQ belongs to JobMatcher's stack. Each stack joins the external network `jobs-<env>` on
its host, so the crawler reaches RabbitMQ at `rabbitmq:5672` and the repeater reaches
JobMatcher's API at `JOBMATCHER_URL` (`http://job-matcher-api:8000`). JobMatcher's stack of the
same environment therefore runs on the same host. When JobMatcher sets `INGEST_TOKEN`, put the
same value in `JOBMATCHER_INGEST_TOKEN`.

Networks of one stack:

| Network | Members | Why |
|---|---|---|
| `db` (internal, no route out) | postgres, migrate, api, planner, crawler, repeater | the database; the repeater only deletes the fingerprint of a posting it dead-letters |
| `egress` | api, crawler | fetching remote pages (crawls, `POST /sources/discover`) |
| `jobs-<env>` (shared) | planner, crawler, repeater | RabbitMQ; the repeater also needs JobMatcher's API |

The API never talks to RabbitMQ and stays off `jobs-<env>`. The crawler fetches URLs that
anyone registering a source chooses, so it has to be on `jobs-<env>` only for the broker; what
keeps it from JobMatcher's API and RabbitMQ's management port there is the crawler's own
address check, which refuses private addresses and connects only to the address it checked
(see "Fetching" in the main README). Taking the crawler off that network entirely needs
RabbitMQ on a network of its own in JobMatcher's stack.

Every app service reads the same `.env`, and the compose file blanks what a service has no use
for: `JOBMATCHER_INGEST_TOKEN` reaches only the repeater, `ADMIN_API_KEY` only the api,
`AMQP_URL` only the planner, crawler and repeater, and `POSTGRES_PASSWORD` only postgres (the
others get it inside `DATABASE_URL`).

## One-time host setup

### The `jobs-local` machine

The machine that runs staging (and production with `PRODUCTION_TARGET=local`) needs Docker and
a self-hosted runner for this repository:

1. In the repo: **Settings → Actions → Runners → New self-hosted runner**, follow the steps on
   that machine and give the runner the label `jobs-local`. Run it as a service under a user
   that may run `docker`.
2. Create `<LOCAL_DEPLOY_ROOT>\job-ingestor\staging`, where `LOCAL_DEPLOY_ROOT` is the folder
   set in the GitHub variable of that name (see "One-time GitHub setup").
3. Create the shared network (a fixed subnet; addresses below .128 stay free for fixed IPs such
   as the web proxy, `WEB_PROXY_IP` in JobMatcher's stacks, dynamic ones come from the upper
   half):
   `docker network create --subnet 172.31.10.0/24 --ip-range 172.31.10.128/25 jobs-staging`.

The `jobs-<env>` networks are shared with JobMatcher's stacks; whichever repo's setup runs first
creates them, with exactly these subnets.

### Recreating an existing `jobs-<env>` network

A network created earlier without `--subnet` has to be recreated once. Every stack on it
(job-ingestor, JobMatcher, JobMatcher web) must be stopped first, since Docker refuses to remove
a network with containers attached:

```bash
ENV=staging                                # or production
DIR=<LOCAL_DEPLOY_ROOT>/job-ingestor/$ENV  # production on the VPS: /opt/job-ingestor/production
docker compose -p job-ingestor-$ENV --project-directory "$DIR" down
# ... stop JobMatcher's and JobMatcher web's $ENV stacks the same way (see their deploy docs)
docker network inspect jobs-$ENV --format '{{json .Containers}}'   # must print {}
docker network rm jobs-$ENV
docker network create --subnet 172.31.10.0/24 --ip-range 172.31.10.128/25 jobs-staging       # staging
docker network create --subnet 172.31.20.0/24 --ip-range 172.31.20.128/25 jobs-production    # production
# start JobMatcher's stack first (it runs RabbitMQ), then job-ingestor:
cd "$DIR" && docker compose up -d
```

Create the `.env` of each environment from [`.env.example`](.env.example) in its deploy
directory (see the layout above); `deploy-local` stops when it is missing. Use different
passwords and `API_PORT` values (e.g. 8101 for staging, 8001 for production), and generate
`ADMIN_API_KEY` with `openssl rand -hex 32`: the API does not start without one. The real
`.env` holds secrets and never goes into git.

### RabbitMQ user

RabbitMQ runs in JobMatcher's stack. job-ingestor connects with a user of its own in each
environment, never with JobMatcher's administrator account (`RABBITMQ_USER` there). The user
may use only job-ingestor's own exchanges and queues, by exact name; the list lives in
`src/job_ingestor/infrastructure/rabbitmq/permissions.py`, and a unit test keeps the command
below in step with it. Create it once per environment, in JobMatcher's deploy directory of that
environment, on that environment's host:

```bash
INGESTOR_AMQP_PASSWORD=$(openssl rand -hex 32)
docker compose exec -T rabbitmq rabbitmqctl add_user ingestor "$INGESTOR_AMQP_PASSWORD"
docker compose exec -T rabbitmq rabbitmqctl set_permissions -p / ingestor '^(jobs|ingestor|ingestor\.retry|repeater\.retry|(ingestor\.crawl\.requested|repeater\.job\.discovered|repeater\.source\.crawled)(\.retry\.[0-9]+|\.dlq)?)$' '^(amq\.default|jobs|ingestor|ingestor\.retry|repeater\.retry|(ingestor\.crawl\.requested|repeater\.job\.discovered|repeater\.source\.crawled)(\.retry\.[0-9]+|\.dlq)?)$' '^(jobs|ingestor|ingestor\.retry|repeater\.retry|(ingestor\.crawl\.requested|repeater\.job\.discovered|repeater\.source\.crawled)(\.retry\.[0-9]+|\.dlq)?)$'
docker compose exec -T rabbitmq rabbitmqctl list_user_permissions ingestor
echo "$INGESTOR_AMQP_PASSWORD"
```

Put the password into `AMQP_URL=amqp://ingestor:<password>@rabbitmq:5672/` in the `.env` of
job-ingestor's deploy directory of that environment, then `docker compose up -d` there. The planner, crawler and
repeater logs must show no `ACCESS_REFUSED`. The user has no tags, so it cannot log in to the
management UI.

### Delivery limit

The work queues are declared with `x-delivery-limit` 20: a message redelivered more often goes
to its dead-letter queue. RabbitMQ refuses to add the argument to a queue that already exists,
so queues declared by an earlier release stay as they are, and every start logs a warning for
each. RabbitMQ 3.13 then redelivers a request that crashes its consumer without end. Limit
those queues with a policy, once per environment, in JobMatcher's stack:

```bash
docker compose exec -T rabbitmq rabbitmqctl set_policy -p / --apply-to queues job-ingestor-delivery-limit '^(ingestor\.crawl\.requested|repeater\.job\.discovered|repeater\.source\.crawled)$' '{"delivery-limit":20}'
```

The warning stays, since the queue's own arguments do not change. A release older than this
one cannot start against queues that have the argument; after a rollback on such a broker,
delete the three work queues once they are empty.

| Permission | Covers | Why |
|---|---|---|
| configure | `jobs`, `ingestor`, `ingestor.retry`, `repeater.retry`; `ingestor.crawl.requested`, `repeater.job.discovered`, `repeater.source.crawled` and their `.retry.<n>` and `.dlq` queues | every process declares the topology at start |
| write | the same and `amq.default` | publishing events, retries, hand-backs and dead letters (the last two through the default exchange); declaring a queue whose dead-letter exchange is the default one |
| read | the same | consuming its queues, binding them to its exchanges, the `dlq` command |

What is left: the user may still publish anything to `jobs`, since it publishes
`job.discovered` there, and it could delete `jobs`, which JobMatcher's outbox relay declares
again when it starts. A name outside the list (a queue of its own to read JobMatcher's events,
a JobMatcher queue) is refused. The repeater forwards only bodies that match JobMatcher's
contract (see "Repeater" in the main README), so a body someone else put on `jobs` is
dead-lettered instead of being sent with the ingest token. When `topology.py` gains an
exchange or a queue, `permissions.py` changes with it; run the `set_permissions` line again
before deploying that version.

The API listens on `127.0.0.1` only. On the `jobs-local` machine, open
`http://localhost:<API_PORT>/docs`. To reach it on the VPS from your machine, use an SSH tunnel:

```bash
ssh -L 8001:127.0.0.1:8001 deploy@<server>   # then open http://localhost:8001/docs
```

## One-time GitHub setup

In **Settings → Secrets and variables → Actions → Variables**:

- keep `LOCAL_DEPLOY_ROOT`, the folder on the `jobs-local` machine that holds
  `job-ingestor\<env>\`;
- delete `LOCAL_DEPLOY`: nothing reads it any more.

The `staging` environment needs no secrets; GitHub creates it on the first deploy if it is
missing.

## Switching production on

1. Prepare the target, as below.
2. Set the repository variable `PRODUCTION_TARGET` (**Settings → Secrets and variables →
   Actions → Variables**) to `local` or `vps`. Set the same value in job-matcher and
   job-matcher-web: the three production stacks meet on the `jobs-production` network
   (RabbitMQ, JobMatcher's API), so they run on the same host.
3. Merge into `master` and push. To stop deploying production, delete the variable.

### `PRODUCTION_TARGET=local`

On the `jobs-local` machine:

- create `<LOCAL_DEPLOY_ROOT>\job-ingestor\production` with its `.env` (an `API_PORT` other than
  staging's);
- create the shared network:
  `docker network create --subnet 172.31.20.0/24 --ip-range 172.31.20.128/25 jobs-production`;
- create the RabbitMQ user and the delivery-limit policy in JobMatcher's production stack there
  (see above).

On GitHub nothing else is needed: `LOCAL_DEPLOY_ROOT` is read for both environments, and GitHub
creates the `production` environment on the first deploy.

### `PRODUCTION_TARGET=vps`

On a fresh Ubuntu VPS, as root:

```bash
# Docker
curl -fsSL https://get.docker.com | sh

# a deploy user that may run docker, with no password login
adduser --disabled-password --gecos "" deploy
usermod -aG docker deploy

# the directory and the shared network
mkdir -p /opt/job-ingestor/production
chown -R deploy:deploy /opt/job-ingestor
docker network create --subnet 172.31.20.0/24 --ip-range 172.31.20.128/25 jobs-production
```

Then create `/opt/job-ingestor/production/.env`, and the RabbitMQ user and the delivery-limit
policy in JobMatcher's production stack on the VPS (see above).

On GitHub:

1. Generate a key pair for CI on your machine: `ssh-keygen -t ed25519 -f deploy_key -N ""`.
2. Append `deploy_key.pub` to `/home/deploy/.ssh/authorized_keys` on the VPS.
3. Get the VPS's host key: `ssh-keyscan <server>`.
4. Add the secrets below to the `production` environment (**Settings → Environments**), with
   the deployment branch rule `master`. On GitHub Free a private repository has neither: put
   the secrets in the repository secrets instead, which the job reads as well.

   | Secret | Value |
   |---|---|
   | `DEPLOY_HOST` | VPS IP or hostname |
   | `DEPLOY_USER` | `deploy` |
   | `DEPLOY_SSH_KEY` | contents of `deploy_key` (the private key) |
   | `DEPLOY_KNOWN_HOSTS` | output of `ssh-keyscan <server>` |

5. Delete the local `deploy_key` files.

## Everyday use

- **Deploy to staging**: `git checkout -b release/1.0 dev && git push -u origin release/1.0`.
  The `jobs-local` runner has to be online. Fixes go to the release branch and are merged back
  into `dev`.
- **Deploy to production**: merge the release branch into `master`, tag it `v1.0.0`, push. It
  deploys only while `PRODUCTION_TARGET` is set.
- **Roll back**: re-run the deploy job of an earlier successful run of the same branch in the
  Actions tab. It deploys that run's image tag. Runs from before `PRODUCTION_TARGET` pick the
  target with the old `LOCAL_DEPLOY` variable, so do not re-run those. Migrations are not
  rolled back: the older run's `migrate` step (`job-ingestor migrate`) sees that a newer
  release has migrated the database, logs it and leaves the schema as it is, so the older
  release runs on the newer schema (see "Migrations and rollback" below).
- **Logs**: `docker compose logs -f crawler` (or `repeater` to see what JobMatcher answers) in
  the environment's deploy directory.
- **Seed sources**: `docker compose run --rm api job-ingestor seed sources.yaml`.

## Migrations and rollback

Every deploy runs `docker compose run --rm migrate`, which is `job-ingestor migrate`:
`alembic upgrade head`, unless the database is at a revision this image does not know. That
happens only after a rollback, and then it changes nothing.

So a release must work on the schema of the release after it. Every migration keeps the
previous release working:

- add tables, indexes, and columns that are nullable or have a default (0006 `lease_token`);
- drop or rename a column, or tighten a constraint, only in a release after the one that
  stopped using it.

A migration that cannot follow these rules says so in its file and in the release notes, and
rolling back past it needs a downgrade first. Run it with the image being rolled back from,
since only that image has the downgrade code:

```bash
cd <the environment's deploy directory>
export IMAGE=ghcr.io/<owner>/job-ingestor
# the revision the older release expects
IMAGE_TAG=<older release sha> docker compose run --rm migrate alembic heads
# downgrade with the newer image, then re-run the older release's deploy job
IMAGE_TAG=<newer release sha> docker compose run --rm migrate alembic downgrade <that revision>
```

Releases from before `job-ingestor migrate` still run `alembic upgrade head` in their deploy
(the compose file comes from that run's commit), which fails on a database migrated by a later
release. Rolling back to one of them after a migration needs the downgrade step above as well.
