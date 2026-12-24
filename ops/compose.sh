#!/bin/bash
# FetchM services, for example: compose.sh ps   or   compose.sh up -d --no-build
P=$HOME/Work/FetchM_WEB/fetchm_webapp; B=$HOME/Work/dulab206; cd "$P"
exec docker compose --compatibility -p fetchm_webapp --project-directory "$P" -f "$B/FetchM_WEB-biweekly-worker/fetchm_webapp/docker-compose.yml" -f "$B/fetchm-production.yml" "$@"
